"""Prototype: stage five pinned publication files per wiki into private storage.

If an init attempt fails or is killed after creating either target, a retry
against the same emptyDir fails closed. Inspect the failure and recreate the
canary Pod to obtain a fresh emptyDir; do not modify or delete the source PVC.
Per-wiki markers certify copied bytes only, never completion of both wikis.
"""
import json
import os
import re
import stat
from pathlib import Path

from ingestion.collector.app.history_eks_publication_copy import copy_publication

HISTORY = Path("/history")
PRIVATE = Path("/private")
TRUSTED = Path("/trusted")
SCRATCH = Path("/scratch")


def read_selections():
    """Pin operator-selected loader directories to their trusted manifests."""
    selections = {}
    for wiki in ("enwiki", "viwiki"):
        prefix = f"HISTORY_{wiki.upper()}_"
        version = os.environ[prefix + "VERSION"]
        manifest_sha = os.environ[prefix + "MANIFEST_SHA"]
        source_dir = os.environ[prefix + "SOURCE_DIR"]
        if (not re.fullmatch(r"[0-9a-f]{64}", version)
                or not re.fullmatch(r"[0-9a-f]{64}", manifest_sha)
                or not re.fullmatch(rf"{wiki}-[A-Za-z0-9_-]+", source_dir)):
            raise ValueError("invalid publication selection")
        selections[wiki] = {"version": version, "manifest_sha": manifest_sha,
                            "source_dir": source_dir}
    return selections


def prepare_scratch(path):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(path, flags)
    try:
        before = os.fstat(fd)
        if not stat.S_ISDIR(before.st_mode) or before.st_uid != 0:
            raise ValueError("scratch must be an init-owned directory")
        # UID 70 can create/read its own temporary files, with no fsGroup or chown.
        os.fchmod(fd, 0o733)
        after = os.fstat(fd)
        if after.st_uid != 0 or stat.S_IMODE(after.st_mode) != 0o733:
            raise ValueError("scratch permissions are invalid")
    finally:
        os.close(fd)


def main():
    os.umask(0o022)
    for wiki, selection in read_selections().items():
        source = HISTORY / selection["source_dir"]
        marker = source / "_TRANSFER_VERIFIED"
        if marker.is_symlink() or marker.read_text(encoding="utf-8") != selection["manifest_sha"] + "\n":
            raise ValueError("transfer marker mismatch")
        manifest = json.loads((TRUSTED / wiki / "manifest.json").read_text(encoding="utf-8"))
        copy_publication(source, PRIVATE / wiki, manifest,
                         expected_sha256=selection["manifest_sha"], expected_wiki=wiki,
                         expected_version=selection["version"], release_cache=True)
    prepare_scratch(SCRATCH)
    print("Five publication files per wiki verified; continuity and cutover are not certified.")


if __name__ == "__main__":
    main()
