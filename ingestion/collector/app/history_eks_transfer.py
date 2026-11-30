"""Checksum a fixed history transfer layout; does not certify source or cutover."""

import argparse
import hashlib
import json
import re
from pathlib import Path

FILES = frozenset({"publication/_manifest.json", "publication/counts.parquet",
                   "publication/revisions.parquet", "publication/observations.parquet",
                   "page-index.sqlite", "canonical.sqlite"})
SHA256 = re.compile(r"[0-9a-f]{64}\Z")


def _sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def manifest_bytes(manifest):
    return json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _file(root, name):
    if name not in FILES:
        raise ValueError("unexpected transfer path")
    path = root.joinpath(*name.split("/"))
    if any(part.is_symlink() for part in (path, *path.parents)) or not path.is_file():
        raise ValueError("transfer file missing or symlink")
    return path


def build_manifest(root, *, wiki, version):
    """Hash a prepared snapshot; callers must independently validate its semantics."""
    if wiki not in {"enwiki", "viwiki"} or not isinstance(version, str) or not SHA256.fullmatch(version):
        raise ValueError("invalid transfer identity")
    root = Path(root).absolute()
    files = {}
    for name in sorted(FILES):
        path = _file(root, name)
        files[name] = {"bytes": path.stat().st_size, "sha256": _sha256(path)}
    return {"format": 1, "wiki": wiki, "publication_version": version,
            "verification_scope": "bytes-only", "cutover_proven": False, "files": files}


def validate_manifest(manifest, *, expected_sha256, expected_wiki, expected_version):
    """Validate the envelope against independently trusted selection metadata."""
    if not isinstance(expected_sha256, str) or not SHA256.fullmatch(expected_sha256):
        raise ValueError("invalid trusted manifest digest")
    if (expected_wiki not in {"enwiki", "viwiki"} or not isinstance(expected_version, str)
            or not SHA256.fullmatch(expected_version)):
        raise ValueError("invalid expected transfer identity")
    if hashlib.sha256(manifest_bytes(manifest)).hexdigest() != expected_sha256:
        raise ValueError("manifest digest mismatch")
    if (not isinstance(manifest, dict)
            or set(manifest) != {"format", "wiki", "publication_version", "verification_scope",
                                 "cutover_proven", "files"}
            or type(manifest["format"]) is not int or manifest["format"] != 1
            or manifest["verification_scope"] != "bytes-only" or manifest["cutover_proven"] is not False
            or manifest["wiki"] not in {"enwiki", "viwiki"}
            or not isinstance(manifest["publication_version"], str)
            or not SHA256.fullmatch(manifest["publication_version"])
            or not isinstance(manifest["files"], dict) or set(manifest["files"]) != FILES):
        raise ValueError("invalid transfer manifest")
    if manifest["wiki"] != expected_wiki or manifest["publication_version"] != expected_version:
        raise ValueError("transfer identity does not match trusted selection")
    for name, info in manifest["files"].items():
        if (not isinstance(info, dict) or set(info) != {"bytes", "sha256"}
                or type(info["bytes"]) is not int or info["bytes"] < 0
                or not isinstance(info["sha256"], str) or not SHA256.fullmatch(info["sha256"])):
            raise ValueError("invalid file metadata")


def verify_manifest(root, manifest, *, expected_sha256, expected_wiki, expected_version):
    """Compare every local byte against independently trusted selection metadata."""
    validate_manifest(manifest, expected_sha256=expected_sha256, expected_wiki=expected_wiki,
                      expected_version=expected_version)
    root = Path(root).absolute()
    for name, info in manifest["files"].items():
        path = _file(root, name)
        if path.stat().st_size != info["bytes"] or _sha256(path) != info["sha256"]:
            raise ValueError("transfer checksum mismatch")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("build")
    build.add_argument("root", type=Path)
    build.add_argument("--wiki", choices=("enwiki", "viwiki"), required=True)
    build.add_argument("--version", required=True)
    verify = commands.add_parser("verify")
    verify.add_argument("root", type=Path)
    verify.add_argument("manifest", type=Path)
    verify.add_argument("--expected-sha256", required=True)
    verify.add_argument("--expected-wiki", choices=("enwiki", "viwiki"), required=True)
    verify.add_argument("--expected-version", required=True)
    args = parser.parse_args(argv)
    if args.command == "build":
        print(manifest_bytes(build_manifest(args.root, wiki=args.wiki, version=args.version)).decode())
    else:
        manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
        verify_manifest(args.root, manifest, expected_sha256=args.expected_sha256,
                        expected_wiki=args.expected_wiki, expected_version=args.expected_version)
        print("Transfer checksums verified; source semantics and cutover are not certified.")


if __name__ == "__main__":
    main()
