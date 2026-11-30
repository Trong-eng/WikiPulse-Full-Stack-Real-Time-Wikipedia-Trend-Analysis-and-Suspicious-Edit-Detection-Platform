"""Check transfer markers and selected paths, not source coverage or cutover."""

import hashlib
import json
import os
import re
from pathlib import Path
from uuid import UUID

from api.app.continuity import unique_object
from api.app.frozen_continuity import FrozenMetadata
from ingestion.collector.app.history_eks_transfer import verify_manifest

SHA = re.compile(r"[0-9a-f]{64}\Z")


def validate_selection(env, *, root=Path("/history"), manifests_root=Path("/trusted")):
    try:
        publications = json.loads(env["HISTORY_PUBLICATIONS"])
        indexes = json.loads(env["HISTORY_PAGE_INDEXES"])
        if any(key in env for key in ("HISTORY_CONTINUITY_DATABASES", "HISTORY_CONTINUITY_POSTGRES_DSN")):
            raise ValueError("v1 continuity backends must be unconfigured")
        for mapping in (publications, indexes):
            if not isinstance(mapping, dict) or set(mapping) != {"enwiki", "viwiki"}:
                raise ValueError("selection must contain both wikis")
        raw = env.get("HISTORY_FROZEN_SNAPSHOTS")
        selection_sha = env.get("HISTORY_FROZEN_SNAPSHOTS_SHA256")
        frozen = {}
        if raw is not None or selection_sha is not None:
            frozen = json.loads(raw, object_pairs_hook=unique_object)
            if not isinstance(frozen, dict) or not frozen or not set(frozen).issubset({"enwiki", "viwiki"}):
                raise ValueError("invalid frozen selection")
            encoded = json.dumps(frozen, sort_keys=True, separators=(",", ":")).encode("utf-8")
            if not isinstance(selection_sha, str) or hashlib.sha256(encoded).hexdigest() != selection_sha:
                raise ValueError("frozen selection digest mismatch")
        for wiki in ("enwiki", "viwiki"):
            version = env[f"{wiki.upper()}_VERSION"]
            digest = env[f"{wiki.upper()}_MANIFEST_SHA256"]
            uid = env[f"{wiki.upper()}_POD_UID"]
            if not SHA.fullmatch(version) or not SHA.fullmatch(digest) or str(UUID(uid)) != uid:
                raise ValueError("invalid trusted selection")
            directory = Path(root) / f"{wiki}-{version}-{uid}"
            if directory.is_symlink() or (directory / "_TRANSFER_VERIFIED").is_symlink():
                raise ValueError("symbolic links are not valid transfer markers")
            if (directory / "_TRANSFER_VERIFIED").read_text(encoding="utf-8") != digest + "\n":
                raise ValueError("transfer marker does not match trusted digest")
            manifest = json.loads((Path(manifests_root) / wiki / "manifest.json").read_text(encoding="utf-8"))
            verify_manifest(directory, manifest, expected_sha256=digest, expected_wiki=wiki,
                            expected_version=version)
            expected = {"directory": str(directory / "publication"), "version_id": version,
                        "dataset_kind": "observed"}
            if publications[wiki] != expected or indexes[wiki] != str(directory / "page-index.sqlite"):
                raise ValueError("API selection does not match verified transfer")
            if wiki in frozen:
                selection = FrozenMetadata(wiki, frozen[wiki])
                canonical = manifest["files"]["canonical.sqlite"]
                if (str(selection.path) != str(directory / "canonical.sqlite")
                        or selection.sha256 != canonical["sha256"]
                        or selection.receipt["snapshot_bytes"] != canonical["bytes"]):
                    raise ValueError("frozen snapshot does not match verified transfer")
    except (KeyError, TypeError, OSError, json.JSONDecodeError) as exc:
        raise ValueError("missing or invalid history selection") from exc


if __name__ == "__main__":
    validate_selection(os.environ)
