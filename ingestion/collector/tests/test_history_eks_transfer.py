"""Transfer hashes protect bytes but never assert source completeness."""

import hashlib
import json

import pytest

from ingestion.collector.app.history_eks_transfer import build_manifest, verify_manifest

FILES = ("publication/_manifest.json", "publication/counts.parquet",
         "publication/revisions.parquet", "publication/observations.parquet",
         "page-index.sqlite", "canonical.sqlite")


@pytest.fixture
def bundle(tmp_path):
    (tmp_path / "publication").mkdir()
    for i, name in enumerate(FILES):
        (tmp_path / name).write_bytes(f"fixture-{i}".encode())
    return tmp_path


def digest(manifest):
    raw = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()


def test_manifest_verifies_all_expected_files_and_declines_cutover_claim(bundle):
    manifest = build_manifest(bundle, wiki="enwiki", version="a" * 64)
    assert manifest["cutover_proven"] is False
    verify_manifest(bundle, manifest, expected_sha256=digest(manifest),
                    expected_wiki="enwiki", expected_version="a" * 64)


def test_manifest_rejects_valid_bundle_for_wrong_selected_wiki_or_version(bundle):
    manifest = build_manifest(bundle, wiki="enwiki", version="a" * 64)
    for wiki, version in (("viwiki", "a" * 64), ("enwiki", "b" * 64)):
        with pytest.raises(ValueError):
            verify_manifest(bundle, manifest, expected_sha256=digest(manifest),
                            expected_wiki=wiki, expected_version=version)


def test_tampered_file_and_untrusted_manifest_are_rejected(bundle):
    manifest = build_manifest(bundle, wiki="viwiki", version="b" * 64)
    with pytest.raises(ValueError):
        verify_manifest(bundle, manifest, expected_sha256="0" * 64,
                        expected_wiki="viwiki", expected_version="b" * 64)
    (bundle / "page-index.sqlite").write_bytes(b"changed")
    with pytest.raises(ValueError):
        verify_manifest(bundle, manifest, expected_sha256=digest(manifest),
                        expected_wiki="viwiki", expected_version="b" * 64)


def test_manifest_rejects_path_injection_and_symlinks(bundle):
    manifest = build_manifest(bundle, wiki="enwiki", version="c" * 64)
    manifest["files"]["../../outside"] = manifest["files"].pop("canonical.sqlite")
    with pytest.raises(ValueError):
        verify_manifest(bundle, manifest, expected_sha256=digest(manifest),
                        expected_wiki="enwiki", expected_version="c" * 64)
    target = bundle / "page-index.sqlite"
    target.unlink()
    try:
        target.symlink_to(bundle / "canonical.sqlite")
    except (OSError, NotImplementedError):
        pytest.skip("symlinks unavailable")
    with pytest.raises(ValueError):
        build_manifest(bundle, wiki="enwiki", version="c" * 64)
