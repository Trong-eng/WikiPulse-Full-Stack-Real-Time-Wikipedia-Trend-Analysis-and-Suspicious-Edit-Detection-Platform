"""Synthetic S3 test: pinned versions and checksums, without AWS mutations."""

import hashlib
import io
import json
import sys
from types import SimpleNamespace

import pytest

from ingestion.collector.app.history_eks_s3 import download_pinned, main, pin_uploaded
from ingestion.collector.app.history_eks_transfer import FILES, build_manifest, manifest_bytes


class FakeS3:
    def __init__(self):
        self.objects = {}
        self.enabled = True

    def get_bucket_versioning(self, *, Bucket):
        return {"Status": "Enabled" if self.enabled else "Suspended"}

    def head_object(self, *, Bucket, Key):
        versions = self.objects[(Bucket, Key)]
        version, data = versions[-1]
        return {"VersionId": version, "ContentLength": len(data)}

    def get_object(self, *, Bucket, Key, VersionId):
        data = dict(self.objects[(Bucket, Key)])[VersionId]
        return {"ContentLength": len(data), "Body": io.BytesIO(data)}


@pytest.fixture
def case(tmp_path):
    root = tmp_path / "source"
    (root / "publication").mkdir(parents=True)
    client = FakeS3()
    for index, name in enumerate(sorted(FILES)):
        data = f"fixture-{index}".encode()
        (root / name).write_bytes(data)
        client.objects[("bucket", "stage/" + name)] = [(f"v{index}", data)]
    manifest = build_manifest(root, wiki="viwiki", version="a" * 64)
    digest = hashlib.sha256(manifest_bytes(manifest)).hexdigest()
    return client, root, manifest, digest, tmp_path / "destination"


def test_pin_and_download_uses_verified_versions_even_if_latest_changes(case):
    client, root, manifest, digest, dest = case
    receipt = pin_uploaded(client, root, manifest, bucket="bucket", prefix="stage",
                           expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    client.objects[("bucket", "stage/page-index.sqlite")].append(("new", b"wrong"))
    download_pinned(client, dest, manifest, receipt, bucket="bucket", prefix="stage",
                    expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    assert (dest / "page-index.sqlite").read_bytes() == (root / "page-index.sqlite").read_bytes()
    assert (dest / "_TRANSFER_VERIFIED").is_file()


def test_unversioned_or_corrupt_object_fails_before_receipt(case):
    client, root, manifest, digest, _ = case
    client.enabled = False
    with pytest.raises(ValueError):
        pin_uploaded(client, root, manifest, bucket="bucket", prefix="stage",
                     expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    client.enabled = True
    client.objects[("bucket", "stage/page-index.sqlite")].append(("null", b"fixture-1"))
    with pytest.raises(ValueError):
        pin_uploaded(client, root, manifest, bucket="bucket", prefix="stage",
                     expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    client.objects[("bucket", "stage/page-index.sqlite")].append(("bad", b"corrupt"))
    with pytest.raises(ValueError):
        pin_uploaded(client, root, manifest, bucket="bucket", prefix="stage",
                     expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)


def test_source_mutated_during_transfer_fails_before_receipt(case):
    client, root, manifest, digest, _ = case
    get_object = client.get_object

    def tamper(**kwargs):
        response = get_object(**kwargs)
        (root / "page-index.sqlite").write_bytes(b"changed")
        return response

    client.get_object = tamper
    with pytest.raises(ValueError):
        pin_uploaded(client, root, manifest, bucket="bucket", prefix="stage",
                     expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)


def test_wrong_receipt_or_interrupted_download_never_marks_ready(case):
    client, root, manifest, digest, dest = case
    receipt = pin_uploaded(client, root, manifest, bucket="bucket", prefix="stage",
                           expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    receipt["files"]["canonical.sqlite"] = "missing-version"
    with pytest.raises((KeyError, ValueError)):
        download_pinned(client, dest, manifest, receipt, bucket="bucket", prefix="stage",
                        expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    assert not (dest / "_TRANSFER_VERIFIED").exists()


def test_receipt_cannot_add_arbitrary_paths(case):
    client, root, manifest, digest, dest = case
    receipt = pin_uploaded(client, root, manifest, bucket="bucket", prefix="stage",
                           expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    receipt["files"]["../../other"] = "v1"
    with pytest.raises(ValueError):
        download_pinned(client, dest, manifest, receipt, bucket="bucket", prefix="stage",
                        expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    assert not dest.exists()


@pytest.mark.parametrize("interrupted", [False, True])
def test_truncated_or_interrupted_download_requires_new_staging_for_retry(case, interrupted):
    client, root, manifest, digest, dest = case
    receipt = pin_uploaded(client, root, manifest, bucket="bucket", prefix="stage",
                           expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    original = client.get_object

    class BrokenBody(io.BytesIO):
        def read(self, *args):
            raise OSError("synthetic interrupted stream")

    def fail(**kwargs):
        result = original(**kwargs)
        if kwargs["Key"].endswith("page-index.sqlite"):
            data = result["Body"].read()
            result["Body"] = BrokenBody(data) if interrupted else io.BytesIO(data[:-1])
        return result

    client.get_object = fail
    with pytest.raises((OSError, ValueError)):
        download_pinned(client, dest, manifest, receipt, bucket="bucket", prefix="stage",
                        expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    assert not (dest / "_TRANSFER_VERIFIED").exists()
    client.get_object = original
    retry = dest.parent / "retry"
    download_pinned(client, retry, manifest, receipt, bucket="bucket", prefix="stage",
                    expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    assert (retry / "_TRANSFER_VERIFIED").is_file()


def test_download_cli_uses_injected_s3_and_trusted_selection(case, monkeypatch, capsys):
    client, root, manifest, digest, dest = case
    receipt = pin_uploaded(client, root, manifest, bucket="bucket", prefix="stage",
                           expected_sha256=digest, expected_wiki="viwiki", expected_version="a" * 64)
    manifest_path, receipt_path = root.parent / "manifest.json", root.parent / "receipt.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
    monkeypatch.setitem(sys.modules, "boto3", SimpleNamespace(client=lambda service: client))
    main(["download", "--destination", str(dest), "--manifest", str(manifest_path), "--receipt",
          str(receipt_path), "--bucket", "bucket", "--prefix", "stage", "--expected-sha256", digest,
          "--expected-wiki", "viwiki", "--expected-version", "a" * 64])
    assert (dest / "_TRANSFER_VERIFIED").is_file()
    assert "semantic verification remains required" in capsys.readouterr().out
