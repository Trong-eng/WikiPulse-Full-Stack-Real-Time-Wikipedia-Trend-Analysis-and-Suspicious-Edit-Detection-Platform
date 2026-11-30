"""Pin and verify six pre-uploaded S3 objects; no upload or promotion occurs."""

import argparse
import hashlib
import json
import re
from contextlib import closing
from pathlib import Path

from ingestion.collector.app.history_eks_transfer import FILES, validate_manifest, verify_manifest


def _location(bucket, prefix):
    if (not isinstance(bucket, str) or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket)
            or not isinstance(prefix, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9/_-]{0,127}", prefix)
            or "//" in prefix or prefix.endswith("/")):
        raise ValueError("invalid S3 destination")


def _version(value):
    if not isinstance(value, str) or not value or value == "null":
        raise ValueError("S3 object is not versioned")
    return value


def _read_object(client, bucket, key, version, info, target=None):
    response = client.get_object(Bucket=bucket, Key=key, VersionId=_version(version))
    with closing(response["Body"]) as body:
        if response.get("ContentLength") != info["bytes"]:
            raise ValueError("S3 object size mismatch")
        digest, size = hashlib.sha256(), 0
        while chunk := body.read(1024 * 1024):
            size += len(chunk)
            if size > info["bytes"]:
                raise ValueError("S3 object exceeds declared size")
            digest.update(chunk)
            if target is not None:
                target.write(chunk)
        if size != info["bytes"] or digest.hexdigest() != info["sha256"]:
            raise ValueError("S3 object checksum mismatch")


def pin_uploaded(client, root, manifest, *, bucket, prefix, expected_sha256, expected_wiki, expected_version):
    """Read exactly six uploaded objects and return their checked S3 VersionIds.

    The caller uploads those six fixed keys separately; this function cannot
    publish a marker or certify the semantic contents or a cutover.
    """
    _location(bucket, prefix)
    verify_manifest(root, manifest, expected_sha256=expected_sha256, expected_wiki=expected_wiki,
                    expected_version=expected_version)
    if client.get_bucket_versioning(Bucket=bucket).get("Status") != "Enabled":
        raise ValueError("S3 bucket versioning is not enabled")
    versions = {}
    for name in sorted(FILES):
        key, info = prefix + "/" + name, manifest["files"][name]
        head = client.head_object(Bucket=bucket, Key=key)
        version = _version(head.get("VersionId"))
        if head.get("ContentLength") != info["bytes"]:
            raise ValueError("S3 object size mismatch")
        _read_object(client, bucket, key, version, info)
        versions[name] = version
    # Source must still match after network transfer; writers must be excluded.
    verify_manifest(root, manifest, expected_sha256=expected_sha256, expected_wiki=expected_wiki,
                    expected_version=expected_version)
    return {"bucket": bucket, "prefix": prefix, "manifest_sha256": expected_sha256,
            "wiki": expected_wiki, "version": expected_version, "files": versions}


def download_pinned(client, destination, manifest, receipt, *, bucket, prefix,
                    expected_sha256, expected_wiki, expected_version):
    """Download pinned objects to a new directory; a marker verifies bytes only."""
    _location(bucket, prefix)
    validate_manifest(manifest, expected_sha256=expected_sha256, expected_wiki=expected_wiki,
                      expected_version=expected_version)
    if (not isinstance(receipt, dict)
            or set(receipt) != {"bucket", "prefix", "manifest_sha256", "wiki", "version", "files"}
            or receipt["bucket"] != bucket or receipt["prefix"] != prefix
            or receipt["manifest_sha256"] != expected_sha256 or receipt["wiki"] != expected_wiki
            or receipt["version"] != expected_version or not isinstance(receipt["files"], dict)
            or set(receipt["files"]) != FILES):
        raise ValueError("invalid pinned receipt")
    for version in receipt["files"].values():
        _version(version)
    destination = Path(destination).absolute()
    if any(part.is_symlink() for part in (destination, *destination.parents)):
        raise ValueError("symlink paths are not allowed")
    destination.mkdir()
    for name in sorted(FILES):
        path = destination.joinpath(*name.split("/"))
        path.parent.mkdir(exist_ok=True)
        with path.open("xb") as output:
            _read_object(client, bucket, prefix + "/" + name, receipt["files"][name],
                         manifest["files"][name], output)
    verify_manifest(destination, manifest, expected_sha256=expected_sha256, expected_wiki=expected_wiki,
                    expected_version=expected_version)
    with (destination / "_TRANSFER_VERIFIED").open("x", encoding="utf-8") as marker:
        marker.write(expected_sha256 + "\n")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="action", required=True)
    for action in ("pin", "download"):
        sub = subparsers.add_parser(action)
        sub.add_argument("--bucket", required=True)
        sub.add_argument("--prefix", required=True)
        sub.add_argument("--manifest", type=Path, required=True)
        sub.add_argument("--expected-sha256", required=True)
        sub.add_argument("--expected-wiki", choices=("enwiki", "viwiki"), required=True)
        sub.add_argument("--expected-version", required=True)
        if action == "pin":
            sub.add_argument("--root", type=Path, required=True)
        else:
            sub.add_argument("--destination", type=Path, required=True)
            sub.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args(argv)
    import boto3  # Optional dependency, needed only for S3 operations.

    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    client = boto3.client("s3")
    common = {"bucket": args.bucket, "prefix": args.prefix, "expected_sha256": args.expected_sha256,
              "expected_wiki": args.expected_wiki, "expected_version": args.expected_version}
    if args.action == "pin":
        print(json.dumps(pin_uploaded(client, args.root, manifest, **common), sort_keys=True))
    else:
        receipt = json.loads(args.receipt.read_text(encoding="utf-8"))
        download_pinned(client, args.destination, manifest, receipt, **common)
        print("Pinned transfer checksums verified; semantic verification remains required.")


if __name__ == "__main__":
    main()
