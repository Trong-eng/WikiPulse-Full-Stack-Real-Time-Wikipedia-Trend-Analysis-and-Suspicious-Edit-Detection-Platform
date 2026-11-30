"""Verify integrity and provenance consistency of one history Parquet bundle."""

import argparse
import hashlib
import json
import re
import uuid
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.collector.app.history_inventory import _utc, partition_bounds


def verify_bundle(bundle):
    bundle = Path(bundle)
    manifest = json.loads((bundle / "_manifest.json").read_text(encoding="utf-8"))
    version = manifest.get("manifest_version")
    if (type(version) is not int or version not in {1, 2}
            or manifest.get("parquet_file") != "data.parquet"):
        raise ValueError("invalid manifest filename or version")
    if manifest.get("coverage") != "unverified" or manifest.get("source_kind") not in {"snapshot", "bridge", "live"}:
        raise ValueError("invalid source coverage metadata")
    expected_hash = manifest.get("parquet_sha256")
    if not isinstance(expected_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", expected_hash):
        raise ValueError("invalid parquet checksum")
    path = bundle / "data.parquet"
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != expected_hash:
            raise ValueError("parquet checksum mismatch")
    parquet = pq.ParquetFile(path)
    try:
        schema_metadata = parquet.schema_arrow.metadata
        if not isinstance(schema_metadata, dict) or set(schema_metadata) != {b"wikipulse_history"}:
            raise ValueError("unexpected parquet metadata")
        footer = json.loads(schema_metadata[b"wikipulse_history"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("missing parquet metadata") from exc
    required = {"wiki", "start_utc", "end_utc", "source_kind", "coverage", "export_id", "source_index_sha256"}
    if not isinstance(footer, dict) or not required.issubset(footer):
        raise ValueError("missing required provenance metadata")
    specific = {"snapshot": {"snapshot", "source_file"},
                "bridge": {"pagination_complete", "missing_id"}, "live": {"source"}}
    if not specific[manifest["source_kind"]].issubset(footer):
        raise ValueError("missing source-specific provenance metadata")
    if version == 2 and manifest["source_kind"] == "snapshot":
        required_snapshot = {"source_sha256", "requested_start_utc", "requested_end_utc"}
        if not required_snapshot.issubset(footer):
            raise ValueError("missing recovery snapshot metadata")
        source_sha256 = footer["source_sha256"]
        if not isinstance(source_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", source_sha256):
            raise ValueError("invalid recovery snapshot checksum")
        try:
            requested_start = _utc(datetime.fromisoformat(
                footer["requested_start_utc"].replace("Z", "+00:00")
            ))
            requested_end = _utc(datetime.fromisoformat(
                footer["requested_end_utc"].replace("Z", "+00:00")
            ))
        except (AttributeError, TypeError, ValueError) as exc:
            raise ValueError("invalid recovery snapshot interval") from exc
        if requested_start >= requested_end:
            raise ValueError("invalid recovery snapshot interval")
        try:
            nominal_start, nominal_end = partition_bounds(
                footer["source_file"], footer["wiki"], footer["snapshot"]
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("invalid recovery snapshot source") from exc
        effective_start = max(requested_start, nominal_start)
        effective_end = min(requested_end, nominal_end)
        try:
            source_start = _utc(datetime.fromisoformat(footer["start_utc"].replace("Z", "+00:00")))
            source_end = _utc(datetime.fromisoformat(footer["end_utc"].replace("Z", "+00:00")))
        except (AttributeError, TypeError, ValueError) as exc:
            raise ValueError("invalid recovery snapshot effective interval") from exc
        if (effective_start >= effective_end or source_start != effective_start or source_end != effective_end):
            raise ValueError("recovery snapshot effective interval mismatch")
    allowed = required | {
        "snapshot": {"snapshot", "source_file", "source_sha256", "requested_start_utc",
                     "requested_end_utc", "counts"},
        "bridge": {"pagination_complete", "missing_id"},
        "live": {"source", "time_basis", "counts", "source_files_count"},
    }[manifest["source_kind"]]
    if version == 2:
        if "recovery" not in footer or manifest["source_kind"] == "live":
            raise ValueError("missing recovery provenance")
        recovery = footer["recovery"]
        if (not isinstance(recovery, dict)
                or set(recovery) != {"registry_id", "job_id", "route", "rows", "missing"}):
            raise ValueError("invalid recovery provenance")
        try:
            if (str(uuid.UUID(recovery["registry_id"])) != recovery["registry_id"]
                    or type(recovery["job_id"]) is not int or recovery["job_id"] <= 0
                    or type(recovery["rows"]) is not int or recovery["rows"] < 0
                    or recovery["rows"] != manifest.get("rows")
                    or recovery["route"] not in {"recentchanges", "snapshot"}):
                raise ValueError("invalid recovery provenance")
        except (ValueError, TypeError, AttributeError) as exc:
            raise ValueError("invalid recovery provenance") from exc
        if recovery["route"] == "recentchanges":
            if (manifest["source_kind"] != "bridge" or manifest.get("pagination_complete") is not True
                    or type(recovery["missing"]) is not int or recovery["missing"] < 0
                    or recovery["missing"] != manifest.get("missing_id")):
                raise ValueError("invalid bridge recovery provenance")
        elif (manifest["source_kind"] != "snapshot" or recovery["missing"] is not None
              or recovery["route"] != "snapshot" or manifest.get("snapshot") is None):
            raise ValueError("invalid snapshot recovery provenance")
    elif "recovery" in footer:
        raise ValueError("recovery provenance requires manifest version 2")
    if version == 2:
        allowed.add("recovery")
    manifest_only = {"manifest_version", "parquet_file", "parquet_sha256", "rows"}
    if set(footer) - allowed or set(manifest) != set(footer) | manifest_only:
        raise ValueError("unexpected provenance metadata")
    if "counts" in footer:
        allowed_counts = {"inserted", "duplicates", "excluded_hidden", "scanned", "files", "conflicting",
                          "invalid_json", "missing_key_or_time", "invalid_meta_time", "invalid_source_revision_time"}
        try:
            counts = json.loads(footer["counts"])
            if (not isinstance(counts, dict) or set(counts) - allowed_counts
                    or any(isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in counts.values())):
                raise ValueError("invalid counts")
        except (ValueError, TypeError) as exc:
            raise ValueError("invalid counts metadata") from exc
    for key, value in footer.items():
        if key not in manifest or manifest[key] != value:
            raise ValueError("manifest and parquet metadata differ")
    expected_rows = manifest.get("rows")
    if (isinstance(expected_rows, bool) or not isinstance(expected_rows, int) or expected_rows < 0
            or parquet.metadata.num_rows != expected_rows):
        raise ValueError("manifest row count mismatch")
    try:
        start = _utc(datetime.fromisoformat(manifest["start_utc"].replace("Z", "+00:00")))
        end = _utc(datetime.fromisoformat(manifest["end_utc"].replace("Z", "+00:00")))
        wiki = manifest["wiki"]
        export_id = manifest["export_id"]
        kind = manifest["source_kind"]
        if start >= end or wiki not in {"viwiki", "enwiki"}:
            raise ValueError("invalid interval or wiki")
        if str(uuid.UUID(export_id)) != export_id:
            raise ValueError("invalid export ID")
        source_hash = manifest["source_index_sha256"]
        if kind == "bridge":
            if ((version == 2 and (not isinstance(source_hash, str)
                                   or not re.fullmatch(r"[0-9a-f]{64}", source_hash)))
                    or (version == 1 and source_hash is not None)
                    or not isinstance(manifest["pagination_complete"], bool)
                    or isinstance(manifest["missing_id"], bool) or not isinstance(manifest["missing_id"], int)
                    or manifest["missing_id"] < 0):
                raise ValueError("invalid bridge metadata")
        else:
            if not isinstance(source_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", source_hash):
                raise ValueError("invalid source index checksum")
            if kind == "snapshot":
                lo, hi = partition_bounds(manifest["source_file"], wiki, manifest["snapshot"])
                if start < lo or end > hi:
                    raise ValueError("snapshot interval exceeds source partition")
            elif manifest["source"] != "live_bronze_file_sample":
                raise ValueError("invalid LIVE source metadata")
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError("invalid source metadata") from exc
    expected_schema = pa.schema([
        ("wiki", pa.string()), ("revision_id", pa.int64()), ("event_time", pa.timestamp("us", tz="UTC")),
        ("page_id", pa.int64()), ("source_kind", pa.string()), ("coverage", pa.string()),
        ("snapshot_version", pa.string()), ("bridge_pagination_complete", pa.bool_()),
        ("bridge_missing_id", pa.int64()), ("time_basis", pa.string()), ("export_id", pa.string()),
        ("source_index_sha256", pa.string()),
    ])
    if parquet.schema_arrow.remove_metadata() != expected_schema:
        raise ValueError("unexpected parquet schema")
    columns = ["wiki", "revision_id", "event_time", "page_id", "source_kind", "coverage", "snapshot_version",
               "bridge_pagination_complete", "bridge_missing_id", "time_basis", "export_id",
               "source_index_sha256"]
    if not set(columns).issubset(parquet.schema_arrow.names):
        raise ValueError("missing parquet provenance columns")
    expected_basis = {"snapshot": {"snapshot_event_time"}, "bridge": {"recentchanges_event_time"},
                      "live": {"source_revision_time", "meta_dt_fallback"}}[kind]
    for batch in parquet.iter_batches(columns=columns):
        for row in batch.to_pylist():
            if (row["wiki"] != wiki or row["source_kind"] != kind or row["coverage"] != "unverified"
                    or row["export_id"] != export_id or row["source_index_sha256"] != manifest.get("source_index_sha256")
                    or row["snapshot_version"] != manifest.get("snapshot")
                    or row["bridge_pagination_complete"] != manifest.get("pagination_complete")
                    or row["bridge_missing_id"] != manifest.get("missing_id")
                    or row["time_basis"] not in expected_basis):
                raise ValueError("parquet row provenance mismatch")
            if (isinstance(row["revision_id"], bool) or not isinstance(row["revision_id"], int)
                    or row["revision_id"] <= 0 or row["event_time"] is None
                    or (row["page_id"] is not None and row["page_id"] <= 0)
                    or not start <= _utc(row["event_time"]) < end):
                raise ValueError("invalid revision row")
    return {"integrity": "validated", "coverage": "unverified", "rows": expected_rows,
            "source_kind": kind, "wiki": wiki, "pagination_complete": manifest.get("pagination_complete")}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    args = parser.parse_args()
    print(json.dumps(verify_bundle(args.bundle), sort_keys=True))


if __name__ == "__main__":
    main()
