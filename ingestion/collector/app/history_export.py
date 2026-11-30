"""Export one privacy-minimized history staging database to Parquet for Spark."""

import argparse
import ctypes
import errno
import hashlib
import json
import os
import sqlite3
import sys
import tempfile
import uuid
from contextlib import closing
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.collector.app.history_inventory import _utc, partition_bounds
from ingestion.collector.app.history_recovery import (
    read_recovery_job,
    recovery_staging_path,
    stamp,
    validate_recovery_job,
)


def _publish_directory(temporary, output):
    """Atomically publish a directory without replacing an existing target."""
    if os.name == "nt":
        os.rename(temporary, output)
        return
    if not sys.platform.startswith("linux"):
        raise OSError(errno.ENOTSUP, "atomic no-replace directory publication unsupported")
    libc = ctypes.CDLL(None, use_errno=True)
    rename = getattr(libc, "renameat2", None)
    if rename is None:
        raise OSError(errno.ENOTSUP, "renameat2 unavailable")
    rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    rename.restype = ctypes.c_int
    if rename(-100, os.fsencode(temporary), -100, os.fsencode(output), 1) != 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), str(output))


def export_parquet(source, output, source_kind, *, recovery=None, expected_job=None):
    if source_kind not in {"snapshot", "bridge", "live"}:
        raise ValueError("invalid source kind")
    source, output = Path(source).resolve(), Path(output).resolve()
    if output.exists():
        raise FileExistsError(output)
    source_stat = source.stat()
    source_fingerprint = None
    wal_path = Path(str(source) + "-wal")
    if source_kind != "bridge" or recovery is not None:
        if wal_path.exists() and wal_path.stat().st_size:
            raise ValueError("cannot fingerprint staging database with an active WAL")
        with source.open("rb") as source_file:
            source_fingerprint = hashlib.file_digest(source_file, "sha256").hexdigest()
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        columns = {row[1] for row in db.execute("PRAGMA table_info(revisions)")}
        if not {"wiki", "revision_id", "event_time"}.issubset(columns):
            raise ValueError("invalid staging schema")
        if source_kind == "bridge":
            run_columns = {row[1] for row in db.execute("PRAGMA table_info(run)")}
            if not {"id", "wiki", "start", "end", "complete", "missing"}.issubset(run_columns):
                raise ValueError("invalid bridge metadata")
            if recovery is not None and "cursor" not in run_columns:
                raise ValueError("recovery bridge pagination metadata is incomplete")
            cursor_column = "cursor" if "cursor" in run_columns else "NULL"
            state = db.execute(
                f"SELECT wiki,start,end,complete,missing,{cursor_column} FROM run WHERE id=1"
            ).fetchone()
            if state is None:
                raise ValueError("missing bridge metadata")
            metadata = dict(zip(("wiki", "start_utc", "end_utc", "pagination_complete", "missing_id",
                                 "cursor"), state))
            if recovery is not None and (type(metadata["pagination_complete"]) is not int
                                         or metadata["pagination_complete"] != 1
                                         or metadata["cursor"] is not None):
                raise ValueError("recovery bridge pagination is incomplete")
            metadata["pagination_complete"] = bool(metadata["pagination_complete"])
            metadata.pop("cursor")
        else:
            raw = dict(db.execute("SELECT key,value FROM metadata"))
            required_snapshot = {"wiki", "snapshot", "source_file"}
            if source_kind == "snapshot":
                if recovery is not None:
                    required_snapshot |= {"source_sha256", "start_utc", "end_utc",
                                          "requested_start_utc", "requested_end_utc"}
                if not required_snapshot.issubset(raw):
                    raise ValueError("missing recovery snapshot metadata" if recovery is not None
                                     else "missing snapshot metadata")
            if source_kind == "live" and raw.get("source") != "live_bronze_file_sample":
                raise ValueError("invalid LIVE provenance")
            metadata = {key: raw[key] for key in (
                "wiki", "snapshot", "source_file", "source_sha256", "start_utc", "end_utc",
                "requested_start_utc", "requested_end_utc", "source", "time_basis", "counts"
            ) if key in raw}
            if source_kind == "live":
                tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                metadata["source_files_count"] = (
                    db.execute("SELECT COUNT(*) FROM source_files").fetchone()[0]
                    if "source_files" in tables else None
                )
        export_id = str(uuid.uuid4())
        metadata.update({"source_kind": source_kind, "coverage": "unverified", "export_id": export_id,
                         "source_index_sha256": source_fingerprint})
        if recovery is not None:
            required_recovery_keys = {"registry_id", "job_id", "route", "rows", "missing"}
            if set(recovery) != required_recovery_keys:
                raise ValueError("invalid recovery metadata")
            if (not isinstance(recovery["registry_id"], str)
                    or str(uuid.UUID(recovery["registry_id"])) != recovery["registry_id"]
                    or type(recovery["job_id"]) is not int or recovery["job_id"] <= 0
                    or type(recovery["rows"]) is not int or recovery["rows"] < 0
                    or recovery["route"] not in {"recentchanges", "snapshot"}
                    or (recovery["route"] == "recentchanges"
                        and (type(recovery["missing"]) is not int or recovery["missing"] < 0))
                    or (recovery["route"] == "snapshot" and recovery["missing"] is not None)):
                raise ValueError("invalid recovery metadata")
            if ((recovery["route"], source_kind) not in
                    {("recentchanges", "bridge"), ("snapshot", "snapshot")}
                    or expected_job is None):
                raise ValueError("recovery source route mismatch")
            if (expected_job.get("registry_id") != recovery["registry_id"]
                    or expected_job.get("id") != recovery["job_id"]
                    or expected_job.get("wiki") != metadata.get("wiki")):
                raise ValueError("recovery job identity mismatch")
            requested_start = metadata.get("requested_start_utc", metadata.get("start_utc"))
            requested_end = metadata.get("requested_end_utc", metadata.get("end_utc"))
            if source_kind == "snapshot" and recovery is not None:
                try:
                    requested_start_value = stamp(requested_start)
                    requested_end_value = stamp(requested_end)
                except (AttributeError, TypeError, ValueError) as exc:
                    raise ValueError("invalid recovery snapshot interval") from exc
                if requested_start_value >= requested_end_value:
                    raise ValueError("invalid recovery snapshot interval")
            validate_recovery_job(
                expected_job, wiki=metadata["wiki"], start=requested_start, end=requested_end,
                route=recovery["route"], rows=recovery["rows"], missing=recovery["missing"])
            if source_kind == "snapshot":
                source_file = Path(expected_job["snapshot_file"])
                if (metadata.get("snapshot") != expected_job.get("snapshot_id")
                        or metadata.get("source_file") != source_file.name
                        or not source_file.is_file()):
                    raise ValueError("recovery snapshot identity mismatch")
                with source_file.open("rb") as snapshot_stream:
                    snapshot_hash = hashlib.file_digest(snapshot_stream, "sha256").hexdigest()
                if metadata.get("source_sha256") != snapshot_hash:
                    raise ValueError("recovery snapshot checksum mismatch")
                nominal_start, nominal_end = partition_bounds(
                    metadata["source_file"], metadata["wiki"], metadata["snapshot"]
                )
                effective_start = max(requested_start_value, nominal_start)
                effective_end = min(requested_end_value, nominal_end)
                if (stamp(metadata["start_utc"]) != effective_start
                        or stamp(metadata["end_utc"]) != effective_end):
                    raise ValueError("recovery snapshot scope mismatch")
            elif metadata.get("missing_id") != recovery["missing"]:
                raise ValueError("recovery bridge missing count mismatch")
            metadata["recovery"] = recovery
        if metadata.get("wiki") not in {"viwiki", "enwiki"}:
            raise ValueError("invalid source wiki")
        try:
            lower = _utc(datetime.fromisoformat(metadata["start_utc"].replace("Z", "+00:00")))
            upper = _utc(datetime.fromisoformat(metadata["end_utc"].replace("Z", "+00:00")))
            if source_kind == "snapshot":
                nominal_start, nominal_end = partition_bounds(
                    metadata["source_file"], metadata["wiki"], metadata["snapshot"]
                )
                metadata.setdefault("requested_start_utc", metadata["start_utc"])
                metadata.setdefault("requested_end_utc", metadata["end_utc"])
                lower, upper = max(lower, nominal_start), min(upper, nominal_end)
                metadata["start_utc"], metadata["end_utc"] = lower.isoformat(), upper.isoformat()
            if lower >= upper:
                raise ValueError("invalid source interval")
        except (KeyError, TypeError, AttributeError) as exc:
            raise ValueError("missing or invalid source interval") from exc
        snapshot_version = metadata.get("snapshot")
        pagination_complete = bool(metadata["pagination_complete"]) if source_kind == "bridge" else None
        missing_id = metadata.get("missing_id") if source_kind == "bridge" else None
        schema = pa.schema([
            ("wiki", pa.string()), ("revision_id", pa.int64()),
            ("event_time", pa.timestamp("us", tz="UTC")), ("page_id", pa.int64()),
            ("source_kind", pa.string()), ("coverage", pa.string()),
            ("snapshot_version", pa.string()), ("bridge_pagination_complete", pa.bool_()),
            ("bridge_missing_id", pa.int64()), ("time_basis", pa.string()),
            ("export_id", pa.string()), ("source_index_sha256", pa.string()),
        ], metadata={b"wikipulse_history": json.dumps(metadata, sort_keys=True).encode("utf-8")})
        # Bridge audit v1 does not authenticate page IDs, even if a staging file
        # happens to contain them. Keep them out of publication until v2 proof.
        page = "page_id" if source_kind != "bridge" and "page_id" in columns else "NULL"
        source_time = "source_revision_time" if source_kind == "live" and "source_revision_time" in columns else "NULL"
        cursor = db.execute(f"SELECT wiki,revision_id,event_time,{page},{source_time} "
                            "FROM revisions ORDER BY wiki,revision_id")
        temporary = Path(tempfile.mkdtemp(prefix=".history-export-", dir=output.parent)).resolve()
        if temporary.parent != output.parent or not temporary.name.startswith(".history-export-"):
            raise ValueError("unsafe temporary directory")
        parquet_path = temporary / "data.parquet"
        manifest_path = temporary / "_manifest.json"
        total = 0
        try:
            with pq.ParquetWriter(parquet_path, schema, compression="snappy") as writer:
                while rows := cursor.fetchmany(50_000):
                    records = []
                    for wiki, rid, event_stamp, pid, revision_stamp in rows:
                        if wiki != metadata["wiki"]:
                            raise ValueError("row wiki does not match source metadata")
                        if isinstance(rid, bool) or not isinstance(rid, int) or rid <= 0:
                            raise ValueError("invalid revision ID")
                        chosen = revision_stamp if source_kind == "live" and revision_stamp else event_stamp
                        event_time = _utc(datetime.fromisoformat(chosen.replace("Z", "+00:00")))
                        if not lower <= event_time < upper:
                            raise ValueError("row event time is outside source interval")
                        basis = ("source_revision_time" if revision_stamp else "meta_dt_fallback") if source_kind == "live" else (
                            "snapshot_event_time" if source_kind == "snapshot" else "recentchanges_event_time"
                        )
                        records.append({"wiki": wiki, "revision_id": rid,
                                        "event_time": event_time,
                                        "page_id": pid, "source_kind": source_kind, "coverage": "unverified",
                                        "snapshot_version": snapshot_version,
                                        "bridge_pagination_complete": pagination_complete,
                                        "bridge_missing_id": missing_id, "time_basis": basis,
                                        "export_id": export_id, "source_index_sha256": source_fingerprint})
                    writer.write_table(pa.Table.from_pylist(records, schema=schema))
                    total += len(records)
            if recovery is not None and total != recovery["rows"]:
                raise ValueError("recovery exported row count mismatch")
            if source_kind != "bridge" or recovery is not None:
                final_stat = source.stat()
                with source.open("rb") as final_source:
                    final_fingerprint = hashlib.file_digest(final_source, "sha256").hexdigest()
                if ((source_stat.st_size, source_stat.st_mtime_ns) != (final_stat.st_size, final_stat.st_mtime_ns)
                        or (wal_path.exists() and wal_path.stat().st_size)
                        or final_fingerprint != source_fingerprint):
                    raise ValueError("source changed during export")
            with parquet_path.open("rb") as exported:
                parquet_hash = hashlib.file_digest(exported, "sha256").hexdigest()
            manifest = {**metadata, "rows": total, "parquet_file": "data.parquet",
                        "parquet_sha256": parquet_hash,
                        "manifest_version": 2 if recovery is not None else 1}
            with manifest_path.open("x", encoding="utf-8") as manifest_file:
                json.dump(manifest, manifest_file, sort_keys=True, indent=2)
                manifest_file.write("\n")
            _publish_directory(temporary, output)
        finally:
            if temporary.exists():
                parquet_path.unlink(missing_ok=True)
                manifest_path.unlink(missing_ok=True)
                temporary.rmdir()
    return {"rows": total, "source_kind": source_kind, "coverage": "unverified"}


def export_recovery_job(recovery_db, job_id, output):
    recovery_db = Path(recovery_db).resolve()
    job = read_recovery_job(recovery_db, job_id)
    if job["registry_id"] is None:
        raise ValueError("legacy recovery registry has no export identity")
    validate_recovery_job(job, wiki=job["wiki"], start=job["start"], end=job["end"],
                          route=job["route"], rows=job["rows"], missing=job["missing"])
    if job["kind"] not in {"candidate", "heartbeat", "checkpoint", "offset", "resume_rejected"}:
        raise ValueError("unsupported recovery job kind")
    if job["route"] == "snapshot" and job["snapshot_file"] is None:
        raise ValueError("recovery snapshot source is missing")
    staging = recovery_staging_path(recovery_db, job_id, job["route"])
    if not staging.is_file():
        raise ValueError("recovery staging is missing")
    recovery = {"registry_id": job["registry_id"], "job_id": job_id, "route": job["route"],
                "rows": job["rows"], "missing": job["missing"]}
    source_kind = "bridge" if job["route"] == "recentchanges" else "snapshot"
    return export_parquet(staging, output, source_kind, recovery=recovery, expected_job=job)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--source-kind", choices=("snapshot", "bridge", "live"))
    parser.add_argument("--recovery-db", type=Path)
    parser.add_argument("--job-id", type=int)
    args = parser.parse_args()
    if args.recovery_db is not None or args.job_id is not None:
        if args.recovery_db is None or args.job_id is None or args.source is not None or args.source_kind is not None:
            parser.error("--recovery-db and --job-id must be used together without --source/--source-kind")
        result = export_recovery_job(args.recovery_db, args.job_id, args.output)
    else:
        if args.source is None or args.source_kind is None:
            parser.error("--source and --source-kind are required")
        result = export_parquet(args.source, args.output, args.source_kind)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
