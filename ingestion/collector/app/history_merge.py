"""Build isolated, versioned revision batches without touching streaming state."""

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import tempfile
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.collector.app.history_export import _publish_directory
from ingestion.collector.app.history_inventory import _utc, partition_bounds
from ingestion.collector.app.history_recovery import (
    read_recovery_job,
    recovery_staging_path,
    validate_recovery_job,
)
from ingestion.collector.app.history_verify_bundle import verify_bundle

TIME = pa.timestamp("us", tz="UTC")
SCHEMAS = {
    "observations.parquet": pa.schema([
        ("wiki", pa.string()), ("revision_id", pa.int64()), ("event_time", TIME),
        ("page_id", pa.int64()), ("time_basis", pa.string()), ("source_id", pa.string())]),
    "revisions.parquet": pa.schema([
        ("wiki", pa.string()), ("revision_id", pa.int64()), ("status", pa.string()),
        ("event_time", TIME), ("page_id", pa.int64()), ("observation_count", pa.int64())]),
    "counts.parquet": pa.schema([
        ("wiki", pa.string()), ("period", pa.string()), ("bucket_start", TIME), ("bucket_end", TIME),
        ("interval_start", TIME), ("interval_end", TIME), ("partial", pa.bool_()),
        ("revision_count", pa.int64()), ("coverage", pa.string())]),
}
STATUSES = {"eligible", "hidden", "deleted", "inaccessible", "timestamp_conflict",
            "page_conflict", "unresolved_time", "outside_interval"}


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _stamp(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime):
        raise ValueError("timestamp must be a timezone-aware datetime")
    return _utc(value).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _corrections(records, wiki):
    fields = {"wiki", "revision_id", "status", "checked_at", "source", "evidence_sha256", "reviewed"}
    normalized = {}
    states = {}
    for record in records:
        if (not isinstance(record, dict) or set(record) != fields or record["wiki"] != wiki
                or type(record["revision_id"]) is not int or record["revision_id"] <= 0
                or record["revision_id"] > 2**63 - 1 or record["reviewed"] is not True
                or record["status"] not in {"public", "hidden", "deleted", "inaccessible"}
                or record["source"] not in {"api", "snapshot", "review"}
                or not isinstance(record["evidence_sha256"], str)
                or not re.fullmatch(r"[0-9a-f]{64}", record["evidence_sha256"])):
            raise ValueError("invalid reviewed correction")
        record = {**record, "checked_at": _stamp(record["checked_at"])}
        key = record["revision_id"], record["checked_at"]
        if key in states and states[key] != record["status"]:
            raise ValueError("conflicting corrections at the same check time")
        states[key] = record["status"]
        normalized[_json(record)] = record
    return [normalized[key] for key in sorted(normalized)]


def _sources(bundles):
    sources, exports = {}, {}
    for bundle in bundles:
        path = Path(bundle).resolve()
        raw = (path / "_manifest.json").read_bytes()
        manifest = json.loads(raw)
        if not isinstance(manifest, dict) or not isinstance(manifest.get("export_id"), str):
            raise ValueError("invalid source manifest")
        source_id = hashlib.sha256(_json(manifest).encode()).hexdigest()
        export = manifest["export_id"]
        if export in exports and exports[export] != source_id:
            raise ValueError("export identity has conflicting manifests")
        exports[export] = source_id
        sources[source_id] = {"source_id": source_id, "path": path, "raw": raw, "manifest": manifest}
    if not sources:
        raise ValueError("at least one source bundle is required")
    return [sources[key] for key in sorted(sources)]


def _check_sources(sources):
    for source in sources:
        path = source["path"]
        if ((path / "_manifest.json").read_bytes() != source["raw"]
                or _digest(path / "data.parquet") != source["manifest"]["parquet_sha256"]):
            raise ValueError("source bundle changed during merge")


def _validate_recovery_staging(recovery_db, job, recovery, manifest):
    staging = recovery_staging_path(recovery_db, job["id"], job["route"])
    if not staging.is_file():
        raise ValueError("recovery staging is missing")
    wal_path = Path(str(staging) + "-wal")
    try:
        with closing(sqlite3.connect(staging.as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "revisions" not in tables:
                raise ValueError("invalid recovery staging")
            revision_columns = {row[1] for row in db.execute("PRAGMA table_info(revisions)")}
            if not {"wiki", "revision_id", "event_time"}.issubset(revision_columns):
                raise ValueError("invalid recovery staging")
            row_count = db.execute("SELECT COUNT(*) FROM revisions").fetchone()[0]
            foreign_wiki = db.execute(
                "SELECT COUNT(*) FROM revisions WHERE wiki IS NULL OR wiki<>?", (job["wiki"],)
            ).fetchone()[0]
            if row_count != recovery["rows"] or foreign_wiki:
                raise ValueError("recovery staging row count or wiki mismatch")
            if job["route"] == "recentchanges":
                run_columns = {row[1] for row in db.execute("PRAGMA table_info(run)")}
                if not {"id", "wiki", "start", "end", "complete", "missing", "cursor"}.issubset(run_columns):
                    raise ValueError("recovery bridge pagination metadata is incomplete")
                state = db.execute(
                    "SELECT wiki,start,end,complete,missing,cursor FROM run WHERE id=1"
                ).fetchone()
                if (state is None or state[0] != job["wiki"]
                        or _stamp(state[1]) != _stamp(job["start"])
                        or _stamp(state[2]) != _stamp(job["end"])
                        or type(state[3]) is not int or state[3] != 1 or state[4] != job["missing"]
                        or type(state[4]) is not int or state[5] is not None
                        or manifest.get("pagination_complete") is not True
                        or manifest.get("missing_id") != recovery["missing"]):
                    raise ValueError("recovery bridge pagination or scope mismatch")
                if not isinstance(manifest.get("source_index_sha256"), str):
                    raise ValueError("recovery bridge staging checksum is missing")
                if wal_path.exists() and wal_path.stat().st_size:
                    raise ValueError("recovery bridge staging changed during export")
                if _digest(staging) != manifest["source_index_sha256"]:
                    raise ValueError("recovery bridge staging checksum mismatch")
            else:
                if "metadata" not in tables:
                    raise ValueError("recovery snapshot metadata is missing")
                metadata_rows = db.execute("SELECT key,value FROM metadata").fetchall()
                metadata = dict(metadata_rows)
                if len(metadata) != len(metadata_rows):
                    raise ValueError("duplicate recovery snapshot metadata")
                if not {"wiki", "snapshot", "source_file", "source_sha256", "start_utc", "end_utc",
                        "requested_start_utc", "requested_end_utc"}.issubset(metadata):
                    raise ValueError("recovery snapshot metadata is incomplete")
                source_file = Path(job["snapshot_file"] or "")
                if not source_file.is_file():
                    raise ValueError("recovery snapshot source is missing")
                source_hash = _digest(source_file)
                nominal_start, nominal_end = partition_bounds(
                    source_file.name, job["wiki"], job["snapshot_id"]
                )
                effective_start = max(_stamp(job["start"]), _stamp(nominal_start))
                effective_end = min(_stamp(job["end"]), _stamp(nominal_end))
                if (metadata["wiki"] != job["wiki"] or metadata["snapshot"] != job["snapshot_id"]
                        or metadata["source_file"] != source_file.name
                        or manifest.get("snapshot") != job["snapshot_id"]
                        or manifest.get("source_file") != source_file.name
                        or _stamp(metadata["requested_start_utc"]) != _stamp(job["start"])
                        or _stamp(metadata["requested_end_utc"]) != _stamp(job["end"])
                        or _stamp(manifest.get("requested_start_utc")) != _stamp(job["start"])
                        or _stamp(manifest.get("requested_end_utc")) != _stamp(job["end"])):
                    raise ValueError("recovery snapshot identity, scope, or checksum mismatch")
                if (_stamp(metadata["start_utc"]) != effective_start
                        or _stamp(metadata["end_utc"]) != effective_end
                        or _stamp(manifest.get("start_utc")) != effective_start
                        or _stamp(manifest.get("end_utc")) != effective_end):
                    raise ValueError("recovery snapshot scope mismatch")
                if (metadata["source_sha256"] != source_hash
                        or manifest.get("source_sha256") != source_hash):
                    raise ValueError("recovery snapshot checksum mismatch")
                if wal_path.exists() and wal_path.stat().st_size:
                    raise ValueError("recovery snapshot staging changed during export")
                if _digest(staging) != manifest.get("source_index_sha256"):
                    raise ValueError("recovery snapshot staging checksum mismatch")
    except sqlite3.Error as exc:
        raise ValueError("recovery staging unavailable or invalid") from exc


def _validate_recovery_sources(sources, *, recovery_db, wiki):
    seen_jobs = set()
    for source in sources:
        manifest = source["manifest"]
        recovery = manifest.get("recovery")
        if manifest.get("source_kind") == "bridge" and recovery is None:
            raise ValueError("bridge source requires a recovery job link")
        if recovery is None:
            continue
        if recovery_db is None:
            raise ValueError("recovery database is required for final merge")
        if manifest.get("manifest_version") != 2:
            raise ValueError("recovery source requires manifest version 2")
        if (not isinstance(recovery, dict)
                or set(recovery) != {"registry_id", "job_id", "route", "rows", "missing"}
                or not isinstance(recovery["registry_id"], str)
                or type(recovery["job_id"]) is not int or recovery["job_id"] <= 0
                or recovery["route"] not in {"recentchanges", "snapshot"}
                or type(recovery["rows"]) is not int or recovery["rows"] < 0):
            raise ValueError("invalid recovery provenance")
        identity = recovery["registry_id"], recovery["job_id"]
        if identity in seen_jobs:
            raise ValueError("duplicate recovery job in final merge")
        seen_jobs.add(identity)
        job = read_recovery_job(recovery_db, recovery["job_id"])
        if job.get("registry_id") != recovery["registry_id"]:
            raise ValueError("recovery registry identity mismatch")
        if job.get("kind") not in {"candidate", "heartbeat", "checkpoint", "offset", "resume_rejected"}:
            raise ValueError("unsupported recovery job kind")
        route = recovery["route"]
        requested_start = manifest.get("requested_start_utc", manifest["start_utc"])
        requested_end = manifest.get("requested_end_utc", manifest["end_utc"])
        validate_recovery_job(
            job, wiki=wiki, start=requested_start, end=requested_end, route=route,
            rows=recovery["rows"], missing=recovery["missing"])
        if job["wiki"] != manifest.get("wiki"):
            raise ValueError("recovery source wiki mismatch")
        _validate_recovery_staging(recovery_db, job, recovery, manifest)


def stage_inputs(db, bundles, *, wiki, start, end, corrections=()):
    start, end = _stamp(start), _stamp(end)
    if wiki not in {"viwiki", "enwiki"} or start >= end:
        raise ValueError("invalid wiki or interval")
    corrections = _corrections(corrections, wiki)
    sources = _sources(bundles)
    db.executescript("""
        CREATE TABLE observations (
            source_id TEXT NOT NULL, revision_id INTEGER NOT NULL,
            event_time TEXT NOT NULL, page_id INTEGER, time_basis TEXT NOT NULL
        );
        CREATE TABLE corrections (
            revision_id INTEGER NOT NULL, checked_at TEXT NOT NULL, status TEXT NOT NULL
        );
    """)
    for source in sources:
        with tempfile.TemporaryDirectory(prefix="wp-in-") as temporary:
            frozen = Path(temporary)
            (frozen / "_manifest.json").write_bytes(source["raw"])
            shutil.copyfile(source["path"] / "data.parquet", frozen / "data.parquet")
            verified = verify_bundle(frozen)
            if verified["wiki"] != wiki:
                raise ValueError("source wiki differs from batch wiki")
            manifest = source["manifest"]
            if "source_sha256" in manifest and (not isinstance(manifest["source_sha256"], str)
                    or not re.fullmatch(r"[0-9a-f]{64}", manifest["source_sha256"])):
                raise ValueError("invalid source content checksum")
            for key in ("requested_start_utc", "requested_end_utc"):
                if key in manifest:
                    _stamp(manifest[key])
            if "time_basis" in manifest and manifest["time_basis"] != "source_revision_time_or_meta_dt":
                raise ValueError("invalid source time basis")
            files = manifest.get("source_files_count")
            if files is not None and (type(files) is not int or files < 0):
                raise ValueError("invalid source file count")
            if verified["source_kind"] == "live":
                counts = json.loads(source["manifest"].get("counts", "{}"))
                if type(counts.get("conflicting")) is not int or counts["conflicting"] != 0:
                    raise ValueError("LIVE conflict counter must be present and zero")
            for batch in pq.ParquetFile(frozen / "data.parquet").iter_batches(
                    batch_size=50_000, columns=["revision_id", "event_time", "page_id", "time_basis"]):
                db.executemany("INSERT INTO observations VALUES (?,?,?,?,?)", [
                    (source["source_id"], row["revision_id"], _stamp(row["event_time"]),
                     row["page_id"], row["time_basis"]) for row in batch.to_pylist()])
    db.executemany("INSERT INTO corrections VALUES (?,?,?)", [
        (row["revision_id"], row["checked_at"], row["status"]) for row in corrections])
    db.executescript("""
        CREATE INDEX observation_keys ON observations(revision_id);
        CREATE INDEX correction_keys ON corrections(revision_id,checked_at);
    """)
    db.execute("""
        CREATE TABLE revisions AS
        WITH grouped AS (
            SELECT revision_id, COUNT(*) AS observation_count,
                COUNT(DISTINCT CASE WHEN time_basis != 'meta_dt_fallback' THEN event_time END) AS times,
                MIN(CASE WHEN time_basis != 'meta_dt_fallback' THEN event_time END) AS revision_time,
                COUNT(DISTINCT page_id) AS pages, MIN(page_id) AS known_page
            FROM observations GROUP BY revision_id
        ), resolved AS (
            SELECT *, (SELECT status FROM corrections AS correction
                WHERE correction.revision_id = grouped.revision_id
                ORDER BY checked_at DESC LIMIT 1) AS visibility
            FROM grouped
        )
        SELECT revision_id,
            CASE WHEN visibility IN ('hidden','deleted','inaccessible') THEN visibility
                 WHEN times > 1 THEN 'timestamp_conflict'
                 WHEN pages > 1 THEN 'page_conflict'
                 WHEN times = 0 THEN 'unresolved_time'
                 WHEN revision_time < ? OR revision_time >= ? THEN 'outside_interval'
                 ELSE 'eligible' END AS status,
            CASE WHEN times = 1 THEN revision_time END AS event_time,
            CASE WHEN pages <= 1 THEN known_page END AS page_id,
            observation_count
        FROM resolved
    """, (start, end))
    _check_sources(sources)
    return sources


def _coverage(records, wiki):
    fields = {"wiki", "start_utc", "end_utc", "status", "source", "snapshot", "method",
              "checked_at", "evidence_sha256"}
    normalized = {}
    for record in records:
        if (not isinstance(record, dict) or set(record) != fields or record["wiki"] != wiki
                or record["status"] not in {"gap", "unverified"}
                or record["source"] not in {"registry", "reconciliation", "review"}
                or record["method"] not in {"checkpoint_observation", "source_comparison", "manual_review"}
                or (record["snapshot"] is not None and not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", str(record["snapshot"])))
                or not isinstance(record["evidence_sha256"], str)
                or not re.fullmatch(r"[0-9a-f]{64}", record["evidence_sha256"])):
            raise ValueError("invalid coverage evidence")
        record = {**record, **{key: _stamp(record[key]) for key in ("start_utc", "end_utc", "checked_at")}}
        if record["start_utc"] >= record["end_utc"]:
            raise ValueError("invalid coverage evidence interval")
        normalized[_json(record)] = record
    return [normalized[key] for key in sorted(normalized)]


def _coverage_state(start, end, evidence):
    return "gap" if any(row["status"] == "gap" and row["start_utc"] < end
                        and start < row["end_utc"] for row in evidence) else "unverified"


def _bucket_start(stamp, period):
    stamp = stamp.replace(hour=0, minute=0, second=0, microsecond=0)
    if period == "week":
        return stamp - timedelta(days=stamp.weekday())
    return stamp.replace(day=1) if period == "month" else stamp


def _count_rows(days, request):
    lower, upper = (datetime.fromisoformat(request[key].replace("Z", "+00:00"))
                    for key in ("start_utc", "end_utc"))
    rows = []
    for period in ("day", "week", "month"):
        totals = {}
        for day, count in days.items():
            bucket = _bucket_start(datetime.fromisoformat(day + "T00:00:00+00:00"), period)
            totals[bucket] = totals.get(bucket, 0) + count
        start = _bucket_start(lower, period)
        while start < upper:
            end = (start.replace(year=start.year + start.month // 12, month=start.month % 12 + 1)
                   if period == "month" else start + timedelta(days=7 if period == "week" else 1))
            interval_start, interval_end = max(start, lower), min(end, upper)
            rows.append({"wiki": request["wiki"], "period": period, "bucket_start": start,
                         "bucket_end": end, "interval_start": interval_start, "interval_end": interval_end,
                         "partial": interval_start != start or interval_end != end,
                         "revision_count": totals.get(start, 0),
                         "coverage": _coverage_state(_stamp(interval_start), _stamp(interval_end),
                                                     request["coverage_evidence"])})
            start = end
    return rows


def _write_query(db, path, schema, query, wiki):
    cursor = db.execute(query)
    fields = [column[0] for column in cursor.description]
    with pq.ParquetWriter(path, schema, compression="snappy") as writer:
        while batch := cursor.fetchmany(50_000):
            records = []
            for values in batch:
                row = {"wiki": wiki, **dict(zip(fields, values))}
                if row["event_time"] is not None:
                    row["event_time"] = datetime.fromisoformat(row["event_time"].replace("Z", "+00:00"))
                records.append(row)
            writer.write_table(pa.Table.from_pylist(records, schema=schema))


def _report(manifest):
    return {"version_id": manifest["version_id"], "wiki": manifest["request"]["wiki"],
            **manifest["summary"]}


def verify_publication(publication, *, expected_version=None):
    publication = Path(publication)
    if {path.name for path in publication.iterdir()} != set(SCHEMAS) | {"_manifest.json"}:
        raise ValueError("unexpected publication files")
    manifest = json.loads((publication / "_manifest.json").read_text(encoding="utf-8"))
    if (not isinstance(manifest, dict)
            or set(manifest) != {"version_id", "request", "summary", "files"}
            or set(manifest["files"]) != set(SCHEMAS)):
        raise ValueError("invalid publication manifest")
    request = manifest["request"]
    if (set(request) != {"policy_version", "wiki", "start_utc", "end_utc", "t0_utc", "sources",
                         "corrections", "coverage_evidence"} or request["policy_version"] != 1
            or hashlib.sha256(_json(request).encode()).hexdigest() != manifest["version_id"]
            or (expected_version is not None and manifest["version_id"] != expected_version)):
        raise ValueError("invalid publication identity")
    for name, schema in SCHEMAS.items():
        info = manifest["files"][name]
        if _digest(publication / name) != info["sha256"]:
            raise ValueError("publication checksum mismatch")
        with pq.ParquetFile(publication / name) as parquet:
            if parquet.schema_arrow != schema or parquet.metadata.num_rows != info["rows"]:
                raise ValueError("publication schema or row count mismatch")
    counts, days, observations = {}, {}, 0
    previous_revision = 0
    with pq.ParquetFile(publication / "revisions.parquet", pre_buffer=False) as parquet:
        for batch in parquet.iter_batches(batch_size=8192, use_threads=False):
            for row in batch.to_pylist():
                if type(row["revision_id"]) is not int or row["revision_id"] <= previous_revision:
                    raise ValueError("published revision keys must be positive and strictly increasing")
                previous_revision = row["revision_id"]
                if row["status"] not in STATUSES or row["wiki"] != request["wiki"]:
                    raise ValueError("invalid published revision")
                counts[row["status"]] = counts.get(row["status"], 0) + 1
                observations += row["observation_count"]
                if row["status"] == "eligible":
                    stamp = _stamp(row["event_time"])
                    if not request["start_utc"] <= stamp < request["end_utc"]:
                        raise ValueError("published revision outside batch interval")
                    days[stamp[:10]] = days.get(stamp[:10], 0) + 1
    summary = {"keys": sum(counts.values()), "observations": observations, "status_counts": counts,
               "revision_count": counts.get("eligible", 0), "coverage": _coverage_state(
                   request["start_utc"], request["end_utc"], request["coverage_evidence"])}
    if (manifest["summary"] != summary
            or observations != manifest["files"]["observations.parquet"]["rows"]
            or pq.read_table(publication / "counts.parquet").to_pylist() != _count_rows(days, request)):
        raise ValueError("publication summary or bucket mismatch")
    return _report(manifest)


def merge_bundles(bundles, output_root, *, wiki, start, end, t0, corrections=(), coverage=(),
                  recovery_db=None):
    start, end, t0 = _stamp(start), _stamp(end), _stamp(t0)
    corrections, coverage = _corrections(corrections, wiki), _coverage(coverage, wiki)
    output_root = Path(output_root).resolve()
    output_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".revision-batch-", dir=output_root) as temporary:
        temporary = Path(temporary)
        database = temporary / "merge.sqlite"
        with closing(sqlite3.connect(database)) as db:
            sources = _sources(bundles)
            _validate_recovery_sources(sources, recovery_db=recovery_db, wiki=wiki)
            staged_sources = stage_inputs(db, bundles, wiki=wiki, start=start, end=end,
                                           corrections=corrections)
            if [source["source_id"] for source in sources] != [source["source_id"] for source in staged_sources]:
                raise ValueError("source bundle changed during recovery validation")
            sources = staged_sources
            request = {"policy_version": 1, "wiki": wiki, "start_utc": start, "end_utc": end,
                       "t0_utc": t0, "corrections": corrections, "coverage_evidence": coverage,
                       "sources": [{key: source[key] for key in ("source_id", "manifest")} for source in sources]}
            version = hashlib.sha256(_json(request).encode()).hexdigest()
            output = output_root / version
            if output.exists():
                result = verify_publication(output, expected_version=version)
                _check_sources(sources)
                _validate_recovery_sources(sources, recovery_db=recovery_db, wiki=wiki)
                return result
            queries = {
                "observations.parquet": "SELECT * FROM observations ORDER BY source_id,revision_id,event_time,page_id,time_basis",
                "revisions.parquet": "SELECT * FROM revisions ORDER BY revision_id",
            }
            for name, query in queries.items():
                _write_query(db, temporary / name, SCHEMAS[name], query, wiki)
            days = dict(db.execute("SELECT substr(event_time,1,10),COUNT(*) FROM revisions "
                                   "WHERE status='eligible' GROUP BY substr(event_time,1,10)"))
            pq.write_table(pa.Table.from_pylist(_count_rows(days, request), schema=SCHEMAS["counts.parquet"]),
                           temporary / "counts.parquet", compression="snappy")
            statuses = dict(db.execute("SELECT status,COUNT(*) FROM revisions GROUP BY status"))
            observation_count = db.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
        database.unlink()
        files = {}
        for name in SCHEMAS:
            path = temporary / name
            with path.open("r+b") as stream:
                os.fsync(stream.fileno())
            files[name] = {"sha256": _digest(path), "rows": pq.ParquetFile(path).metadata.num_rows}
        manifest = {"version_id": version, "request": request, "files": files,
                    "summary": {"keys": sum(statuses.values()), "observations": observation_count,
                                "status_counts": statuses, "revision_count": statuses.get("eligible", 0),
                                "coverage": _coverage_state(start, end, coverage)}}
        with (temporary / "_manifest.json").open("x", encoding="utf-8") as stream:
            stream.write(_json(manifest) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        verify_publication(temporary, expected_version=version)
        _check_sources(sources)
        _validate_recovery_sources(sources, recovery_db=recovery_db, wiki=wiki)
        try:
            _publish_directory(temporary, output)
        except FileExistsError:
            result = verify_publication(output, expected_version=version)
            _check_sources(sources)
            _validate_recovery_sources(sources, recovery_db=recovery_db, wiki=wiki)
            return result
        return _report(manifest)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("build")
    build.add_argument("--bundle", type=Path, action="append", required=True)
    build.add_argument("--output-root", type=Path, required=True)
    build.add_argument("--wiki", choices=("viwiki", "enwiki"), required=True)
    for name in ("start", "end", "t0"):
        build.add_argument("--" + name, required=True)
    for name in ("corrections", "coverage"):
        build.add_argument("--" + name, type=Path)
    build.add_argument("--recovery-db", type=Path,
                       help="read-only recovery registry required by recovery-linked sources")
    verify = commands.add_parser("verify")
    verify.add_argument("publication", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command == "verify":
            result = verify_publication(args.publication)
        else:
            records = {name: json.loads(getattr(args, name).read_text(encoding="utf-8"))
                       if getattr(args, name) else [] for name in ("corrections", "coverage")}
            if any(not isinstance(value, list) for value in records.values()):
                raise ValueError("evidence files must contain JSON arrays")
            result = merge_bundles(args.bundle, args.output_root, wiki=args.wiki,
                                   start=args.start, end=args.end, t0=args.t0,
                                   recovery_db=args.recovery_db, **records)
        print(_json(result))
        return 0
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, pa.ArrowException):
        print(_json({"status": "failed", "error": "invalid_input_or_publication"}))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
