"""Build a privacy-minimized index from a bounded sample of LIVE Bronze Parquet."""

import argparse
import hashlib
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from ingestion.collector.app.history_inventory import _utc


def index_live(source, output, wiki, start, end):
    start, end = _utc(start), _utc(end)
    if wiki not in {"enwiki", "viwiki"} or start >= end:
        raise ValueError("invalid interval or wiki")
    source, output = Path(source), Path(output)
    files = sorted(p for p in source.rglob("*.parquet") if not any(
        part.startswith(("_", ".")) for part in p.relative_to(source).parts
    ))
    if not files:
        raise ValueError("no Bronze Parquet files")
    descriptor = os.open(output, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(descriptor)
    result = {"files": len(files), "inserted": 0, "duplicates": 0,
              "conflicting": 0, "invalid_json": 0, "missing_key_or_time": 0,
              "invalid_meta_time": 0, "invalid_source_revision_time": 0}
    connection = sqlite3.connect(output)
    try:
        connection.executescript("""
            CREATE TABLE revisions (
                wiki TEXT NOT NULL, revision_id INTEGER NOT NULL, event_time TEXT NOT NULL,
                page_id INTEGER, source_revision_time TEXT, PRIMARY KEY(wiki, revision_id)
            );
            CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE source_files (
                relative_path TEXT PRIMARY KEY, size_bytes INTEGER NOT NULL, mtime_ns INTEGER NOT NULL,
                sha256 TEXT NOT NULL
            );
        """)
        with connection:
            for path in files:
                before_stat = path.stat()
                for batch in pq.ParquetFile(path).iter_batches(columns=["raw_payload"]):
                    for raw in batch.column(0).to_pylist():
                        try:
                            event = json.loads(raw)
                        except (TypeError, ValueError):
                            result["invalid_json"] += 1
                            continue
                        if (not isinstance(event, dict) or event.get("wiki") != wiki
                                or event.get("type") not in {"edit", "new"}):
                            continue
                        try:
                            revision = event.get("revision")
                            rid = revision.get("new") if isinstance(revision, dict) else None
                            meta = event.get("meta")
                            raw_time = meta.get("dt") if isinstance(meta, dict) else None
                            source_seconds = event.get("timestamp")
                            source_time = None
                            if source_seconds is not None:
                                try:
                                    if (isinstance(source_seconds, bool) or not isinstance(source_seconds, int)
                                            or source_seconds <= 0):
                                        raise ValueError("invalid source timestamp")
                                    source_time = datetime.fromtimestamp(source_seconds, tz=timezone.utc)
                                except (ValueError, OverflowError, OSError):
                                    result["invalid_source_revision_time"] += 1
                            stamp = None
                            if raw_time is not None:
                                try:
                                    stamp = _utc(datetime.fromisoformat(raw_time.replace("Z", "+00:00")))
                                except (ValueError, TypeError, AttributeError, OverflowError):
                                    result["invalid_meta_time"] += 1
                            stamp = stamp or source_time
                            if stamp is None:
                                raise ValueError("missing event time")
                            if isinstance(rid, bool) or not isinstance(rid, int) or rid <= 0:
                                raise ValueError("missing revision")
                            page_id = event.get("page_id")
                            if isinstance(page_id, bool) or not isinstance(page_id, int) or page_id <= 0:
                                page_id = None
                        except (KeyError, TypeError, ValueError, OverflowError, OSError, AttributeError):
                            result["missing_key_or_time"] += 1
                            continue
                        if not start <= (source_time or stamp) < end:
                            continue
                        timestamp = stamp.isoformat().replace("+00:00", "Z")
                        source_timestamp = (source_time.isoformat().replace("+00:00", "Z")
                                            if source_time is not None else None)
                        before = connection.total_changes
                        connection.execute("INSERT OR IGNORE INTO revisions VALUES(?,?,?,?,?)", (
                            wiki, rid, timestamp, page_id, source_timestamp,
                        ))
                        if connection.total_changes == before:
                            old = connection.execute(
                                "SELECT event_time,page_id,source_revision_time FROM revisions "
                                "WHERE wiki=? AND revision_id=?",
                                (wiki, rid),
                            ).fetchone()
                            result["duplicates" if old == (timestamp, page_id, source_timestamp)
                                   else "conflicting"] += 1
                        else:
                            result["inserted"] += 1
                with path.open("rb") as source_file:
                    digest = hashlib.file_digest(source_file, "sha256").hexdigest()
                after_stat = path.stat()
                if (before_stat.st_size, before_stat.st_mtime_ns) != (
                    after_stat.st_size, after_stat.st_mtime_ns
                ):
                    raise ValueError("source Parquet changed during indexing")
                connection.execute("INSERT INTO source_files VALUES(?,?,?,?)", (
                    path.relative_to(source).as_posix(), before_stat.st_size, before_stat.st_mtime_ns, digest,
                ))
            metadata = {"wiki": wiki, "start_utc": start.isoformat(), "end_utc": end.isoformat(),
                        "source": "live_bronze_file_sample", "counts": json.dumps(result, sort_keys=True),
                        "time_basis": "source_revision_time_or_meta_dt",
                        "coverage": "unverified"}
            connection.executemany("INSERT INTO metadata VALUES(?,?)", metadata.items())
    finally:
        connection.close()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--wiki", choices=("viwiki", "enwiki"), required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args()
    print(json.dumps(index_live(args.source, args.output, args.wiki,
                               datetime.fromisoformat(args.start.replace("Z", "+00:00")),
                               datetime.fromisoformat(args.end.replace("Z", "+00:00"))), sort_keys=True))


if __name__ == "__main__":
    main()
