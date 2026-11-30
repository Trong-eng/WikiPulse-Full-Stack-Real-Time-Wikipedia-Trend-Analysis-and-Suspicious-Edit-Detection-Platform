"""Extract revision keys from a specific MediaWiki History snapshot file."""

import argparse
import bz2
import hashlib
import json
import os
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from ingestion.collector.app.history_inventory import (
    _utc,
    configured_months,
    lookback_start,
    partition_bounds,
)


class SnapshotError(Exception):
    """Input cannot safely be parsed as the expected snapshot schema."""


def ingest_snapshot(source, output, wiki, snapshot, start, end):
    start, end = _utc(start), _utc(end)
    if start >= end or wiki not in {"viwiki", "enwiki"}:
        raise ValueError("invalid interval or wiki")
    if not re.fullmatch(r"\d{4}-(?:0[1-9]|1[0-2])", snapshot):
        raise ValueError("invalid snapshot")
    source, output = Path(source), Path(output)
    source_stat = source.stat()
    with source.open("rb") as saved:
        source_hash = hashlib.file_digest(saved, "sha256").hexdigest()
    requested_start, requested_end = start, end
    try:
        partition_start, partition_end = partition_bounds(source.name, wiki, snapshot)
    except ValueError:
        partition_status = "unknown"
    else:
        start, end = max(start, partition_start), min(end, partition_end)
        if start >= end:
            raise ValueError("requested interval does not intersect source partition")
        partition_status = "nominal"
    descriptor = os.open(output, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(descriptor)
    result = {"inserted": 0, "duplicates": 0, "excluded_hidden": 0, "scanned": 0}
    connection = sqlite3.connect(output)
    try:
        connection.executescript("""
            CREATE TABLE revisions (
                wiki TEXT NOT NULL, revision_id INTEGER NOT NULL, event_time TEXT NOT NULL,
                page_id INTEGER, PRIMARY KEY(wiki, revision_id)
            );
            CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        """)
        with connection, bz2.open(source, "rt", encoding="utf-8", newline="") as stream:
            for line_number, line in enumerate(stream, 1):
                parts = line.rstrip("\r\n").split("\t")
                result["scanned"] += 1
                if len(parts) != 78 or parts[0] != wiki:
                    raise SnapshotError(f"unexpected schema or wiki at line {line_number}")
                if parts[2:4] != ["revision", "create"]:
                    continue
                try:
                    stamp = datetime.fromisoformat(parts[4])
                    stamp = (stamp.replace(tzinfo=timezone.utc) if stamp.tzinfo is None
                             else stamp.astimezone(timezone.utc))
                    if not start <= stamp < end:
                        continue
                    if parts[63] or parts[70] == "true":
                        result["excluded_hidden"] += 1
                        continue
                    if parts[70] != "false":
                        raise ValueError("unknown deletion status")
                    rid = int(parts[60])
                    page_id = int(parts[28]) if parts[28] else None
                    if rid <= 0 or (page_id is not None and page_id <= 0):
                        raise ValueError("invalid identifier")
                except (ValueError, OverflowError) as exc:
                    raise SnapshotError(f"invalid revision at line {line_number}") from exc
                before = connection.total_changes
                connection.execute("INSERT OR IGNORE INTO revisions VALUES(?,?,?,?)", (
                    wiki, rid, stamp.isoformat().replace("+00:00", "Z"), page_id,
                ))
                if connection.total_changes == before:
                    existing = connection.execute(
                        "SELECT event_time,page_id FROM revisions WHERE wiki=? AND revision_id=?",
                        (wiki, rid),
                    ).fetchone()
                    if existing != (stamp.isoformat().replace("+00:00", "Z"), page_id):
                        raise SnapshotError(f"conflicting duplicate at line {line_number}")
                    result["duplicates"] += 1
                else:
                    result["inserted"] += 1
            final_stat = source.stat()
            if (source_stat.st_size, source_stat.st_mtime_ns) != (
                final_stat.st_size, final_stat.st_mtime_ns
            ):
                raise SnapshotError("source changed during processing")
            meta = {"wiki": wiki, "snapshot": snapshot, "source_file": source.name,
                    "source_sha256": source_hash, "source_bytes": str(source_stat.st_size),
                    "start_utc": start.isoformat(), "end_utc": end.isoformat(),
                    "requested_start_utc": requested_start.isoformat(),
                    "requested_end_utc": requested_end.isoformat(),
                    "partition_bounds": partition_status,
                    "counts": json.dumps(result, sort_keys=True), "coverage": "unverified"}
            connection.executemany("INSERT INTO metadata VALUES(?,?)", meta.items())
    finally:
        connection.close()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--wiki", choices=("viwiki", "enwiki"), required=True)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--start", help="inclusive ISO timestamp; defaults to configured lookback")
    parser.add_argument("--end", required=True)
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    args = parser.parse_args()
    end = datetime.fromisoformat(args.end.replace("Z", "+00:00"))
    start = (datetime.fromisoformat(args.start.replace("Z", "+00:00")) if args.start else
             lookback_start(end, configured_months(os.environ, args.env_file)))
    result = ingest_snapshot(args.source, args.output, args.wiki, args.snapshot,
                             start, end)
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
