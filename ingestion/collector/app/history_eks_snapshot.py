"""Make one read-only continuity snapshot; this is not a cutover proof."""

import argparse
import hashlib
import json
import math
import os
import re
import sqlite3
import tempfile
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from ingestion.collector.app.history_continuity import APPLICATION_ID

_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_RECEIPT_FIELDS = frozenset({"format", "wiki", "scope_start", "tx", "generation", "fence_count",
                             "conflict_count", "capture_lower", "capture_upper", "snapshot_sha256",
                             "snapshot_bytes"})


def capture_receipt_bytes(receipt):
    """Canonical JSON bytes; a separately trusted digest is required for authenticity."""
    return json.dumps(receipt, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def validate_capture_receipt(receipt, *, expected_sha256, expected_wiki, expected_snapshot_sha256):
    """Validate exporter metadata and an independently anchored receipt digest."""
    if (not isinstance(receipt, dict) or set(receipt) != _RECEIPT_FIELDS
            or type(receipt["format"]) is not int or receipt["format"] != 1
            or expected_wiki not in {"enwiki", "viwiki"} or receipt["wiki"] != expected_wiki
            or not isinstance(expected_sha256, str) or not _SHA256.fullmatch(expected_sha256)
            or not isinstance(expected_snapshot_sha256, str) or not _SHA256.fullmatch(expected_snapshot_sha256)
            or receipt["snapshot_sha256"] != expected_snapshot_sha256):
        raise ValueError("invalid capture receipt identity")
    if hashlib.sha256(capture_receipt_bytes(receipt)).hexdigest() != expected_sha256:
        raise ValueError("capture receipt digest mismatch")
    try:
        scope, tx = receipt["scope_start"], receipt["tx"]
        if (type(scope) not in (int, float) or type(tx) not in (int, float)
                or not math.isfinite(scope) or not math.isfinite(tx)):
            raise ValueError("invalid receipt frontier")
        lower, upper = (datetime.fromisoformat(receipt[name]) for name in ("capture_lower", "capture_upper"))
        if (lower.utcoffset() != timezone.utc.utcoffset(lower) or upper.utcoffset() != timezone.utc.utcoffset(upper)
                or not scope < tx <= lower.timestamp() <= upper.timestamp()):
            raise ValueError("invalid capture receipt bounds")
        if (type(receipt["generation"]) is not int or receipt["generation"] < 1
                or any(type(receipt[name]) is not int or receipt[name] < 0
                       for name in ("fence_count", "conflict_count"))
                or type(receipt["snapshot_bytes"]) is not int or receipt["snapshot_bytes"] < 1):
            raise ValueError("invalid capture receipt counts")
    except (TypeError, OverflowError, OSError) as exc:
        raise ValueError("invalid capture receipt") from exc


def _utcnow():
    return datetime.now(timezone.utc)


def _wal_size(source):
    try:
        return Path(str(source) + "-wal").stat().st_size
    except FileNotFoundError:
        return 0


def snapshot_canonical(source, output, *, wiki, timeout_seconds=600, max_wal_growth_bytes=1024**3,
                       require_unfenced=False, wait_unfenced_seconds=0):
    """Create an exclusive online SQLite backup and validate before publishing.

    A single database backup says nothing about simultaneous worker/stage state
    or whether writers and remote requests have stopped. The fence is retained.
    """
    if wiki not in {"enwiki", "viwiki"}:
        raise ValueError("unsupported wiki")
    if (type(timeout_seconds) not in (int, float) or not math.isfinite(timeout_seconds)
            or timeout_seconds <= 0):
        raise ValueError("invalid backup timeout")
    if type(max_wal_growth_bytes) is not int or max_wal_growth_bytes < 1:
        raise ValueError("invalid WAL growth limit")
    if type(require_unfenced) is not bool:
        raise ValueError("invalid fence requirement")
    if (type(wait_unfenced_seconds) not in (int, float) or not math.isfinite(wait_unfenced_seconds)
            or wait_unfenced_seconds < 0 or (wait_unfenced_seconds and not require_unfenced)):
        raise ValueError("invalid unfenced wait")
    source, output = Path(source).absolute(), Path(output).absolute()
    for path in (source, output):
        if any(part.is_symlink() for part in (path, *path.parents)):
            raise ValueError("symlink paths are not allowed")
    if not source.is_file():
        raise ValueError("source database is unavailable")
    if output.exists():
        raise FileExistsError(output)
    if not output.parent.is_dir():
        raise ValueError("snapshot directory is unavailable")
    descriptor, temporary_name = tempfile.mkstemp(prefix=".continuity-snapshot-", suffix=".sqlite",
                                                    dir=output.parent)
    os.close(descriptor)
    temporary = Path(temporary_name)
    try:
        with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True, timeout=1)) as live:
            wait_deadline = time.monotonic() + wait_unfenced_seconds if wait_unfenced_seconds else None
            previous_upper = None
            while True:
                # Each attempt pins a fresh WAL view; rollback before waiting.
                capture_lower = _utcnow()
                if previous_upper is not None and capture_lower < previous_upper:
                    raise ValueError("clock moved backwards between capture attempts")
                live.execute("BEGIN")
                live.execute("SELECT count(*) FROM sqlite_master").fetchone()
                capture_upper = _utcnow()
                if capture_upper < capture_lower:
                    raise ValueError("clock moved backwards during capture")
                previous_upper = capture_upper
                if not require_unfenced:
                    break
                if (live.execute("PRAGMA application_id").fetchone() != (APPLICATION_ID,)
                        or live.execute("PRAGMA user_version").fetchone() != (2,)
                        or live.execute("SELECT wiki FROM state").fetchall() != [(wiki,)]):
                    raise ValueError("snapshot identity mismatch")
                if live.execute("SELECT 1 FROM conflicts WHERE wiki=? LIMIT 1", (wiki,)).fetchone():
                    raise ValueError("snapshot has fence or conflict")
                if not live.execute("SELECT 1 FROM reconciliation_fences WHERE wiki=? LIMIT 1", (wiki,)).fetchone():
                    if wait_deadline is not None and time.monotonic() >= wait_deadline:
                        live.rollback()
                        raise TimeoutError("unfenced snapshot wait deadline exceeded")
                    break
                live.rollback()
                if wait_deadline is None:
                    raise ValueError("snapshot has fence or conflict")
                remaining = wait_deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("unfenced snapshot wait deadline exceeded")
                time.sleep(min(0.05, remaining))
                if time.monotonic() >= wait_deadline:
                    raise TimeoutError("unfenced snapshot wait deadline exceeded")
            started_at = _utcnow()
            if started_at < capture_upper:
                raise ValueError("clock moved backwards after capture")
            deadline = time.monotonic() + timeout_seconds
            initial_wal = _wal_size(source)

            def progress(_status, _remaining, _total):
                if time.monotonic() >= deadline:
                    raise TimeoutError("online backup deadline exceeded")
                if _wal_size(source) > initial_wal + max_wal_growth_bytes:
                    raise ValueError("WAL growth limit exceeded")

            with closing(sqlite3.connect(temporary)) as backup:
                live.backup(backup, pages=512, progress=progress, sleep=0.05)
                if backup.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
                    raise ValueError("snapshot is not self-contained")
        completed_at = _utcnow()
        if completed_at < started_at:
            raise ValueError("clock moved backwards during backup")
        with closing(sqlite3.connect(temporary.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            if (db.execute("PRAGMA application_id").fetchone() != (APPLICATION_ID,)
                    or db.execute("PRAGMA user_version").fetchone() != (2,)
                    or db.execute("PRAGMA quick_check").fetchone() != ("ok",)):
                raise ValueError("invalid continuity snapshot")
            rows = db.execute("SELECT wiki,scope_start,tx,generation FROM state").fetchall()
            if (len(rows) != 1 or rows[0][0] != wiki
                    or not all(math.isfinite(v) for v in rows[0][1:3])
                    or rows[0][1] >= rows[0][2]):
                raise ValueError("snapshot wiki or frontier mismatch")
            if rows[0][2] > capture_lower.timestamp():
                raise ValueError("frontier exceeds capture lower bound")
            fences = db.execute("SELECT count(*) FROM reconciliation_fences WHERE wiki=?", (wiki,)).fetchone()[0]
            conflicts = db.execute("SELECT count(*) FROM conflicts WHERE wiki=?", (wiki,)).fetchone()[0]
            if require_unfenced and (fences or conflicts):
                raise ValueError("snapshot has fence or conflict")
            report = {"wiki": wiki, "scope_start": rows[0][1], "tx": rows[0][2],
                      "generation": rows[0][3], "fence_count": fences, "conflict_count": conflicts,
                      "capture_lower": capture_lower.isoformat(), "capture_upper": capture_upper.isoformat(),
                      "backup_started_at": started_at.isoformat(), "backup_completed_at": completed_at.isoformat(),
                      "cutover_proven": False}
        with temporary.open("rb") as stream:
            report["sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
        report["bytes"] = temporary.stat().st_size
        receipt = {"format": 1, "wiki": wiki, "scope_start": report["scope_start"], "tx": report["tx"],
                   "generation": report["generation"], "fence_count": fences, "conflict_count": conflicts,
                   "capture_lower": report["capture_lower"], "capture_upper": report["capture_upper"],
                   "snapshot_sha256": report["sha256"], "snapshot_bytes": report["bytes"]}
        receipt_sha = hashlib.sha256(capture_receipt_bytes(receipt)).hexdigest()
        validate_capture_receipt(receipt, expected_sha256=receipt_sha, expected_wiki=wiki,
                                 expected_snapshot_sha256=report["sha256"])
        report["capture_receipt"] = receipt
        report["capture_receipt_sha256"] = receipt_sha
        # The link is atomic and fails rather than overwriting an existing snapshot.
        os.link(temporary, output)
        return report
    finally:
        temporary.unlink(missing_ok=True)
        for suffix in ("-wal", "-shm", "-journal"):
            Path(str(temporary) + suffix).unlink(missing_ok=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--wiki", required=True, choices=("enwiki", "viwiki"))
    parser.add_argument("--timeout-seconds", type=float, default=600)
    parser.add_argument("--max-wal-growth-bytes", type=int, default=1024**3)
    parser.add_argument("--require-unfenced", action="store_true")
    parser.add_argument("--wait-unfenced-seconds", type=float, default=0)
    args = parser.parse_args(argv)
    print(json.dumps(snapshot_canonical(args.source, args.output, wiki=args.wiki,
                                        timeout_seconds=args.timeout_seconds,
                                        max_wal_growth_bytes=args.max_wal_growth_bytes,
                                        require_unfenced=args.require_unfenced,
                                        wait_unfenced_seconds=args.wait_unfenced_seconds), sort_keys=True))


if __name__ == "__main__":
    main()
