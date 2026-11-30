"""Durable, private revision-recovery queue; execution never proves coverage."""

import argparse
import hashlib
import json
import re
import sqlite3
import tempfile
import time
import uuid
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

from ingestion.collector.app.history_bridge import (
    Bridge,
    BridgeError,
    _lock_writer,
    _publish_database,
    _utc,
    acquire_api_lock,
    defer_api,
    retry_delay,
)
from ingestion.collector.app.history_inventory import partition_bounds
from ingestion.collector.app.history_snapshot import SnapshotError, ingest_snapshot


class RecoveryError(Exception):
    """Recovery state cannot safely be used."""


REGISTRY_APPLICATION_ID = 1464881746
REGISTRY_SCHEMA_VERSION = 2
JOB_COLUMNS = {
    "id", "wiki", "start", "end", "kind", "coverage", "route", "status", "failures",
    "next_attempt", "checked_at", "error_code", "rows", "missing", "snapshot_file", "snapshot_id",
}
JOB_LAYOUT = (
    ("id", "INTEGER", 0, None, 1),
    ("wiki", "TEXT", 1, None, 0),
    ("start", "TEXT", 1, None, 0),
    ("end", "TEXT", 1, None, 0),
    ("kind", "TEXT", 1, None, 0),
    ("coverage", "TEXT", 1, None, 0),
    ("route", "TEXT", 1, None, 0),
    ("status", "TEXT", 1, None, 0),
    ("failures", "INTEGER", 1, "0", 0),
    ("next_attempt", "TEXT", 1, None, 0),
    ("checked_at", "TEXT", 1, None, 0),
    ("error_code", "TEXT", 0, None, 0),
    ("rows", "INTEGER", 0, None, 0),
    ("missing", "INTEGER", 0, None, 0),
    ("snapshot_file", "TEXT", 0, None, 0),
    ("snapshot_id", "TEXT", 0, None, 0),
)
JOBS_DDL = """CREATE TABLE jobs (
    id INTEGER PRIMARY KEY, wiki TEXT NOT NULL,
    start TEXT NOT NULL, end TEXT NOT NULL, kind TEXT NOT NULL,
    coverage TEXT NOT NULL CHECK(coverage IN ('unverified','gap')),
    route TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN
        ('queued','running','retry','waiting','completed','failed')),
    failures INTEGER NOT NULL DEFAULT 0,
    next_attempt TEXT NOT NULL, checked_at TEXT NOT NULL,
    error_code TEXT, rows INTEGER, missing INTEGER,
    snapshot_file TEXT, snapshot_id TEXT,
    UNIQUE(wiki,start,end,kind)
)"""


def _tables(db):
    return {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def _columns(db, table):
    return {row[1] for row in db.execute(f"PRAGMA table_info({table})")}


def _validate_jobs_schema(db, version):
    columns = tuple((row[1], row[2].upper(), row[3], row[4], row[5])
                    for row in db.execute("PRAGMA table_info(jobs)"))
    if columns != JOB_LAYOUT:
        raise ValueError("unsupported recovery registry")
    indexes = db.execute("PRAGMA index_list(jobs)").fetchall()
    unique_indexes = [row for row in indexes if row[2]]
    if len(unique_indexes) != 1 or unique_indexes[0][3] != "u" or unique_indexes[0][4]:
        raise ValueError("invalid recovery registry indexes")
    index_columns = tuple(row[2] for row in db.execute(
        f"PRAGMA index_info('{unique_indexes[0][1]}')"))
    if index_columns != ("wiki", "start", "end", "kind"):
        raise ValueError("invalid recovery registry indexes")
    if version == REGISTRY_SCHEMA_VERSION:
        sql = db.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='jobs'").fetchone()[0]
        compact = "".join(sql.lower().split())
        if ("check(coveragein('unverified','gap'))" not in compact
                or "check(statusin('queued','running','retry','waiting','completed','failed'))" not in compact):
            raise ValueError("invalid recovery registry constraints")


def _validate_registry_schema(db, version):
    expected_tables = {"jobs"} if version == 1 else {"jobs", "registry_meta"}
    if (db.execute("PRAGMA application_id").fetchone()[0] != REGISTRY_APPLICATION_ID
            or db.execute("PRAGMA user_version").fetchone()[0] != version
            or _tables(db) != expected_tables):
        raise ValueError("unsupported recovery registry")
    _validate_jobs_schema(db, version)
    if version == 1:
        return None
    metadata = tuple((row[1], row[2].upper(), row[3], row[4], row[5])
                     for row in db.execute("PRAGMA table_info(registry_meta)"))
    if metadata != (("key", "TEXT", 0, None, 1), ("value", "TEXT", 1, None, 0)):
        raise ValueError("unsupported recovery registry metadata")
    rows = db.execute("SELECT key,value FROM registry_meta").fetchall()
    if len(rows) != 1 or rows[0][0] != "registry_id" or not isinstance(rows[0][1], str):
        raise ValueError("invalid recovery registry identity")
    try:
        if str(uuid.UUID(rows[0][1])) != rows[0][1]:
            raise ValueError("invalid recovery registry identity")
    except (ValueError, AttributeError) as exc:
        raise ValueError("invalid recovery registry identity") from exc
    return rows[0][1]


def _registry_identity(db):
    return _validate_registry_schema(db, REGISTRY_SCHEMA_VERSION)


def recovery_staging_path(path, job_id, route):
    if (isinstance(job_id, bool) or not isinstance(job_id, int) or job_id <= 0
            or route not in {"recentchanges", "snapshot"}):
        raise ValueError("invalid recovery staging reference")
    path = Path(path).resolve()
    return path.parent / f"{path.stem}-staging" / f"job-{job_id}-{route}.sqlite"


def read_recovery_job(path, job_id):
    path = Path(path).resolve()
    if isinstance(job_id, bool) or not isinstance(job_id, int) or job_id <= 0 or not path.is_file():
        raise ValueError("invalid recovery job reference")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version not in {1, REGISTRY_SCHEMA_VERSION}:
                raise ValueError("unsupported recovery registry")
            registry_id = _validate_registry_schema(db, version)
            row = db.execute("SELECT id,wiki,start,end,kind,route,status,rows,missing,snapshot_file,snapshot_id,error_code "
                             "FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                raise ValueError("unknown recovery job")
            return {**dict(row), "registry_id": registry_id}
    except sqlite3.Error as exc:
        raise ValueError("recovery registry unavailable or invalid") from exc


def validate_recovery_job(job, *, wiki, start, end, route, rows, missing):
    try:
        same_scope = (job["wiki"] == wiki and stamp(job["start"]) == stamp(start)
                      and stamp(job["end"]) == stamp(end) and job["route"] == route)
    except (KeyError, TypeError, ValueError):
        same_scope = False
    if job.get("status") != "completed" or job.get("error_code") is not None:
        raise ValueError("recovery job is not completed")
    if not same_scope:
        raise ValueError("recovery job identity or scope mismatch")
    if (type(rows) is not int or rows < 0 or type(job.get("rows")) is not int
            or job["rows"] != rows):
        raise ValueError("recovery job row count mismatch")
    if route == "recentchanges" and (type(missing) is not int or missing < 0):
        raise ValueError("invalid recovery missing count")
    if route == "snapshot" and missing is not None:
        raise ValueError("snapshot recovery missing count must be null")
    if job.get("missing") != missing:
        raise ValueError("recovery job missing count mismatch")
    if route == "snapshot":
        snapshot_id = job.get("snapshot_id")
        if not isinstance(snapshot_id, str) or not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", snapshot_id):
            raise ValueError("invalid recovery snapshot identity")


def iso(value):
    return _utc(value).isoformat(timespec="microseconds").replace("+00:00", "Z")


def stamp(value):
    return _utc(datetime.fromisoformat(value.replace("Z", "+00:00")))


def recovery_route(start, now):
    return "recentchanges" if start > now - timedelta(days=29) else "snapshot"


class Registry:
    def __init__(self, path):
        self.path = Path(path).resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.db = None
        self.writer_lock = None
        try:
            self.writer_lock = _lock_writer(self.path)
            created = not self.path.exists()
            self.db = sqlite3.connect(self.path, timeout=0)
            self.db.row_factory = sqlite3.Row
            if created:
                self.db.execute("BEGIN IMMEDIATE")
                try:
                    self.db.execute(f"PRAGMA application_id={REGISTRY_APPLICATION_ID}")
                    self.db.execute(f"PRAGMA user_version={REGISTRY_SCHEMA_VERSION}")
                    self.db.execute("CREATE TABLE registry_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
                    self.db.execute(JOBS_DDL)
                    self.db.execute("INSERT INTO registry_meta(key,value) VALUES('registry_id',?)",
                                    (str(uuid.uuid4()),))
                    self.db.commit()
                except sqlite3.Error:
                    self.db.rollback()
                    raise
            application_id = self.db.execute("PRAGMA application_id").fetchone()[0]
            user_version = self.db.execute("PRAGMA user_version").fetchone()[0]
            if application_id != REGISTRY_APPLICATION_ID:
                raise RecoveryError("unsupported recovery database")
            if user_version == 1:
                try:
                    _validate_registry_schema(self.db, 1)
                except ValueError as exc:
                    raise RecoveryError("unsupported recovery database") from exc
                if _tables(self.db) != {"jobs"}:
                    raise RecoveryError("unsupported recovery database")
                self.db.execute("BEGIN IMMEDIATE")
                try:
                    self.db.execute("CREATE TABLE registry_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
                    self.db.execute("INSERT INTO registry_meta(key,value) VALUES('registry_id',?)",
                                    (str(uuid.uuid4()),))
                    self.db.execute(JOBS_DDL.replace("CREATE TABLE jobs (", "CREATE TABLE jobs_v2 (", 1))
                    self.db.execute("INSERT INTO jobs_v2 SELECT " + ",".join(JOB_LAYOUT[i][0] for i in range(len(JOB_LAYOUT))) + " FROM jobs")
                    self.db.execute("DROP TABLE jobs")
                    self.db.execute("ALTER TABLE jobs_v2 RENAME TO jobs")
                    self.db.execute("PRAGMA user_version=2")
                    self.db.commit()
                except sqlite3.Error:
                    self.db.rollback()
                    raise
            try:
                self.registry_id = _registry_identity(self.db)
            except ValueError as exc:
                raise RecoveryError("unsupported recovery database") from exc
            if self.db.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() != "wal":
                raise RecoveryError("WAL is required")
            self.db.execute("PRAGMA synchronous=FULL")
            with self.db:
                self.db.execute("UPDATE jobs SET status='queued',error_code='interrupted' "
                                "WHERE status='running'")
        except (OSError, sqlite3.Error, BridgeError, RecoveryError):
            self.close()
            raise RecoveryError("recovery registry unavailable or invalid") from None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        try:
            if self.db is not None:
                self.db.close()
        finally:
            if self.writer_lock is not None:
                self.writer_lock.close()

    def job(self, job_id):
        row = self.db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise ValueError("unknown job")
        return dict(row)

    def jobs(self):
        return [dict(row) for row in self.db.execute("SELECT * FROM jobs ORDER BY id")]

    def add(self, wiki, start, end, kind, now, known_gap=False):
        start, end, now = _utc(start), _utc(end), _utc(now)
        if (wiki not in {"enwiki", "viwiki"} or not start < end <= now
                or kind not in {"candidate", "heartbeat", "checkpoint", "offset", "resume_rejected"}
                or not isinstance(known_gap, bool)):
            raise ValueError("invalid recovery scope")
        route = {"checkpoint": "sse", "offset": "kafka"}.get(kind, recovery_route(start, now))
        status = "queued" if route == "recentchanges" else "waiting"
        reason = {"sse": "collector_resume_required", "kafka": "downstream_resume_required",
                  "snapshot": "snapshot_required"}.get(route)
        identity = (wiki, iso(start), iso(end), kind)
        with self.db:
            self.db.execute("INSERT INTO jobs(wiki,start,end,kind,coverage,route,status,"
                            "next_attempt,checked_at,error_code) VALUES(?,?,?,?,?,?,?,?,?,?) "
                            "ON CONFLICT(wiki,start,end,kind) DO UPDATE SET "
                            "coverage=CASE WHEN excluded.coverage='gap' THEN 'gap' ELSE coverage END",
                            (*identity, "gap" if known_gap else "unverified", route, status,
                             iso(now), iso(now), reason))
        return self.db.execute("SELECT id FROM jobs WHERE wiki=? AND start=? AND end=? AND kind=?",
                               identity).fetchone()[0]

    def fallback(self, job_id, now):
        job = self.job(job_id)
        if job["status"] != "waiting" or job["route"] not in {"kafka", "sse"}:
            raise ValueError("job is not waiting for runtime resume")
        route = recovery_route(stamp(job["start"]), _utc(now))
        with self.db:
            self.db.execute("UPDATE jobs SET route=?,status=?,next_attempt=?,checked_at=?,"
                            "error_code=? WHERE id=?",
                            (route, "queued" if route == "recentchanges" else "waiting",
                             iso(now), iso(now), "snapshot_required" if route == "snapshot" else None,
                             job_id))

    def import_checkpoint(self, path, wiki, now):
        now = _utc(now)
        try:
            with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro",
                                         uri=True, timeout=0)) as source:
                source.execute("BEGIN")
                if source.execute("PRAGMA user_version").fetchone()[0] != 1:
                    raise ValueError("unsupported checkpoint")
                heartbeat = stamp(source.execute(
                    "SELECT heartbeat_at FROM state WHERE id=1").fetchone()[0])
                observations = source.execute("SELECT kind,observed_at,previous_heartbeat_at "
                                              "FROM observations ORDER BY id").fetchall()
            windows, disconnected, previous = [], None, None
            for kind, observed, previous_heartbeat in observations:
                observed, previous_heartbeat = stamp(observed), stamp(previous_heartbeat)
                if (not previous_heartbeat <= observed <= heartbeat <= now
                        or (previous is not None and observed < previous)):
                    raise ValueError("inconsistent observations")
                previous = observed
                if kind in {"restart", "source_rejected"} and previous_heartbeat < observed:
                    windows.append((previous_heartbeat, observed,
                                    "resume_rejected" if kind == "source_rejected" else "checkpoint"))
                if kind == "disconnected" and disconnected is None:
                    disconnected = observed
                if kind == "connected" and disconnected is not None:
                    if disconnected < observed:
                        windows.append((disconnected, observed, "checkpoint"))
                    disconnected = None
            if disconnected is not None and disconnected < now:
                windows.append((disconnected, now, "checkpoint"))
            if now - heartbeat > timedelta(seconds=60):
                windows.append((heartbeat, now, "heartbeat"))
        except (OSError, sqlite3.Error, ValueError, TypeError, IndexError, AttributeError):
            raise RecoveryError("checkpoint observations unavailable or invalid") from None
        if wiki not in {"viwiki", "enwiki"}:
            raise ValueError("unsupported wiki")
        return [self.add(wiki, start, end, kind, now) for start, end, kind in windows]

    def attach_snapshot(self, job_id, path, snapshot, now):
        job = self.job(job_id)
        path = Path(path).resolve()
        lower, upper = partition_bounds(path.name, job["wiki"], snapshot)
        if (job["route"] != "snapshot" or job["status"] != "waiting" or not path.is_file()
                or not lower <= stamp(job["start"]) < stamp(job["end"]) <= upper):
            raise ValueError("snapshot must contain the whole job interval")
        with self.db:
            self.db.execute("UPDATE jobs SET snapshot_file=?,snapshot_id=?,status='queued',"
                            "error_code=NULL,next_attempt=?,checked_at=? WHERE id=?",
                            (str(path), snapshot, iso(now), iso(now), job_id))

    def retry(self, job_id, now):
        if self.job(job_id)["status"] != "failed":
            raise ValueError("only failed jobs can be retried")
        with self.db:
            self.db.execute("UPDATE jobs SET status='queued',failures=0,error_code=NULL,"
                            "next_attempt=?,checked_at=? WHERE id=?",
                            (iso(now), iso(now), job_id))

    def claim(self, now):
        with self.db:
            row = self.db.execute("SELECT id FROM jobs WHERE status IN ('queued','retry') "
                                  "AND next_attempt<=? ORDER BY id LIMIT 1", (iso(now),)).fetchone()
            if row is None:
                return None
            self.db.execute("UPDATE jobs SET status='running' WHERE id=?", (row[0],))
        return self.job(row[0])

    def finish(self, job_id, *, status, now, rows=None, missing=None, error_code=None,
               failures=0, next_attempt=None, route=None):
        with self.db:
            changed = self.db.execute("UPDATE jobs SET status=?,rows=?,missing=?,error_code=?,"
                                      "failures=?,next_attempt=?,checked_at=?,route=COALESCE(?,route) "
                                      "WHERE id=? AND status='running'",
                                      (status, rows, missing, error_code, failures,
                                       iso(next_attempt or now), iso(now), route, job_id))
            if changed.rowcount != 1:
                raise RecoveryError("job is not running")


def utc_now():
    return datetime.now(timezone.utc)


def snapshot_step(job, output):
    if not output.exists():
        with tempfile.TemporaryDirectory(prefix=".snapshot-", dir=output.parent) as temporary:
            pending = Path(temporary) / "snapshot.sqlite"
            ingest_snapshot(job["snapshot_file"], pending, job["wiki"], job["snapshot_id"],
                            stamp(job["start"]), stamp(job["end"]))
            _publish_database(pending, output)
    with closing(sqlite3.connect(output.as_uri() + "?mode=ro", uri=True)) as source:
        metadata = dict(source.execute("SELECT key,value FROM metadata"))
        count = source.execute("SELECT COUNT(*) FROM revisions").fetchone()[0]
    with open(job["snapshot_file"], "rb") as source:
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    if (metadata["wiki"] != job["wiki"] or metadata["snapshot"] != job["snapshot_id"]
            or iso(stamp(metadata["start_utc"])) != job["start"]
            or iso(stamp(metadata["end_utc"])) != job["end"]
            or metadata["source_sha256"] != digest
            or json.loads(metadata["counts"])["inserted"] != count):
        raise RecoveryError("snapshot result identity mismatch")
    return count


def work_step(registry, session, api_lock_dir, *, clock=utc_now, sleep=time.sleep):
    now = clock()
    job = registry.claim(now)
    if job is None:
        return None
    job_id = job["id"]
    output_dir = registry.path.parent / (registry.path.stem + "-staging")
    output_dir.mkdir(exist_ok=True)
    output = output_dir / f"job-{job_id}-{job['route']}.sqlite"
    if job["route"] == "recentchanges" and output.exists():
        with Bridge(output, job["wiki"], stamp(job["start"]), stamp(job["end"]), session) as bridge:
            if bridge.complete:
                rows, missing = bridge.counts()
                registry.finish(job_id, status="completed", now=clock(), rows=rows, missing=missing)
                return registry.job(job_id)
    if job["route"] == "recentchanges" and recovery_route(stamp(job["start"]), now) == "snapshot":
        registry.finish(job_id, status="waiting", now=now, route="snapshot",
                        error_code="snapshot_required")
        return registry.job(job_id)
    try:
        if job["route"] == "snapshot":
            rows = snapshot_step(job, output)
            complete, missing = True, None
        else:
            try:
                api_lock = acquire_api_lock(Path(api_lock_dir) / ".wikipulse-wikimedia-api", now=now)
            except BridgeError as exc:
                registry.finish(job_id, status="retry", now=now, error_code="api_busy",
                                failures=job["failures"],
                                next_attempt=now + timedelta(seconds=retry_delay(exc)))
                return registry.job(job_id)
            with api_lock:
                try:
                    with Bridge(output, job["wiki"], stamp(job["start"]),
                                stamp(job["end"]), session) as bridge:
                        if not bridge.complete:
                            bridge.step()
                            sleep(6)
                        complete, (rows, missing) = bridge.complete, bridge.counts()
                except (BridgeError, requests.RequestException, ValueError, OSError) as exc:
                    try:
                        until = clock() + timedelta(seconds=retry_delay(exc))
                    except OverflowError:
                        until = datetime.max.replace(tzinfo=timezone.utc)
                    defer_api(api_lock, until)
                    raise
        registry.finish(job_id, status="completed" if complete else "queued", now=clock(),
                        rows=rows, missing=missing)
    except (BridgeError, SnapshotError, requests.RequestException, ValueError, OSError, EOFError) as exc:
        now = clock()
        failures = job["failures"] + 1
        delay = max(retry_delay(exc), min(300, 30 * 2 ** min(failures - 1, 4)))
        try:
            due = now + timedelta(seconds=delay)
        except OverflowError:
            failures, due = 5, now
        registry.finish(job_id, status="failed" if failures >= 5 else "retry", now=now,
                        failures=failures, next_attempt=due, error_code="source_error")
    return registry.job(job_id)


def public_job(job):
    return {key: job[key] for key in ("id", "wiki", "start", "end", "kind", "coverage", "route",
                                    "status", "failures", "next_attempt", "checked_at",
                                    "error_code", "rows", "missing", "snapshot_id")}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("add")
    add.add_argument("--wiki", required=True, choices=("viwiki", "enwiki"))
    add.add_argument("--start", required=True)
    add.add_argument("--end", required=True)
    add.add_argument("--kind", default="candidate", choices=(
        "candidate", "heartbeat", "checkpoint", "offset", "resume_rejected"))
    add.add_argument("--known-gap", action="store_true")
    checkpoint = commands.add_parser("checkpoint")
    checkpoint.add_argument("--file", type=Path, required=True)
    checkpoint.add_argument("--wiki", required=True, choices=("viwiki", "enwiki"))
    fallback = commands.add_parser("fallback")
    fallback.add_argument("job", type=int)
    retry = commands.add_parser("retry")
    retry.add_argument("job", type=int)
    snapshot = commands.add_parser("snapshot")
    snapshot.add_argument("job", type=int)
    snapshot.add_argument("--file", type=Path, required=True)
    snapshot.add_argument("--snapshot", required=True)
    worker = commands.add_parser("run")
    worker.add_argument("--steps", type=int, default=1)
    worker.add_argument("--api-lock-dir", type=Path, required=True)
    commands.add_parser("status")
    args = parser.parse_args(argv)
    if args.command == "run" and not 1 <= args.steps <= 1000:
        parser.error("steps must be between 1 and 1000")
    try:
        with Registry(args.db) as registry:
            now = utc_now()
            if args.command == "add":
                registry.add(args.wiki, stamp(args.start), stamp(args.end), args.kind, now,
                             args.known_gap)
            elif args.command == "checkpoint":
                registry.import_checkpoint(args.file, args.wiki, now)
            elif args.command == "fallback":
                registry.fallback(args.job, now)
            elif args.command == "retry":
                registry.retry(args.job, now)
            elif args.command == "snapshot":
                registry.attach_snapshot(args.job, args.file, args.snapshot, now)
            elif args.command == "run":
                with requests.Session() as session:
                    for _ in range(args.steps):
                        if work_step(registry, session, args.api_lock_dir) is None:
                            break
            print(json.dumps([public_job(job) for job in registry.jobs()], sort_keys=True))
    except (RecoveryError, sqlite3.Error, OSError, ValueError):
        parser.exit(1, "recovery command failed; state preserved\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
