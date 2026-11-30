"""Durable revision identity, source observations and continuity frontiers."""

import calendar
import hashlib
import json
import math
import os
import re
import sqlite3
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ingestion.collector.app.history_bridge import BridgeError, _lock_writer

APPLICATION_ID = 1464875860
SOURCES = {"snapshot": 1, "rc": 2, "bridge": 2, "sse": 4}


class ContinuityConflict(ValueError):
    """A persisted correction or conflict prevents advancing the frontier."""


def _seconds(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp requires an explicit timezone")
    return value.timestamp()


def _iso(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat().replace("+00:00", "Z")


def _wiki(value):
    if value not in {"enwiki", "viwiki"}:
        raise ValueError("unsupported wiki")
    return value


def _lock_shared_policy2(path):
    """Share the canonical lock only with other policy-2 writers."""
    handle = open(str(path) + '.lock', 'a+b')
    try:
        if os.name == 'nt':
            import ctypes
            import msvcrt
            from ctypes import wintypes

            class Overlapped(ctypes.Structure):
                _fields_ = [('Internal', ctypes.c_size_t), ('InternalHigh', ctypes.c_size_t),
                            ('Offset', wintypes.DWORD), ('OffsetHigh', wintypes.DWORD),
                            ('hEvent', wintypes.HANDLE)]

            kernel = ctypes.WinDLL('kernel32', use_last_error=True)
            lock = kernel.LockFileEx
            lock.argtypes = [wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD,
                             wintypes.DWORD, wintypes.DWORD, ctypes.POINTER(Overlapped)]
            lock.restype = wintypes.BOOL
            overlapped = Overlapped()
            if not lock(msvcrt.get_osfhandle(handle.fileno()), 1, 0, 1, 0, ctypes.byref(overlapped)):
                raise OSError(ctypes.get_last_error(), 'shared policy-2 lock unavailable')
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
        return handle
    except BaseException:
        handle.close()
        raise


class ContinuityStore:
    def __init__(self, path, readonly=False, *, experimental_metadata_only_page_id=False, shared_policy2=False):
        if type(experimental_metadata_only_page_id) is not bool:
            raise ValueError("experimental metadata policy must be boolean")
        if type(shared_policy2) is not bool or (shared_policy2 and readonly):
            raise ValueError("invalid shared policy-2 mode")
        self.path = Path(path).resolve()
        self.readonly = readonly
        self.experimental_metadata_only_page_id = experimental_metadata_only_page_id
        self.lock = None
        self.db = None
        try:
            if readonly:
                if not self.path.is_file():
                    raise ValueError("continuity database is unavailable")
                self.db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=10)
            else:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                try:
                    if shared_policy2 and not self.path.is_file():
                        raise ValueError('shared policy-2 canonical must already exist')
                    self.lock = _lock_shared_policy2(self.path) if shared_policy2 else _lock_writer(self.path)
                except (BridgeError, OSError) as exc:
                    raise ValueError("continuity writer already active") from exc
                exists = self.path.exists()
                self.db = sqlite3.connect(self.path, timeout=10)
                if not exists:
                    self.db.executescript(f"""
                        PRAGMA application_id={APPLICATION_ID};
                        PRAGMA user_version=2;
                        CREATE TABLE state (wiki TEXT PRIMARY KEY, scope_start REAL NOT NULL,
                            tx REAL NOT NULL, generation INTEGER NOT NULL DEFAULT 1);
                        CREATE TABLE revisions (wiki TEXT NOT NULL, revision_id INTEGER NOT NULL,
                            event_time REAL NOT NULL, page_id INTEGER, sources INTEGER NOT NULL,
                            PRIMARY KEY(wiki,revision_id)) WITHOUT ROWID;
                        CREATE INDEX revision_time ON revisions(wiki,event_time);
                        CREATE TABLE minutes (wiki TEXT NOT NULL, minute INTEGER NOT NULL,
                            count INTEGER NOT NULL, PRIMARY KEY(wiki,minute)) WITHOUT ROWID;
                        CREATE TABLE conflicts (wiki TEXT NOT NULL, revision_id INTEGER NOT NULL,
                            event_time REAL NOT NULL, incoming_time REAL NOT NULL,
                            PRIMARY KEY(wiki,revision_id));
                        CREATE TABLE corrections (wiki TEXT NOT NULL, revision_id INTEGER NOT NULL,
                            event_time REAL NOT NULL, PRIMARY KEY(wiki,revision_id));
                        CREATE TABLE offsets (topic TEXT NOT NULL, partition INTEGER NOT NULL,
                            next_offset INTEGER NOT NULL, PRIMARY KEY(topic,partition));
                        CREATE TABLE snapshots (wiki TEXT NOT NULL, path TEXT NOT NULL,
                            metadata TEXT NOT NULL, PRIMARY KEY(wiki,path));
                        CREATE TABLE reconciliation_fences (
                            wiki TEXT PRIMARY KEY, frontier REAL NOT NULL,
                            query_start REAL NOT NULL, query_end REAL NOT NULL
                        );
                    """)
                    self.db.commit()
            if self.db.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID:
                raise ValueError("unsupported continuity database")
            version = self.db.execute("PRAGMA user_version").fetchone()[0]
            if version == 1 and not readonly:
                # A legacy pending overlap may have discovered a conflict without
                # persisting it. Fence every existing wiki until the upgraded
                # worker successfully rechecks the interval.
                self.db.execute("BEGIN IMMEDIATE")
                self.db.execute("CREATE TABLE reconciliation_fences (wiki TEXT PRIMARY KEY, "
                                "frontier REAL NOT NULL, query_start REAL NOT NULL, query_end REAL NOT NULL)")
                self.db.execute("INSERT INTO reconciliation_fences "
                                "SELECT wiki,tx,max(scope_start,tx-300),tx FROM state")
                self.db.execute("PRAGMA user_version=2")
                self.db.commit()
                version = 2
            if version != 2 or not self.db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='reconciliation_fences'").fetchone():
                raise ValueError("unsupported continuity database")
            if not readonly:
                if shared_policy2 and not self.db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='trigger' AND name='policy2_tx_monotonic'").fetchone():
                    raise ValueError('shared policy-2 guard is missing')
                if self.db.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() != "wal":
                    raise ValueError("continuity requires WAL")
                self.db.execute("PRAGMA synchronous=FULL")
        except BaseException:
            self.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db = None
        if self.lock is not None:
            self.lock.close()
            self.lock = None

    @contextmanager
    def _transaction(self):
        if self.readonly:
            raise ValueError("continuity reader cannot write")
        self.db.execute("BEGIN IMMEDIATE")
        self._pending_corrections = []
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def _state(self, wiki):
        row = self.db.execute("SELECT scope_start,tx,generation FROM state WHERE wiki=?",
                              (_wiki(wiki),)).fetchone()
        if row is None:
            raise KeyError("wiki is not bootstrapped")
        return row

    def frontier(self, wiki):
        scope, tx, _ = self._state(wiki)
        return datetime.fromtimestamp(scope, timezone.utc), datetime.fromtimestamp(tx, timezone.utc)

    def begin_reconciliation(self, wiki, *, frontier, query_start, query_end):
        """Fence reads before observing an RC overlap; retry and crash keep it closed."""
        wiki = _wiki(wiki)
        frontier, query_start, query_end = map(_seconds, (frontier, query_start, query_end))
        with self._transaction():
            scope, tx, _ = self._state(wiki)
            if frontier != tx or not scope <= query_start <= frontier < query_end:
                raise ValueError("invalid reconciliation interval")
            old = self.db.execute(
                "SELECT frontier,query_start,query_end FROM reconciliation_fences WHERE wiki=?", (wiki,)
            ).fetchone()
            if old == (frontier, query_start, query_end):
                return
            if old and query_start > old[1]:
                raise ValueError("cannot narrow a protected reconciliation overlap")
            if old and old[0] == frontier and old[2] != old[0]:
                raise ValueError("a different reconciliation is already active")
            if old and old[0] != frontier and frontier > old[0]:
                raise ValueError("frontier advanced past active reconciliation")
            self.db.execute("INSERT INTO reconciliation_fences VALUES(?,?,?,?) "
                            "ON CONFLICT(wiki) DO UPDATE SET frontier=excluded.frontier, "
                            "query_start=excluded.query_start,query_end=excluded.query_end",
                            (wiki, frontier, query_start, query_end))
            self.db.execute("UPDATE state SET generation=generation+1 WHERE wiki=?", (wiki,))

    def _check_fence(self, wiki):
        if self.db.execute("SELECT 1 FROM reconciliation_fences WHERE wiki=?", (wiki,)).fetchone():
            raise ContinuityConflict("reconciliation in progress")

    def hold_reconciliation(self, wiki):
        """Persist an indefinite fence when no safe pending interval is known."""
        wiki = _wiki(wiki)
        with self._transaction():
            scope, tx, _ = self._state(wiki)
            inserted = self.db.execute("INSERT OR IGNORE INTO reconciliation_fences VALUES(?,?,?,?)",
                                       (wiki, tx, scope, tx)).rowcount
            if inserted:
                self.db.execute("UPDATE state SET generation=generation+1 WHERE wiki=?", (wiki,))

    def _row(self, wiki, record):
        revision = record["revision_id"]
        page = record.get("page_id")
        if (record.get("wiki", wiki) != wiki or type(revision) is not int
                or not 0 < revision < 2**63 or (page is not None and
                (type(page) is not int or not 0 < page < 2**63))):
            raise ValueError("invalid revision identity")
        return revision, _seconds(record["event_time"]), page

    def bootstrap(self, wiki, scope_start, tx, rows):
        wiki, scope, frontier = _wiki(wiki), _seconds(scope_start), _seconds(tx)
        if scope >= frontier:
            raise ValueError("invalid snapshot bounds")
        with self._transaction():
            if self.db.execute("SELECT 1 FROM state WHERE wiki=?", (wiki,)).fetchone():
                raise ValueError("wiki already bootstrapped")
            self.db.execute("INSERT INTO state VALUES(?,?,?,1)", (wiki, scope, frontier))
            for record in rows:
                revision, stamp, page = self._row(wiki, record)
                if not scope <= stamp < frontier:
                    raise ValueError("snapshot revision outside bootstrap bounds")
                self.db.execute("INSERT INTO revisions VALUES(?,?,?,?,1)",
                                (wiki, revision, stamp, page))
            self._build_minutes(wiki)

    def _build_minutes(self, wiki):
        self.db.execute("DELETE FROM minutes WHERE wiki=?", (wiki,))
        self.db.execute("INSERT INTO minutes SELECT wiki,CAST(event_time/60 AS INTEGER)*60,"
                        "count(*) FROM revisions WHERE wiki=? GROUP BY wiki,"
                        "CAST(event_time/60 AS INTEGER)", (wiki,))

    def bootstrap_sources(self, wiki, scope_start, tx, paths, *, receipts=None):
        wiki, scope, frontier = _wiki(wiki), _seconds(scope_start), _seconds(tx)
        if scope >= frontier or not isinstance(receipts, dict):
            raise ValueError("invalid snapshot bounds")
        sources = []
        for source in paths:
            path = Path(source).resolve()
            if not path.is_file() or path == self.path:
                raise ValueError("snapshot database missing or is destination")
            audit = receipts.get(path.stem)
            if not isinstance(audit, dict) or audit.get("result") != "PASS":
                raise ValueError("snapshot has no passing audit receipt")
            manifest = audit.get("manifest")
            if not isinstance(manifest, dict):
                raise ValueError("snapshot audit manifest missing")
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as source_db:
                metadata = dict(source_db.execute("SELECT key,value FROM metadata"))
                if (metadata.get("wiki") != wiki or metadata.get("partition_bounds") != "nominal"
                        or not metadata.get("source_sha256") or not metadata.get("snapshot")):
                    raise ValueError("snapshot provenance is unavailable")
                start, end = _seconds(metadata["start_utc"]), _seconds(metadata["end_utc"])
                expected_sha = manifest.get("source_index_sha256")
                expected_rows = manifest.get("rows")
                if (manifest.get("source_kind") != "snapshot" or manifest.get("wiki") != wiki
                        or manifest.get("snapshot") != metadata["snapshot"]
                        or manifest.get("source_sha256") != metadata["source_sha256"]
                        or not isinstance(expected_sha, str) or not re.fullmatch(r"[0-9a-f]{64}", expected_sha)
                        or type(expected_rows) is not int or expected_rows < 0
                        or _seconds(manifest["start_utc"]) != start or _seconds(manifest["end_utc"]) != end
                        or json.loads(metadata["counts"])["inserted"] != expected_rows):
                    raise ValueError("snapshot audit does not match provenance")
                year, month = map(int, metadata["snapshot"].split("-"))
                cutoff = datetime(year + (month == 12), month % 12 + 1, 1,
                                  tzinfo=timezone.utc).timestamp()
                sources.append((path, metadata, start, min(end, cutoff), expected_sha, expected_rows))
        if len({metadata["snapshot"] for _, metadata, _, _, _, _ in sources}) != 1:
            raise ValueError("snapshot versions must match within one bootstrap")
        covered = scope
        for _, _, start, end, _, _ in sorted(sources, key=lambda entry: entry[2]):
            if end <= covered:
                continue
            if start > covered:
                raise ValueError("snapshot sources have a gap")
            covered = end
        if covered < frontier:
            raise ValueError("snapshot sources do not cover bootstrap interval")
        with self._transaction():
            if self.db.execute("SELECT 1 FROM state WHERE wiki=?", (wiki,)).fetchone():
                raise ValueError("wiki already bootstrapped")
            self.db.execute("INSERT INTO state VALUES(?,?,?,1)", (wiki, scope, frontier))
            for path, metadata, _, _, expected_sha, expected_rows in sources:
                with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as source_db:
                    source_db.execute("PRAGMA query_only=ON")
                    source_db.execute("BEGIN")
                    before = path.stat()
                    wal = Path(str(path) + "-wal")
                    if wal.exists() and wal.stat().st_size:
                        raise ValueError("snapshot staging has an active WAL")
                    if dict(source_db.execute("SELECT key,value FROM metadata")) != metadata:
                        raise ValueError("snapshot metadata changed")
                    with path.open("rb") as stream:
                        if hashlib.file_digest(stream, "sha256").hexdigest() != expected_sha:
                            raise ValueError("snapshot staging checksum mismatch")
                    count = 0
                    def records():
                        nonlocal count
                        for source_wiki, revision_id, event_time, page_id in source_db.execute(
                                "SELECT wiki,revision_id,event_time,page_id FROM revisions"):
                            count += 1
                            revision, stamp, page = self._row(wiki, {
                                "wiki": source_wiki, "revision_id": revision_id,
                                "event_time": event_time, "page_id": page_id,
                            })
                            if scope <= stamp < frontier:
                                yield wiki, revision, stamp, page, SOURCES["snapshot"]
                    self.db.executemany("INSERT INTO revisions VALUES(?,?,?,?,?)", records())
                    after = path.stat()
                    if (count != expected_rows or (wal.exists() and wal.stat().st_size)
                            or (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns,
                                before.st_ctime_ns) != (after.st_dev, after.st_ino, after.st_size,
                                                       after.st_mtime_ns, after.st_ctime_ns)):
                        raise ValueError("snapshot staging changed or row count mismatched")
                self.db.execute("INSERT INTO snapshots VALUES(?,?,?)",
                                (wiki, str(path), json.dumps(metadata, sort_keys=True)))
            self._build_minutes(wiki)

    def _merge(self, wiki, rows, source, *, metadata_only_page_id=False):
        mask = SOURCES.get(source)
        if mask is None:
            raise ValueError("unsupported observation source")
        scope, tx, _ = self._state(wiki)
        result, rewind = {"inserted": 0, "duplicates": 0}, None
        for record in rows:
            revision, stamp, page = self._row(wiki, record)
            if stamp < scope:
                raise ValueError("revision precedes managed scope")
            existing = self.db.execute("SELECT event_time,page_id FROM revisions "
                                       "WHERE wiki=? AND revision_id=?", (wiki, revision)).fetchone()
            if existing is not None:
                if existing[0] != stamp or (existing[1] is not None and page is not None
                                           and existing[1] != page):
                    error = ContinuityConflict("revision sources conflict")
                    error.record = wiki, revision, min(existing[0], stamp), stamp
                    error.corrections = list(self._pending_corrections)
                    raise error
                self.db.execute("UPDATE revisions SET sources=sources|?,page_id=coalesce(page_id,?) "
                                "WHERE wiki=? AND revision_id=?", (mask, page, wiki, revision))
                result["duplicates"] += 1
                changed = existing[1] is None and page is not None and not metadata_only_page_id
            else:
                self.db.execute("INSERT INTO revisions VALUES(?,?,?,?,?)",
                                (wiki, revision, stamp, page, mask))
                minute = math.floor(stamp / 60) * 60
                self.db.execute("INSERT INTO minutes VALUES(?,?,1) ON CONFLICT(wiki,minute) "
                                "DO UPDATE SET count=count+1", (wiki, minute))
                result["inserted"] += 1
                changed = True
            if changed and stamp < tx:
                boundary = max(scope, math.floor(stamp / 60) * 60)
                rewind = boundary if rewind is None else min(rewind, boundary)
                self.db.execute("INSERT OR REPLACE INTO corrections VALUES(?,?,?)",
                                (wiki, revision, stamp))
                self._pending_corrections.append((wiki, dict(record), source))
        if rewind is not None:
            self.db.execute("UPDATE state SET tx=? WHERE wiki=?", (rewind, wiki))
        return result, rewind

    def _persist_conflict(self, error):
        if not hasattr(error, "record"):
            return
        wiki, revision, stamp, incoming = error.record
        with self._transaction():
            for correction_wiki, record, source in error.corrections:
                self._merge(correction_wiki, [record], source)
            scope, tx, _ = self._state(wiki)
            self.db.execute("INSERT OR REPLACE INTO conflicts VALUES(?,?,?,?)",
                            (wiki, revision, stamp, incoming))
            self.db.execute("UPDATE state SET tx=?,generation=generation+1 WHERE wiki=?",
                            (max(scope, min(tx, math.floor(stamp / 60) * 60)), wiki))

    def observe(self, wiki, rows, source):
        try:
            with self._transaction():
                result, _ = self._merge(wiki, rows, source)
                self.db.execute("UPDATE state SET generation=generation+1 WHERE wiki=?", (wiki,))
            return result
        except ContinuityConflict as exc:
            self._persist_conflict(exc)
            raise

    def commit_interval(self, wiki, start, end, rows, *, missing=0, complete=True):
        start, end = _seconds(start), _seconds(end)
        if complete is not True or type(missing) is not int or missing != 0 or start >= end:
            raise ValueError("interval is incomplete")
        def checked_rows():
            for record in rows:
                if self._row(wiki, record)[1] >= end:
                    raise ValueError("revision outside reconciled interval")
                yield record
        try:
            with self._transaction():
                _, tx, _ = self._state(wiki)
                if tx != start:
                    raise ValueError("stale continuity frontier")
                fence = self.db.execute("SELECT frontier,query_end FROM reconciliation_fences WHERE wiki=?",
                                        (wiki,)).fetchone()
                if fence is None or fence != (start, end):
                    raise ValueError("reconciliation fence does not match interval")
                if self.db.execute("SELECT 1 FROM conflicts WHERE wiki=?", (wiki,)).fetchone():
                    raise ContinuityConflict("unresolved revision conflict")
                result, rewind = self._merge(wiki, checked_rows(), "rc",
                                             metadata_only_page_id=self.experimental_metadata_only_page_id)
                self.db.execute("UPDATE state SET tx=?,generation=generation+1 WHERE wiki=?",
                                (end if rewind is None else rewind, wiki))
                if rewind is None:
                    self.db.execute("DELETE FROM reconciliation_fences WHERE wiki=?", (wiki,))
            if rewind is not None:
                raise ContinuityConflict("late observation persisted; interval requires reconciliation")
            return result
        except ContinuityConflict as exc:
            self._persist_conflict(exc)
            raise

    def kafka_offset(self, topic, partition):
        row = self.db.execute("SELECT next_offset FROM offsets WHERE topic=? AND partition=?",
                              (topic, partition)).fetchone()
        return row[0] if row else None

    def kafka_offsets(self, topic):
        return dict(self.db.execute("SELECT partition,next_offset FROM offsets WHERE topic=?", (topic,)))

    def initialize_kafka_offsets(self, topic, checkpoints):
        """Verify observed checkpoints and insert all missing ones atomically."""
        if not isinstance(topic, str) or not topic or not isinstance(checkpoints, dict) or not checkpoints:
            raise ValueError("invalid Kafka checkpoints")
        for partition, pair in checkpoints.items():
            if (type(partition) is not int or partition < 0 or not isinstance(pair, tuple) or len(pair) != 2
                    or (pair[0] is not None and (type(pair[0]) is not int or pair[0] < 0))
                    or type(pair[1]) is not int or pair[1] < 0
                    or (pair[0] is not None and pair[0] != pair[1])):
                raise ValueError("invalid Kafka checkpoints")
        with self._transaction():
            expected = {partition: old for partition, (old, _) in checkpoints.items() if old is not None}
            if self.kafka_offsets(topic) != expected:
                raise ValueError("Kafka checkpoint mismatch")
            for partition, (expected, offset) in checkpoints.items():
                if expected is None:
                    self.db.execute("INSERT INTO offsets VALUES(?,?,?)", (topic, partition, offset))

    def apply_kafka(self, rows, *, topic, partition, start_offset, end_offset):
        if (not topic or type(partition) is not int or partition < 0
                or type(start_offset) is not int or type(end_offset) is not int
                or not 0 <= start_offset <= end_offset):
            raise ValueError("invalid Kafka checkpoint")
        try:
            with self._transaction():
                saved = self.kafka_offset(topic, partition)
                if saved is not None and saved != start_offset:
                    raise ValueError("Kafka checkpoint mismatch")
                for record in rows:
                    wiki = _wiki(record["wiki"])
                    self._merge(wiki, [record], "sse")
                    self.db.execute("UPDATE state SET generation=generation+1 WHERE wiki=?", (wiki,))
                self.db.execute("INSERT INTO offsets VALUES(?,?,?) ON CONFLICT(topic,partition) "
                                "DO UPDATE SET next_offset=excluded.next_offset",
                                (topic, partition, end_offset))
        except ContinuityConflict as exc:
            self._persist_conflict(exc)
            raise

    def revisions(self, wiki, start, end):
        if self.db.in_transaction:
            return self._revisions(wiki, start, end)
        with self.db:
            self.db.execute("BEGIN")
            return self._revisions(wiki, start, end)

    def _revisions(self, wiki, start, end):
        start, end = _seconds(start), _seconds(end)
        self._check_fence(wiki)
        if self.db.execute("SELECT 1 FROM conflicts WHERE wiki=? LIMIT 1", (wiki,)).fetchone():
            raise ContinuityConflict("revision counts unavailable while sources conflict")
        wiki = _wiki(wiki)
        whole_start = math.ceil(start / 60) * 60
        whole_end = math.floor(end / 60) * 60
        if whole_start >= whole_end:
            return self.db.execute("SELECT count(*) FROM revisions WHERE wiki=? AND event_time>=? "
                                   "AND event_time<?", (wiki, start, end)).fetchone()[0]
        count = self.db.execute("SELECT coalesce(sum(count),0) FROM minutes WHERE wiki=? "
                                "AND minute>=? AND minute<?",
                                (wiki, whole_start, whole_end)).fetchone()[0]
        for left, right in ((start, whole_start), (whole_end, end)):
            if left < right:
                count += self.db.execute("SELECT count(*) FROM revisions WHERE wiki=? "
                                         "AND event_time>=? AND event_time<?",
                                         (wiki, left, right)).fetchone()[0]
        return count

    def _read(self, wiki, start, end, as_of):
        self._check_fence(wiki)
        scope, tx, generation = self._state(wiki)
        if not scope <= start < end <= as_of or as_of < tx:
            raise ValueError("range or clock is outside managed continuity")
        beginning = datetime.fromtimestamp(start, timezone.utc)
        last_year = beginning.year + 2
        maximum = beginning.replace(year=last_year, day=min(
            beginning.day, calendar.monthrange(last_year, beginning.month)[1]))
        if end > maximum.timestamp():
            raise ValueError("continuity query exceeds 24 months")
        segments = []

        def append(left, right, status):
            if left >= right:
                return
            if segments and segments[-1]["status"] == status and segments[-1]["end"] == _iso(left):
                segments[-1]["end"] = _iso(right)
            else:
                segments.append({"start": _iso(left), "end": _iso(right), "status": status})
            if len(segments) > 100000:
                raise ValueError("too many continuity segments")

        append(start, min(end, tx), "full")
        cursor = max(start, tx)
        if cursor < end:
            for minute, in self.db.execute("SELECT minute FROM minutes WHERE wiki=? AND minute>=? "
                                           "AND minute<? ORDER BY minute",
                                           (wiki, math.floor(cursor / 60) * 60, end)):
                append(cursor, min(end, minute), "gap")
                left, right = max(cursor, minute), min(end, minute + 60)
                if left < right:
                    # A clipped minute may contain revisions only outside this interval.
                    has_data = left == minute and right == minute + 60
                    if not has_data:
                        has_data = self.db.execute(
                            "SELECT 1 FROM revisions WHERE wiki=? AND event_time>=? "
                            "AND event_time<? LIMIT 1", (wiki, left, right)).fetchone() is not None
                    append(left, right, "data" if has_data else "gap")
                    cursor = right
            append(cursor, end, "gap")
        return {"wiki": wiki, "scope_start": _iso(scope), "tx": _iso(tx), "as_of": _iso(as_of),
                "lag_seconds": as_of - tx, "policy_version": 1, "generation": generation,
                "segments": segments, "revision_count": self.revisions(wiki, _iso(start), _iso(end)),
                "conflict_count": self.db.execute("SELECT count(*) FROM conflicts WHERE wiki=?",
                                                 (wiki,)).fetchone()[0]}

    def read(self, wiki, start, end, as_of):
        with self.db:
            self.db.execute("BEGIN")
            return self._read(wiki, _seconds(start), _seconds(end), _seconds(as_of))

    def series(self, wiki, start, end, as_of, period="day"):
        if period not in {"day", "week", "month"}:
            raise ValueError("unsupported period")
        start, end, as_of = _seconds(start), _seconds(end), _seconds(as_of)
        with self.db:
            self.db.execute("BEGIN")
            result = self._read(wiki, start, end, as_of)
            stamp = datetime.fromtimestamp(start, timezone.utc).replace(hour=0, minute=0,
                                                                        second=0, microsecond=0)
            if period == "month":
                stamp = stamp.replace(day=1)
            elif period == "week":
                stamp -= timedelta(days=stamp.weekday())
            buckets = []
            segment_ranges = [(_seconds(segment["start"]), _seconds(segment["end"]), segment["status"])
                              for segment in result["segments"]]
            segment_index = 0
            while stamp.timestamp() < end:
                if period == "month":
                    next_stamp = stamp + timedelta(days=calendar.monthrange(stamp.year, stamp.month)[1])
                else:
                    next_stamp = stamp + timedelta(days=7 if period == "week" else 1)
                left, right = max(start, stamp.timestamp()), min(end, next_stamp.timestamp())
                count = self.revisions(wiki, _iso(left), _iso(right))
                while segment_index < len(segment_ranges) and segment_ranges[segment_index][1] <= left:
                    segment_index += 1
                statuses, index = set(), segment_index
                while index < len(segment_ranges) and segment_ranges[index][0] < right:
                    statuses.add(segment_ranges[index][2])
                    index += 1
                status = "gap" if "gap" in statuses else ("data" if "data" in statuses else "full")
                buckets.append({"bucket_start": _iso(stamp.timestamp()),
                                "bucket_end": _iso(next_stamp.timestamp()), "interval_start": _iso(left),
                                "interval_end": _iso(right), "revision_count": count if status != "gap" else None,
                                "observed_revision_count": count,
                                "coverage": status})
                stamp = next_stamp
            return {**result, "period": period, "data": buckets}
