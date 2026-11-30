"""Collect revision keys from RecentChanges into an isolated, resumable SQLite file."""

import argparse
import json
import math
import os
import sqlite3
import tempfile
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import requests


class BridgeError(Exception):
    """The source response cannot be safely checkpointed."""

    def __init__(self, message, retry_after=None):
        super().__init__(message)
        self.retry_after = retry_after


class BridgeConflict(BridgeError):
    """A durable source inconsistency requires reconciliation, not retry."""


def utc_now():
    return datetime.now(timezone.utc)


def retry_delay(exc):
    """Honor source Retry-After seconds or HTTP date, with a 30-second minimum."""
    value = getattr(exc, "retry_after", None)
    response = getattr(exc, "response", None)
    if value is None and response is not None:
        value = response.headers.get("Retry-After")
    try:
        delay = float(value)
    except (TypeError, ValueError):
        try:
            delay = (parsedate_to_datetime(value) - utc_now()).total_seconds()
        except (TypeError, ValueError, OverflowError):
            delay = 0
    return max(30, delay) if math.isfinite(delay) else 30


def retryable_lock(exc):
    return isinstance(exc, sqlite3.OperationalError) and (
        "locked" in str(exc).lower() or "busy" in str(exc).lower()
    )


def _lock_writer(path):
    """Use an OS-released advisory lock to prevent duplicate bridge writers."""
    handle = open(str(path) + ".lock", "a+b")
    try:
        if os.name == "nt":
            import msvcrt

            if handle.seek(0, os.SEEK_END) == 0:
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        handle.close()
        raise BridgeError("bridge database is in use by another writer") from exc
    return handle


def acquire_api_lock(path, *, now=None):
    """Prevent concurrent API collectors using the same shared bridge directory."""
    handle = _lock_writer(Path(path).resolve())
    try:
        handle.seek(1)
        saved = handle.read().decode("ascii")
        if saved:
            until = _utc(datetime.fromisoformat(saved))
            remaining = (until - _utc(now or utc_now())).total_seconds()
            if remaining > 0:
                raise BridgeError("shared API cooldown active", retry_after=remaining)
        return handle
    except (UnicodeError, ValueError):
        handle.close()
        raise BridgeError("invalid shared API cooldown") from None
    except BaseException:
        handle.close()
        raise


def defer_api(handle, until):
    """Persist a shared cooldown while holding its API lock."""
    handle.truncate(1)
    handle.write(_iso(until).encode("ascii"))
    handle.flush()
    os.fsync(handle.fileno())


def _utc(value):
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp requires timezone")
    return value.astimezone(timezone.utc)


def _iso(value):
    return _utc(value).isoformat().replace("+00:00", "Z")


def _publish_database(temporary, path):
    if os.name == "nt":
        os.rename(temporary, path)  # Windows rename refuses an existing destination.
    else:
        os.link(temporary, path)  # Atomic create without replacing an existing destination.


def _create_database(path, identity, *, page_ids=False):
    """Create a fully initialized database before publishing its final name."""
    fd, temporary = tempfile.mkstemp(prefix=".history-bridge-init-", suffix=".sqlite", dir=path.parent)
    os.close(fd)
    temporary = Path(temporary)
    try:
        with closing(sqlite3.connect(temporary)) as db:
            db.executescript("""
                CREATE TABLE run (
                    id INTEGER PRIMARY KEY CHECK(id=1), wiki TEXT NOT NULL,
                    start TEXT NOT NULL, end TEXT NOT NULL, cursor TEXT,
                    complete INTEGER NOT NULL DEFAULT 0, missing INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE revisions (
                    wiki TEXT NOT NULL, revision_id INTEGER NOT NULL,
                    event_time TEXT NOT NULL, event_type TEXT NOT NULL,
                    PRIMARY KEY(wiki, revision_id)
                );
            """)
            if page_ids:
                db.execute("ALTER TABLE revisions ADD COLUMN page_id INTEGER")
                db.execute("PRAGMA user_version=2")
            db.execute("INSERT INTO run(id,wiki,start,end) VALUES(1,?,?,?)", identity)
            db.commit()
        _publish_database(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


class Bridge:
    def __init__(self, path, wiki, start, end, session, *, track_conflicts=False, page_ids=False):
        if type(page_ids) is not bool:
            raise ValueError("page_ids must be boolean")
        if wiki not in {"enwiki", "viwiki"}:
            raise ValueError("unsupported wiki")
        self.start, self.end = _utc(start), _utc(end)
        if self.start >= self.end:
            raise ValueError("start must precede end")
        self.wiki, self.session, self.track_conflicts = wiki, session, track_conflicts or page_ids
        self.page_ids = page_ids
        path = Path(path).resolve()
        identity = (wiki, _iso(self.start), _iso(self.end))
        self.writer_lock = _lock_writer(path)
        self.db = None
        try:
            if not path.exists():
                _create_database(path, identity, page_ids=page_ids)
            self.db = sqlite3.connect(path.resolve().as_uri() + "?mode=rw", uri=True)
            try:
                tables = {row[0] for row in self.db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )}
                if not {"run", "revisions"}.issubset(tables):
                    raise BridgeError("existing database is not a history bridge")
                version = self.db.execute("PRAGMA user_version").fetchone()[0]
                columns = [row[1] for row in self.db.execute("PRAGMA table_info(revisions)")]
                expected = ["wiki", "revision_id", "event_time", "event_type"]
                if page_ids:
                    expected.append("page_id")
                if version != (2 if page_ids else 0) or columns != expected:
                    raise BridgeError("incompatible history bridge schema")
                record = self.db.execute("SELECT wiki,start,end FROM run WHERE id=1").fetchone()
            except (sqlite3.Error, BridgeError) as exc:
                raise BridgeError("existing database is not a valid history bridge") from exc
            if record is None:
                raise BridgeError("existing database has no bridge run")
            if record != identity:
                raise BridgeError("database belongs to a different interval")
            if self.db.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() != "wal":
                raise BridgeError("database does not support WAL")
            self.db.execute("PRAGMA synchronous=FULL")
            if self.track_conflicts:
                self.db.execute("CREATE TABLE IF NOT EXISTS bridge_conflict "
                                "(id INTEGER PRIMARY KEY CHECK(id=1))")
                self.db.commit()
        except BaseException:
            if self.db is not None:
                self.db.close()
            self.writer_lock.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        try:
            self.db.close()
        finally:
            self.writer_lock.close()

    @property
    def complete(self):
        return bool(self.db.execute("SELECT complete FROM run WHERE id=1").fetchone()[0])

    @property
    def conflicted(self):
        return bool(self.track_conflicts and self.db.execute(
            "SELECT 1 FROM bridge_conflict WHERE id=1").fetchone())

    def counts(self):
        count = self.db.execute("SELECT COUNT(*) FROM revisions").fetchone()[0]
        missing = self.db.execute("SELECT missing FROM run WHERE id=1").fetchone()[0]
        return count, missing

    def step(self):
        now = utc_now()
        if self.conflicted:
            raise BridgeConflict("source revision conflict; reconciliation required")
        if self.end > now:
            raise BridgeError("end is in the future; checkpoint unchanged")
        if self.complete:
            return True
        if self.start < now - timedelta(days=30):
            raise BridgeError("start is outside source retention; checkpoint unchanged")
        cursor = self.db.execute("SELECT cursor FROM run WHERE id=1").fetchone()[0]
        params = {
            "action": "query", "list": "recentchanges", "format": "json", "formatversion": 2,
            "rctype": "edit|new", "rcprop": "ids|timestamp", "rclimit": "max",
            "rcdir": "newer", "rcstart": _iso(self.start), "rcend": _iso(self.end), "maxlag": 5,
        }
        if cursor:
            params.update(json.loads(cursor))
        response = self.session.get(
            f"https://{self.wiki[:-4]}.wikipedia.org/w/api.php", params=params, timeout=30,
            headers={"User-Agent": "WikiPulse/0.1 (https://github.com/Trong-eng/"
                     "WikiPulse-Full-Stack-Real-Time-Wikipedia-Trend-Analysis-and-Suspicious-Edit-Detection-Platform)"},
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or "error" in payload or "warnings" in payload:
            raise BridgeError("source returned error or warning; checkpoint unchanged",
                              getattr(response, "headers", {}).get("Retry-After"))
        try:
            events = payload["query"]["recentchanges"]
            continuation = payload.get("continue")
            if not isinstance(events, list) or (continuation is not None and (
                not isinstance(continuation, dict) or set(continuation) != {"continue", "rccontinue"}
                or not all(isinstance(v, str) for v in continuation.values())
            )):
                raise ValueError("invalid page")
            rows, missing = [], 0
            for event in events:
                stamp = datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00"))
                stamp = _utc(stamp)
                if not self.start <= stamp < self.end:
                    continue
                if event["type"] not in {"edit", "new"}:
                    raise ValueError("unexpected event type")
                rid = event.get("revid")
                if isinstance(rid, bool) or not isinstance(rid, int) or rid <= 0:
                    missing += 1
                else:
                    if self.page_ids and rid >= 2**63:
                        raise ValueError("invalid revision ID")
                    row = (self.wiki, rid, _iso(stamp), event["type"])
                    if self.page_ids:
                        page = event.get("pageid")
                        if page is not None and (type(page) is not int or not 0 < page < 2**63):
                            raise ValueError("invalid page ID")
                        row += (page,)
                    rows.append(row)
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise BridgeError("invalid source page; checkpoint unchanged") from exc
        conflict = False
        with self.db:
            if self.track_conflicts:
                self.db.execute("BEGIN IMMEDIATE")
                seen = {}
                for row in rows:
                    key, value = row[:2], row[2:]
                    old = seen.get(key)
                    if old is None:
                        fields = "event_time,event_type,page_id" if self.page_ids else "event_time,event_type"
                        old = self.db.execute(f"SELECT {fields} FROM revisions WHERE wiki=? AND revision_id=?", key).fetchone()
                    mismatch = old is not None and (old[:2] != value[:2] or (
                        self.page_ids and old[2] is not None and value[2] is not None and old[2] != value[2]))
                    if mismatch:
                        self.db.execute("INSERT OR IGNORE INTO bridge_conflict VALUES(1)")
                        conflict = True
                        break
                    if self.page_ids and old is not None and value[2] is None:
                        value = value[:2] + (old[2],)
                    seen[key] = value
            if not conflict:
                checkpoint = self.db.execute(
                    "UPDATE run SET cursor=?, complete=?, missing=missing+? "
                    "WHERE id=1 AND cursor IS ? AND complete=0",
                    (json.dumps(continuation) if continuation else None,
                     int(continuation is None), missing, cursor),
                )
                if checkpoint.rowcount != 1:
                    raise BridgeError("checkpoint changed concurrently; page not applied")
                for row in rows:
                    before = self.db.total_changes
                    self.db.execute("INSERT OR IGNORE INTO revisions VALUES(?,?,?,?,?)" if self.page_ids
                                    else "INSERT OR IGNORE INTO revisions VALUES(?,?,?,?)", row)
                    if self.db.total_changes == before:
                        fields = "event_time,event_type,page_id" if self.page_ids else "event_time,event_type"
                        old = self.db.execute(f"SELECT {fields} FROM revisions WHERE wiki=? AND revision_id=?", row[:2]).fetchone()
                        mismatch = old[:2] != row[2:4] or (self.page_ids and old[2] is not None
                            and row[4] is not None and old[2] != row[4])
                        if mismatch:
                            raise BridgeError("conflicting revision; checkpoint unchanged")
                        if self.page_ids and old[2] is None and row[4] is not None:
                            self.db.execute("UPDATE revisions SET page_id=? WHERE wiki=? AND revision_id=?", (row[4], *row[:2]))
        if conflict:
            raise BridgeConflict("source revision conflict; reconciliation required")
        return continuation is None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wiki", choices=("enwiki", "viwiki"), required=True)
    parser.add_argument("--start", required=True, help="inclusive timezone-aware ISO timestamp")
    parser.add_argument("--end", required=True, help="exclusive timezone-aware ISO timestamp")
    parser.add_argument("--db", type=Path, required=True)
    args = parser.parse_args()
    start = datetime.fromisoformat(args.start.replace("Z", "+00:00"))
    end = datetime.fromisoformat(args.end.replace("Z", "+00:00"))
    if (datetime.now(timezone.utc) - _utc(start)).total_seconds() >= 29 * 86400:
        parser.error("start is too close to or outside the RecentChanges retention limit")
    api_lock = args.db.resolve().parent / ".wikipulse-wikimedia-api"
    with acquire_api_lock(api_lock), requests.Session() as session, Bridge(
        args.db, args.wiki, start, end, session
    ) as bridge:
        pages = 0
        failures = 0
        while not bridge.complete:
            try:
                bridge.step()
            except (BridgeError, requests.RequestException, ValueError, sqlite3.OperationalError) as exc:
                if isinstance(exc, sqlite3.OperationalError) and not retryable_lock(exc):
                    raise
                failures += 1
                if failures >= 5:
                    raise SystemExit("source repeatedly failed; checkpoint preserved")
                delay = retry_delay(exc)
                print(f"source error; checkpoint preserved; retrying after {delay}s", flush=True)
                time.sleep(delay)
                continue
            failures = 0
            pages += 1
            if pages % 10 == 0 or bridge.complete:
                count, missing = bridge.counts()
                print(f"pages={pages} revisions={count} missing_id={missing} complete={bridge.complete}",
                      flush=True)
            if not bridge.complete:
                time.sleep(12)


if __name__ == "__main__":
    main()
