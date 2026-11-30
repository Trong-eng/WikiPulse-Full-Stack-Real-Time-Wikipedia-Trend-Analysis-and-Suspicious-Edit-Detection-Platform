"""Inspect a *quiesced, complete worker snapshot* before continuity cutover.

This never copies canonical state, approves a migration, or clears a fence.
SQLite backups are consistent individually, not atomic across separate databases.
The caller must independently prove that all source writers are stopped and the
provided directory contains their complete worker and stage snapshot.
"""

import hashlib
import re
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

from ingestion.collector.app.history_continuity_worker import APPLICATION_ID, _stamp

_STAGE = re.compile(r"(?:tracked-v2-)?[0-9a-f]{64}\.sqlite\Z")
_SCHEMAS = {
    "pending": [("wiki", "TEXT", 0, 1), ("scope_start", "TEXT", 1, 0),
                ("frontier", "TEXT", 1, 0), ("query_start", "TEXT", 1, 0),
                ("query_end", "TEXT", 1, 0), ("next_attempt", "TEXT", 0, 0)],
    "blocked": [("wiki", "TEXT", 0, 1), ("reason", "TEXT", 1, 0)],
    "run": [("id", "INTEGER", 0, 1), ("wiki", "TEXT", 1, 0),
            ("start", "TEXT", 1, 0), ("end", "TEXT", 1, 0),
            ("cursor", "TEXT", 0, 0), ("complete", "INTEGER", 1, 0),
            ("missing", "INTEGER", 1, 0)],
    "revisions": [("wiki", "TEXT", 1, 1), ("revision_id", "INTEGER", 1, 2),
                  ("event_time", "TEXT", 1, 0), ("event_type", "TEXT", 1, 0)],
    "bridge_conflict": [("id", "INTEGER", 0, 1)],
}


class CutoverBlocked(ValueError):
    """Snapshot evidence is incomplete, conflicting, or unavailable."""


def _backup(source, destination):
    if source.is_symlink() or not source.is_file():
        raise CutoverBlocked("snapshot database unavailable")
    with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True, timeout=10)) as original:
        with closing(sqlite3.connect(destination)) as copy:
            original.backup(copy)


def _check_worker(path, wiki):
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA query_only=ON")
        if (db.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
                or db.execute("PRAGMA user_version").fetchone()[0] != 2
                or db.execute("PRAGMA quick_check").fetchone() != ("ok",)):
            raise CutoverBlocked("worker snapshot identity is invalid")
        for table in ("pending", "blocked"):
            _check_schema(db, table)
            rows = db.execute(f"SELECT wiki FROM {table}").fetchall()
            if rows:
                raise CutoverBlocked("worker has pending, blocked, or unexpected state")
        # A dedicated worker belongs to one wiki; the caller selects that wiki.
        if wiki not in {"enwiki", "viwiki"}:
            raise CutoverBlocked("unsupported wiki")


def _check_schema(db, table):
    actual = [(row[1], row[2].upper(), row[3], row[5])
              for row in db.execute(f"PRAGMA table_info({table})")]
    if actual != _SCHEMAS[table]:
        raise CutoverBlocked("snapshot schema is invalid")


def _check_stage(path, wiki, source_name):
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA query_only=ON")
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise CutoverBlocked("stage snapshot is invalid")
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {"run", "revisions", "bridge_conflict"} <= tables:
            raise CutoverBlocked("stage lacks tracked conflict evidence")
        for table in ("run", "revisions", "bridge_conflict"):
            _check_schema(db, table)
        runs = db.execute("SELECT id,wiki,start,end,cursor,complete,missing FROM run").fetchall()
        if len(runs) != 1:
            raise CutoverBlocked("stage identity is invalid")
        identity, stage_wiki, start, end, cursor, complete, missing = runs[0]
        if (identity != 1 or stage_wiki != wiki or not isinstance(start, str) or not isinstance(end, str)
                or complete != 1 or cursor is not None or type(missing) is not int or missing != 0):
            raise CutoverBlocked("stage is incomplete or does not match wiki")
        if _stamp(start) >= _stamp(end):
            raise CutoverBlocked("stage interval is invalid")
        stage_digest = hashlib.sha256("\0".join((wiki, start, end)).encode()).hexdigest()
        if source_name not in {stage_digest + ".sqlite", "tracked-v2-" + stage_digest + ".sqlite"}:
            raise CutoverBlocked("stage filename does not match its source interval")
        if db.execute("SELECT 1 FROM bridge_conflict LIMIT 1").fetchone():
            raise CutoverBlocked("source conflict requires reconciliation")
        first, last = _stamp(start), _stamp(end)
        for row_wiki, revision, stamp, kind in db.execute(
                "SELECT wiki,revision_id,event_time,event_type FROM revisions"):
            if (row_wiki != wiki or type(revision) is not int or not 0 < revision < 2**63
                    or not isinstance(stamp, str) or not first <= _stamp(stamp) < last
                    or kind not in {"edit", "new"}):
                raise CutoverBlocked("stage revision does not match its run")


def inspect_worker_snapshot(directory, *, wiki):
    """Reject unresolved evidence; a clean report is not authorization to cut over.

    Offline snapshot completeness, exclusivity of writers, and canonical/worker
    consistency are external preconditions and are deliberately not inferred here.
    """
    directory = Path(directory)
    if wiki not in {"enwiki", "viwiki"} or directory.is_symlink() or not directory.is_dir():
        raise CutoverBlocked("worker snapshot directory or wiki is invalid")
    try:
        for sidecar in directory.iterdir():
            if sidecar.name.endswith((".sqlite-wal", ".sqlite-shm")):
                base = sidecar.with_name(sidecar.name[:-4])
                if sidecar.is_symlink() or base.is_symlink() or not base.is_file():
                    raise CutoverBlocked("SQLite sidecar has no safe base database")
        files = sorted(directory.glob("*.sqlite"))
        worker = directory / "worker.sqlite"
        if worker not in files:
            raise CutoverBlocked("worker snapshot is missing")
        stages = [path for path in files if path != worker]
        if any(not _STAGE.fullmatch(path.name) for path in stages):
            raise CutoverBlocked("unrecognized SQLite file in worker snapshot")
        with tempfile.TemporaryDirectory(prefix="wikipulse-guard-") as temporary:
            destination = Path(temporary) / "snapshot.sqlite"
            _backup(worker, destination)
            _check_worker(destination, wiki)
            for index, stage in enumerate(stages):
                destination = Path(temporary) / f"stage-{index}.sqlite"
                _backup(stage, destination)
                _check_stage(destination, wiki, stage.name)
    except (sqlite3.Error, OSError, ValueError) as error:
        if isinstance(error, CutoverBlocked):
            raise
        raise CutoverBlocked("worker evidence cannot be inspected") from None
    return {"wiki": wiki, "stages_checked": len(stages), "writer_quiescence_proven": False}
