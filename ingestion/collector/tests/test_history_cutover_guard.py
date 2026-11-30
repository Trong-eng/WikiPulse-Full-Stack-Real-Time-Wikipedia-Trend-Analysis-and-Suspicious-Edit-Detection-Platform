"""Guard an offline worker snapshot without modifying the source files."""

import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from ingestion.collector.app.history_continuity_worker import APPLICATION_ID
from ingestion.collector.app.history_cutover_guard import CutoverBlocked, inspect_worker_snapshot


@pytest.fixture
def worker_dir(tmp_path):
    path = tmp_path / "worker"
    path.mkdir()
    with sqlite3.connect(path / "worker.sqlite") as db:
        db.executescript(f"""
            PRAGMA application_id={APPLICATION_ID};
            PRAGMA user_version=2;
            CREATE TABLE pending (wiki TEXT PRIMARY KEY,scope_start TEXT NOT NULL,frontier TEXT NOT NULL,
                                  query_start TEXT NOT NULL,query_end TEXT NOT NULL,next_attempt TEXT);
            CREATE TABLE blocked (wiki TEXT PRIMARY KEY,reason TEXT NOT NULL);
        """)
    return path


def stage(directory, *, complete=1, missing=0, conflict=False, wiki="enwiki"):
    start, end = "2026-11-01T00:00:00Z", "2026-11-01T00:05:00Z"
    identity = hashlib.sha256("\0".join((wiki, start, end)).encode()).hexdigest()
    path = directory / ("tracked-v2-" + identity + ".sqlite")
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""CREATE TABLE run (id INTEGER PRIMARY KEY CHECK(id=1),wiki TEXT NOT NULL,
                                             start TEXT NOT NULL,end TEXT NOT NULL,cursor TEXT,
                                             complete INTEGER NOT NULL DEFAULT 0,missing INTEGER NOT NULL DEFAULT 0);
                            CREATE TABLE revisions (wiki TEXT NOT NULL,revision_id INTEGER NOT NULL,
                                event_time TEXT NOT NULL,event_type TEXT NOT NULL,PRIMARY KEY(wiki,revision_id));
                            CREATE TABLE bridge_conflict (id INTEGER PRIMARY KEY CHECK(id=1));""")
        db.execute("INSERT INTO run VALUES(1,?,?,?,?,?,?)", (wiki, start, end, None, complete, missing))
        if conflict:
            db.execute("INSERT INTO bridge_conflict VALUES(1)")
        db.commit()
    return path


def test_clean_snapshot_is_inspection_only_and_does_not_modify_files(worker_dir):
    before = (worker_dir / "worker.sqlite").read_bytes()
    result = inspect_worker_snapshot(worker_dir, wiki="enwiki")
    assert result == {"wiki": "enwiki", "stages_checked": 0, "writer_quiescence_proven": False}
    assert (worker_dir / "worker.sqlite").read_bytes() == before


def test_pending_or_blocked_worker_fails_closed(worker_dir):
    with sqlite3.connect(worker_dir / "worker.sqlite") as db:
        db.execute("INSERT INTO pending VALUES('enwiki','a','b','c','d',NULL)")
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")
    with sqlite3.connect(worker_dir / "worker.sqlite") as db:
        db.execute("DELETE FROM pending")
        db.execute("INSERT INTO blocked VALUES('enwiki','source_conflict')")
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")


@pytest.mark.parametrize("complete,missing,conflict", [(0, 0, False), (1, 1, False), (1, 0, True)])
def test_unfinished_missing_or_conflicted_stage_blocks_even_if_orphaned(worker_dir, complete, missing, conflict):
    stage(worker_dir, complete=complete, missing=missing, conflict=conflict)
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")


def test_finished_clean_stage_is_counted_but_not_a_cutover_authorization(worker_dir):
    stage(worker_dir)
    result = inspect_worker_snapshot(worker_dir, wiki="enwiki")
    assert result["stages_checked"] == 1
    assert result["writer_quiescence_proven"] is False


def test_finished_stage_created_by_bridge_matches_guard_schema(worker_dir):
    from datetime import datetime

    from ingestion.collector.app.history_bridge import Bridge

    start, end = "2026-11-01T00:00:00Z", "2026-11-01T00:05:00Z"
    digest = hashlib.sha256("\0".join(("enwiki", start, end)).encode()).hexdigest()
    path = worker_dir / ("tracked-v2-" + digest + ".sqlite")
    with Bridge(path, "enwiki", datetime.fromisoformat(start), datetime.fromisoformat(end),
                object(), track_conflicts=True) as bridge:
        bridge.db.execute("UPDATE run SET complete=1 WHERE id=1")
        bridge.db.commit()
    assert inspect_worker_snapshot(worker_dir, wiki="enwiki")["stages_checked"] == 1


def test_corrupt_or_wrong_wiki_stage_fails_closed(worker_dir):
    path = stage(worker_dir, wiki="viwiki")
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")
    path.write_bytes(b"not a database")
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")


def test_stage_invalid_interval_and_untracked_legacy_fail_closed(worker_dir):
    path = stage(worker_dir)
    with sqlite3.connect(path) as db:
        db.execute("UPDATE run SET start='invalid'")
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")
    with sqlite3.connect(path) as db:
        db.execute("UPDATE run SET start='2026-11-01T00:00:00Z'")
        db.execute("DROP TABLE bridge_conflict")
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")


def test_unknown_or_unexpected_sqlite_is_not_silently_skipped(worker_dir):
    (worker_dir / "unknown.sqlite").write_bytes(b"other")
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")


def test_invalid_worker_schema_fails_closed(worker_dir):
    with sqlite3.connect(worker_dir / "worker.sqlite") as db:
        db.execute("PRAGMA user_version=1")
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")


@pytest.mark.parametrize("suffix", ["-wal", "-shm"])
def test_orphan_sqlite_sidecar_is_not_silently_ignored(worker_dir, suffix):
    (worker_dir / ("tracked-v2-" + "b" * 64 + ".sqlite" + suffix)).write_bytes(b"orphan")
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")


def test_worker_missing_required_columns_fails_closed(worker_dir):
    with sqlite3.connect(worker_dir / "worker.sqlite") as db:
        db.execute("DROP TABLE pending")
        db.execute("CREATE TABLE pending (wiki TEXT PRIMARY KEY)")
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")


def test_stage_filename_must_match_its_source_interval(worker_dir):
    path = stage(worker_dir)
    path.rename(worker_dir / ("tracked-v2-" + "b" * 64 + ".sqlite"))
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")


@pytest.mark.parametrize("revision,stamp,kind,wiki", [
    (0, "2026-11-01T00:01:00Z", "edit", "enwiki"),
    (1, "2026-11-01T00:05:00Z", "edit", "enwiki"),
    (1, "2026-11-01T00:01:00Z", "log", "enwiki"),
    (1, "2026-11-01T00:01:00Z", "edit", "viwiki"),
])
def test_stage_revisions_must_match_run(worker_dir, revision, stamp, kind, wiki):
    path = stage(worker_dir)
    with sqlite3.connect(path) as db:
        db.execute("INSERT INTO revisions VALUES(?,?,?,?)", (wiki, revision, stamp, kind))
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")


def test_stage_schema_must_match_bridge(worker_dir):
    path = stage(worker_dir)
    with sqlite3.connect(path) as db:
        db.execute("DROP TABLE revisions")
        db.execute("CREATE TABLE revisions(wiki TEXT)")
    with pytest.raises(CutoverBlocked):
        inspect_worker_snapshot(worker_dir, wiki="enwiki")


def test_committed_pending_in_wal_is_not_missed(worker_dir):
    path = worker_dir / "worker.sqlite"
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("INSERT INTO pending VALUES('enwiki','a','b','c','d',NULL)")
        db.commit()
        assert Path(str(path) + "-wal").exists()
        with pytest.raises(CutoverBlocked):
            inspect_worker_snapshot(worker_dir, wiki="enwiki")
