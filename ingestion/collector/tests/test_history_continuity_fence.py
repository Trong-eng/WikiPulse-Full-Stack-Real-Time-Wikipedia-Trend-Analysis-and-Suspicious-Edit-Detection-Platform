"""Persistent reconciliation fences keep published continuity conservative."""

import sqlite3
from contextlib import closing

import pytest

from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore

SCOPE = "2026-11-01T00:00:00Z"
QUERY_START = "2026-11-01T00:05:00Z"
TX = "2026-11-01T00:10:00Z"
END = "2026-11-01T00:15:00Z"


def row(rid, stamp):
    return {"revision_id": rid, "event_time": stamp}


def test_fence_survives_restart_and_is_cleared_atomically_with_advance(tmp_path):
    path = tmp_path / "canonical.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", SCOPE, TX, [row(1, "2026-11-01T00:09:00Z")])
        store.begin_reconciliation("enwiki", frontier=TX, query_start=QUERY_START, query_end=END)
        with pytest.raises(ContinuityConflict):
            store.read("enwiki", SCOPE, END, END)
        assert store.frontier("enwiki")[1].isoformat().replace("+00:00", "Z") == TX
    with ContinuityStore(path) as store:
        with ContinuityStore(path, readonly=True) as reader:
            with pytest.raises(ContinuityConflict):
                reader.read("enwiki", SCOPE, END, END)
            with pytest.raises(ContinuityConflict):
                reader.series("enwiki", SCOPE, END, END)
            with pytest.raises(ContinuityConflict):
                reader.revisions("enwiki", SCOPE, END)
        assert store.commit_interval("enwiki", TX, END, [row(1, "2026-11-01T00:09:00Z")]) == {
            "inserted": 0, "duplicates": 1}
        assert store.read("enwiki", SCOPE, END, END)["tx"] == END


def test_fence_is_idempotent_and_failed_commit_does_not_clear_it(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", SCOPE, TX, [])
        store.begin_reconciliation("enwiki", frontier=TX, query_start=QUERY_START, query_end=END)
        first = store._state("enwiki")[2]
        store.begin_reconciliation("enwiki", frontier=TX, query_start=QUERY_START, query_end=END)
        assert store._state("enwiki")[2] == first
        with pytest.raises(ValueError):
            store.commit_interval("enwiki", TX, END, [row(3, END)])
        with pytest.raises(ContinuityConflict):
            store.read("enwiki", SCOPE, END, END)


def test_existing_reader_sees_new_fence_without_reopening(tmp_path):
    path = tmp_path / "c.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", SCOPE, TX, [])
        with ContinuityStore(path, readonly=True) as reader:
            assert reader.read("enwiki", SCOPE, END, END)["tx"] == TX
            store.begin_reconciliation("enwiki", frontier=TX, query_start=QUERY_START, query_end=END)
            with pytest.raises(ContinuityConflict):
                reader.read("enwiki", SCOPE, END, END)


def test_wrong_or_stale_interval_cannot_clear_active_fence(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", SCOPE, TX, [])
        store.begin_reconciliation("enwiki", frontier=TX, query_start=QUERY_START, query_end=END)
        with pytest.raises(ValueError):
            store.commit_interval("enwiki", TX, "2026-11-01T00:14:00Z", [])
        with pytest.raises(ContinuityConflict):
            store.read("enwiki", SCOPE, END, END)


def test_advance_without_fence_is_rejected(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", SCOPE, TX, [])
        with pytest.raises(ValueError, match="fence"):
            store.commit_interval("enwiki", TX, END, [])
        assert store.frontier("enwiki")[1].isoformat().replace("+00:00", "Z") == TX


def test_migration_or_sse_rewind_cannot_narrow_existing_protected_overlap(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", SCOPE, TX, [])
        store.begin_reconciliation("enwiki", frontier=TX, query_start=QUERY_START, query_end=END)
        store.observe("enwiki", [row(1, "2026-11-01T00:09:20Z")], "sse")
        new_tx = "2026-11-01T00:09:00Z"
        with pytest.raises(ValueError, match="narrow"):
            store.begin_reconciliation("enwiki", frontier=new_tx,
                                       query_start="2026-11-01T00:06:00Z", query_end=END)
        with pytest.raises(ContinuityConflict):
            store.read("enwiki", SCOPE, END, END)


def test_hold_reconciliation_is_durable_and_can_be_replaced_by_real_interval(tmp_path):
    path = tmp_path / "c.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", SCOPE, TX, [])
        store.hold_reconciliation("enwiki")
        generation = store._state("enwiki")[2]
        store.hold_reconciliation("enwiki")
        assert store._state("enwiki")[2] == generation
    with ContinuityStore(path) as store:
        with pytest.raises(ContinuityConflict):
            store.read("enwiki", SCOPE, END, END)
        store.begin_reconciliation("enwiki", frontier=TX, query_start=SCOPE, query_end=END)
        store.commit_interval("enwiki", TX, END, [])
        assert store.read("enwiki", SCOPE, END, END)["tx"] == END


def test_new_fence_after_sse_rewind_cannot_expose_old_overlap(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", SCOPE, TX, [])
        store.begin_reconciliation("enwiki", frontier=TX, query_start=QUERY_START, query_end=END)
        store.observe("enwiki", [row(1, "2026-11-01T00:06:20Z")], "sse")
        new_tx = "2026-11-01T00:06:00Z"
        store.begin_reconciliation("enwiki", frontier=new_tx, query_start="2026-11-01T00:01:00Z",
                                   query_end="2026-11-01T00:11:00Z")
        with pytest.raises(ContinuityConflict):
            store.read("enwiki", SCOPE, END, END)
        store.commit_interval("enwiki", new_tx, "2026-11-01T00:11:00Z", [
            row(1, "2026-11-01T00:06:20Z")])
        assert store.read("enwiki", SCOPE, END, END)["tx"] == "2026-11-01T00:11:00Z"


def test_older_schema_requires_writer_migration_before_read(tmp_path):
    path = tmp_path / "c.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", SCOPE, TX, [])
    with closing(sqlite3.connect(path)) as db:
        db.execute("DROP TABLE reconciliation_fences")
        db.execute("PRAGMA user_version=1")
        db.commit()
    with pytest.raises(ValueError):
        ContinuityStore(path, readonly=True)
    with ContinuityStore(path) as store:
        assert store.frontier("enwiki")[1].isoformat().replace("+00:00", "Z") == TX
        with pytest.raises(ValueError, match="narrow"):
            store.begin_reconciliation("enwiki", frontier=TX,
                                       query_start="2026-11-01T00:06:00Z", query_end=END)
    with ContinuityStore(path, readonly=True) as reader:
        with pytest.raises(ContinuityConflict):
            reader.read("enwiki", SCOPE, END, END)
    with ContinuityStore(path) as store:
        store.begin_reconciliation("enwiki", frontier=TX, query_start=QUERY_START, query_end=END)
        store.commit_interval("enwiki", TX, END, [])
    with ContinuityStore(path, readonly=True) as reader:
        assert reader.read("enwiki", SCOPE, END, END)["tx"] == END
