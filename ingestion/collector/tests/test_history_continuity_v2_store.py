"""Policy-2 storage prototype: isolated SQLite, synthetic records only."""
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_continuity_v2_store import (
    Conflict,
    PendingInvalidation,
    Policy2Store,
)


def test_late_revision_deduplicates_without_rewinding_frontier(tmp_path):
    path = tmp_path / 'new.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        revision = {'wiki': 'enwiki', 'revision_id': 1, 'event_time': 175, 'page_id': 3, 'event_type': 'edit'}
        store.apply_kafka([revision], topic='raw', partition=0, start_offset=10, end_offset=11)
        store.apply_kafka([revision], topic='raw', partition=0, start_offset=11, end_offset=12)
        with pytest.raises(PendingInvalidation):
            store.snapshot()
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (12,)
        assert store.db.execute('SELECT count(*) FROM invalidations').fetchone() == (1,)
    with pytest.raises(ValueError):
        ContinuityStore(path)


def test_conflict_is_durable_and_offset_unchanged(tmp_path):
    path = tmp_path / 'new.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        first = {'wiki': 'enwiki', 'revision_id': 1, 'event_time': 175, 'page_id': 3, 'event_type': 'edit'}
        store.apply_kafka([first], topic='raw', partition=0, start_offset=10, end_offset=11)
        with pytest.raises(Conflict):
            store.apply_kafka([{**first, 'event_time': 176}], topic='raw', partition=0,
                              start_offset=11, end_offset=12)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        with pytest.raises(Conflict):
            store.snapshot()
    with Policy2Store.open(path) as store:
        with pytest.raises(Conflict):
            store.snapshot()


def test_failure_rolls_back_revision_count_generation_and_offset(tmp_path):
    with Policy2Store.create(tmp_path / 'new.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        before = store.snapshot()
        store.db.execute("CREATE TRIGGER failure BEFORE UPDATE ON offsets BEGIN SELECT RAISE(ABORT, 'failure'); END")
        with pytest.raises(sqlite3.IntegrityError):
            store.apply_kafka([{'wiki': 'enwiki', 'revision_id': 1, 'event_time': 175, 'event_type': 'edit'}],
                              topic='raw', partition=0, start_offset=10, end_offset=11)
        assert store.snapshot() == before


def test_rejects_existing_v1_database_without_mutating_it(tmp_path):
    path = tmp_path / 'v1.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', '2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z', [])
        before = store.db.execute('SELECT * FROM state').fetchall()
    with pytest.raises(ValueError):
        Policy2Store.open(path)
    with ContinuityStore(path) as store:
        assert store.db.execute('SELECT * FROM state').fetchall() == before


def test_rejects_v3_schema_tamper_before_open(tmp_path):
    path = tmp_path / 'new.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        store.db.execute('ALTER TABLE revisions ADD COLUMN unexpected TEXT')
    with pytest.raises(ValueError, match='schema'):
        Policy2Store.open(path)


def test_fractional_frontier_is_rejected_without_rounding(tmp_path):
    path = tmp_path / 'new.sqlite'
    with pytest.raises(ValueError):
        Policy2Store.create(path, wiki='enwiki', scope=100, tx=200.5)
    assert not path.exists()


def test_timezone_aware_frontier_and_late_revision_preserve_microseconds(tmp_path):
    tx = datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=timezone.utc)
    with Policy2Store.create(tmp_path / 'new.sqlite', wiki='enwiki', scope=tx - timedelta(days=1), tx=tx) as store:
        store.initialize_offset('raw', 0, 0)
        store.apply_kafka([{'wiki': 'enwiki', 'revision_id': 1, 'event_time': tx - timedelta(microseconds=1),
                            'event_type': 'edit'}], topic='raw', partition=0, start_offset=0, end_offset=1)
        expected = (tx - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)
        with pytest.raises(PendingInvalidation):
            store.snapshot()
        assert store.db.execute('SELECT tx FROM state').fetchone() == (expected,)
        assert store.db.execute('SELECT count(*) FROM invalidations').fetchone() == (1,)
        assert store.db.execute('SELECT event_time FROM revisions').fetchone() == (expected - 1,)
        store.apply_kafka([{'wiki': 'enwiki', 'revision_id': 2, 'event_time': tx, 'event_type': 'edit'}],
                          topic='raw', partition=0, start_offset=1, end_offset=2)
        with pytest.raises(PendingInvalidation):
            store.observed_count(tx - timedelta(microseconds=1), tx)
        assert store.db.execute('SELECT count(*) FROM revisions WHERE event_time>=? AND event_time<?',
                                (expected - 1, expected)).fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM revisions WHERE event_time>=? AND event_time<?',
                                (expected, expected + 1)).fetchone() == (1,)


@pytest.mark.parametrize('field,value', [('event_type', 'new'), ('page_id', 8), ('event_time', 176)])
def test_batch_conflict_does_not_commit_any_other_row(tmp_path, field, value):
    with Policy2Store.create(tmp_path / 'new.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        first = {'wiki': 'enwiki', 'revision_id': 1, 'event_time': 175, 'page_id': 3, 'event_type': 'edit'}
        store.apply_kafka([first], topic='raw', partition=0, start_offset=10, end_offset=11)
        second = {'wiki': 'enwiki', 'revision_id': 2, 'event_time': 180, 'page_id': 3, 'event_type': 'edit'}
        with pytest.raises(Conflict):
            store.apply_kafka([second, {**first, field: value}], topic='raw', partition=0,
                              start_offset=11, end_offset=13)
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
        assert store.db.execute('SELECT sum(count) FROM minutes').fetchone() == (1,)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


@pytest.mark.parametrize('wiki,other', [('enwiki', 'viwiki'), ('viwiki', 'enwiki')])
def test_other_wiki_is_rejected_before_any_batch_mutation(tmp_path, wiki, other):
    with Policy2Store.create(tmp_path / 'new.sqlite', wiki=wiki, scope=100, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        before = store.snapshot()
        with pytest.raises(ValueError, match='wiki'):
            store.apply_kafka([{'wiki': other, 'revision_id': 1, 'event_time': 210, 'event_type': 'edit'}],
                              topic='raw', partition=0, start_offset=10, end_offset=11)
        assert store.snapshot() == before


def test_unresolved_invalidation_blocks_both_read_paths(tmp_path):
    with Policy2Store.create(tmp_path / 'new.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        store.apply_kafka([{'wiki': 'enwiki', 'revision_id': 1, 'event_time': 175, 'event_type': 'edit'}],
                          topic='raw', partition=0, start_offset=10, end_offset=11)
        with pytest.raises(PendingInvalidation):
            store.snapshot()
        with pytest.raises(PendingInvalidation):
            store.observed_count(100, 200)
        assert store.db.execute('SELECT count(*) FROM invalidations').fetchone() == (1,)


def test_observed_reader_is_canonical_only_and_keeps_invalidation(tmp_path):
    path = tmp_path / 'new.sqlite'
    tx = datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=timezone.utc)
    with Policy2Store.create(path, wiki='enwiki', scope=tx - timedelta(days=1), tx=tx) as store:
        store.initialize_offset('raw', 0, 0)
        rows = [{'wiki': 'enwiki', 'revision_id': 1, 'event_time': tx - timedelta(microseconds=1),
                 'event_type': 'edit'},
                {'wiki': 'enwiki', 'revision_id': 2, 'event_time': tx, 'event_type': 'edit'}]
        store.apply_kafka(rows, topic='raw', partition=0, start_offset=0, end_offset=2)
        result = store.read_observed(tx - timedelta(microseconds=1), tx)
        assert result == {'wiki': 'enwiki', 'scope': store.db.execute('SELECT scope FROM state').fetchone()[0],
                          'tx': store.db.execute('SELECT tx FROM state').fetchone()[0], 'generation': 2,
                          'observed_revision_count': 1, 'invalidations': 1}
        with pytest.raises(PendingInvalidation):
            store.snapshot()
        with pytest.raises(PendingInvalidation):
            store.observed_count(tx - timedelta(microseconds=1), tx)
    with Policy2Store.open(path) as reopened:
        assert reopened.read_observed(tx, tx + timedelta(microseconds=1))['observed_revision_count'] == 1
        assert reopened.db.execute('SELECT count(*) FROM invalidations').fetchone() == (1,)


def test_observed_reader_blocks_conflict(tmp_path):
    with Policy2Store.create(tmp_path / 'new.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        store.initialize_offset('raw', 0, 0)
        row = {'wiki': 'enwiki', 'revision_id': 1, 'event_time': 210, 'event_type': 'edit'}
        store.apply_kafka([row], topic='raw', partition=0, start_offset=0, end_offset=1)
        with pytest.raises(Conflict):
            store.apply_kafka([{**row, 'event_time': 211}], topic='raw', partition=0, start_offset=1, end_offset=2)
        with pytest.raises(Conflict):
            store.read_observed(200, 220)


def test_conflict_marker_failure_retains_offset_for_replay(tmp_path):
    with Policy2Store.create(tmp_path / 'new.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        store.initialize_offset('raw', 0, 0)
        row = {'wiki': 'enwiki', 'revision_id': 1, 'event_time': 210, 'event_type': 'edit'}
        store.apply_kafka([row], topic='raw', partition=0, start_offset=0, end_offset=1)
        before = store.snapshot()
        store.db.execute("CREATE TRIGGER marker_failure BEFORE INSERT ON conflicts "
                         "BEGIN SELECT RAISE(ABORT, 'failure'); END")
        with pytest.raises(sqlite3.IntegrityError):
            store.apply_kafka([{**row, 'event_time': 211}], topic='raw', partition=0, start_offset=1, end_offset=2)
        assert store.snapshot() == before
        store.db.execute('DROP TRIGGER marker_failure')
        with pytest.raises(Conflict):
            store.apply_kafka([{**row, 'event_time': 211}], topic='raw', partition=0, start_offset=1, end_offset=2)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (1,)


def test_observed_reader_uses_one_snapshot_during_concurrent_commit(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    from ingestion.collector.app import history_continuity_v2_store as module

    path = tmp_path / 'new.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        assert store.db.execute('PRAGMA journal_mode=WAL').fetchone() == ('wal',)
        def writer():
            with sqlite3.connect(path) as db:
                db.execute('INSERT INTO revisions VALUES(1,210,NULL,?)', ('edit',))
                db.execute('INSERT INTO minutes VALUES(0,1)')
                db.execute('UPDATE state SET generation=generation+1')
        with ThreadPoolExecutor(max_workers=1) as pool:
            fired = []
            def trace(sql):
                if sql == 'SELECT token FROM identity' and not fired:
                    fired.append(True)
                    pool.submit(writer).result(timeout=5)
            connect = module.sqlite3.connect
            def reader_connect(*args, **kwargs):
                db = connect(*args, **kwargs)
                if kwargs.get('uri'):
                    db.set_trace_callback(trace)
                return db
            monkeypatch.setattr(module.sqlite3, 'connect', reader_connect)
            result = store.read_observed(200, 220)
        assert fired and (result['generation'], result['observed_revision_count']) == (1, 0)
        fresh = store.read_observed(200, 220)
        assert (fresh['generation'], fresh['observed_revision_count']) == (2, 1)


def test_observed_range_has_time_index(tmp_path):
    with Policy2Store.create(tmp_path / 'new.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        plan = store.db.execute('EXPLAIN QUERY PLAN SELECT count(*) FROM revisions '
                                'WHERE event_time>=? AND event_time<?', (100, 200)).fetchall()
        assert any('SEARCH' in row[3] and 'revision_time' in row[3] for row in plan)


def test_observed_reader_timeout_does_not_change_writer_progress_handler(tmp_path, monkeypatch):
    from ingestion.collector.app import history_continuity_v2_store as module

    with Policy2Store.create(tmp_path / 'new.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        calls = []
        store.db.set_progress_handler(lambda: calls.append(1) or 0, 1)
        monkeypatch.setattr(module, '_monotonic', iter([0, 100]).__next__)
        with pytest.raises(TimeoutError):
            store.read_observed(100, 200)
        store.db.execute('SELECT count(*) FROM state').fetchone()
        assert calls


@pytest.mark.parametrize('index_sql', [
    'CREATE UNIQUE INDEX revision_time ON revisions(event_time)',
    'CREATE INDEX revision_time ON revisions(event_time) WHERE event_time > 100',
])
def test_rejects_partial_or_unique_time_index(tmp_path, index_sql):
    path = tmp_path / 'new.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        store.db.execute('DROP INDEX revision_time')
        store.db.execute(index_sql)
    with pytest.raises(ValueError, match='index'):
        Policy2Store.open(path)


def test_observed_reader_rejects_replaced_database(tmp_path):
    path, other = tmp_path / 'new.sqlite', tmp_path / 'other.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        with Policy2Store.create(other, wiki='enwiki', scope=100, tx=200):
            pass
        # Repoint the reader while the original writer remains open, simulating path replacement
        # without renaming an open SQLite file on Windows.
        store.path = other
        with pytest.raises(ValueError, match='identity'):
            store.read_observed(100, 200)


def test_observed_reader_interrupts_running_sqlite_scan(tmp_path, monkeypatch):
    from ingestion.collector.app import history_continuity_v2_store as module

    with Policy2Store.create(tmp_path / 'new.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        store.db.executemany('INSERT INTO revisions VALUES(?,?,NULL,?)',
                             [(rid, 210, 'edit') for rid in range(1, 3001)])
        calls = []
        def monotonic():
            calls.append(1)
            return 0 if len(calls) == 1 else 100
        monkeypatch.setattr(module, '_monotonic', monotonic)
        with pytest.raises(TimeoutError):
            store.read_observed(200, 220)
        assert len(calls) >= 2
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (3000,)
