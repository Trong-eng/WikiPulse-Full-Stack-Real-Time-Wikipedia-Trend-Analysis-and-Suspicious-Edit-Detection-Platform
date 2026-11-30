"""Synthetic attempt-identity rehearsal; no runtime migration or rollout."""

import sqlite3
import subprocess
import sys
import uuid
from datetime import datetime, timedelta, timezone

import pytest


def _open(path):
    db = sqlite3.connect(path)
    db.execute('CREATE TABLE IF NOT EXISTS pending (wiki TEXT PRIMARY KEY, bounds TEXT NOT NULL, '
               'attempt TEXT NOT NULL UNIQUE)')
    db.commit()
    return db


def _new(db, wiki, bounds):
    attempt = uuid.uuid4().hex
    db.execute('INSERT INTO pending VALUES (?,?,?)', (wiki, bounds, attempt))
    return attempt


def _stage_path(directory, attempt):
    return directory / (attempt + '.sqlite')


def test_pending_attempt_survives_restart_and_is_not_reused(tmp_path):
    state = tmp_path / 'worker.sqlite'
    db = _open(state)
    with db:
        first = _new(db, 'enwiki', 'same-bounds')
    stage = _stage_path(tmp_path, first)
    with sqlite3.connect(stage) as staged:
        staged.execute('CREATE TABLE cursor (value TEXT)')
        staged.execute('INSERT INTO cursor VALUES (?)', ('page-2',))
    db.close()

    db = _open(state)
    assert db.execute('SELECT attempt FROM pending WHERE wiki=?', ('enwiki',)).fetchone() == (first,)
    with sqlite3.connect(_stage_path(tmp_path, first)) as staged:
        assert staged.execute('SELECT value FROM cursor').fetchone() == ('page-2',)
    with db:
        db.execute('DELETE FROM pending WHERE wiki=?', ('enwiki',))
        second = _new(db, 'enwiki', 'same-bounds')
    assert second != first
    assert not _stage_path(tmp_path, second).exists()
    assert stage.exists()
    db.close()


def test_crash_during_replacement_keeps_old_pending_and_stage(tmp_path):
    state = tmp_path / 'worker.sqlite'
    db = _open(state)
    with db:
        original = _new(db, 'enwiki', 'same-bounds')
    stage = _stage_path(tmp_path, original)
    with sqlite3.connect(stage) as staged:
        staged.execute('CREATE TABLE cursor (value TEXT)')
        staged.execute('INSERT INTO cursor VALUES (?)', ('page-2',))
    db.close()
    replacement = uuid.uuid4().hex
    assert replacement != original
    crash = (
        'import os,sqlite3,sys; '
        'db=sqlite3.connect(sys.argv[1]); db.execute("BEGIN IMMEDIATE"); '
        'db.execute("DELETE FROM pending WHERE wiki=?",("enwiki",)); '
        'db.execute("INSERT INTO pending VALUES (?,?,?)",("enwiki","same-bounds",sys.argv[2])); '
        'os._exit(23)'
    )
    child = subprocess.run([sys.executable, '-c', crash, str(state), replacement], check=False)
    assert child.returncode == 23

    db = _open(state)
    assert db.execute('SELECT attempt FROM pending WHERE wiki=?', ('enwiki',)).fetchone() == (original,)
    with sqlite3.connect(_stage_path(tmp_path, original)) as staged:
        assert staged.execute('SELECT value FROM cursor').fetchone() == ('page-2',)
    assert not _stage_path(tmp_path, replacement).exists()
    db.close()


@pytest.mark.parametrize('readonly', [False, True])
def test_canonical_v2_consumer_refuses_future_schema_without_mutation(tmp_path, readonly):
    from ingestion.collector.app.history_continuity import ContinuityStore

    path = tmp_path / 'canonical.sqlite'
    tx = datetime(2026, 11, 26, 12, tzinfo=timezone.utc)
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', tx - timedelta(days=1), tx,
                        [{'revision_id': 43, 'event_time': tx - timedelta(seconds=30), 'page_id': None}])
        store.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=10)
    with sqlite3.connect(path) as db:
        db.execute('PRAGMA user_version=3')
        before = [db.execute('SELECT * FROM ' + table).fetchall()
                  for table in ('state', 'revisions', 'minutes', 'offsets', 'reconciliation_fences')]
    with pytest.raises(ValueError, match='unsupported continuity database'):
        ContinuityStore(path, readonly=readonly)
    with sqlite3.connect(path) as db:
        assert db.execute('PRAGMA user_version').fetchone() == (3,)
        assert [db.execute('SELECT * FROM ' + table).fetchall()
                for table in ('state', 'revisions', 'minutes', 'offsets', 'reconciliation_fences')] == before


def test_worker_v2_refuses_future_schema_before_restoring_fence(tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    tx = datetime(2026, 11, 26, 12, tzinfo=timezone.utc)
    directory = tmp_path / 'worker'
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', tx - timedelta(days=1), tx, [])
        with ContinuityWorker(directory, store, object(), clock=lambda: tx + timedelta(minutes=30)):
            pass
        with sqlite3.connect(directory / 'worker.sqlite') as worker:
            worker.execute('PRAGMA user_version=6')
            worker.execute('INSERT INTO pending VALUES (?,?,?,?,?,NULL)',
                           ('enwiki', (tx - timedelta(days=1)).isoformat(), tx.isoformat(),
                            (tx - timedelta(minutes=5)).isoformat(), (tx + timedelta(minutes=5)).isoformat()))
            pending = worker.execute('SELECT * FROM pending').fetchall()
        state = store.db.execute('SELECT * FROM state').fetchall()
        with pytest.raises(ValueError, match='invalid worker state'):
            ContinuityWorker(directory, store, object(), clock=lambda: tx + timedelta(minutes=30))
        assert store.db.execute('SELECT * FROM state').fetchall() == state
        assert store.db.execute('SELECT * FROM reconciliation_fences').fetchall() == []
        with sqlite3.connect(directory / 'worker.sqlite') as worker:
            assert worker.execute('PRAGMA user_version').fetchone() == (6,)
            assert worker.execute('SELECT * FROM pending').fetchall() == pending
