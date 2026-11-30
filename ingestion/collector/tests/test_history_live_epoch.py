import hashlib
import json
import sqlite3
import subprocess
import sys

import pytest

from ingestion.collector.app.checkpoint import CheckpointError
from ingestion.collector.app.history_live_observations import LiveObservations, read_epoch_snapshot

IDENTITY = {'source': 'https://example.invalid/events', 'broker': 'test:9092',
            'topic': 'synthetic', 'run_id': 'isolated'}


def test_epoch_changes_per_connection_and_rejects_stale_signals(tmp_path):
    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY) as ledger:
        first = ledger.begin_epoch()
        ledger.record_epoch_signal(first, 'marker', 'marker-1')
        ledger.record_epoch_signal(first, 'ack', 'marker-1')
        second = ledger.begin_epoch()
        assert second != first
        with pytest.raises(CheckpointError):
            ledger.record_epoch_signal(first, 'marker', 'late')
        with pytest.raises(CheckpointError):
            ledger.record_epoch_signal(first, 'ack', 'marker-1')
        ledger.record_epoch_signal(second, 'marker', 'marker-2')
        snapshot = read_epoch_snapshot(path, **IDENTITY)
        assert snapshot['epoch'] == second
        assert snapshot['signals'] == [('marker', 'marker-2')]
        assert snapshot['liveness_proven'] is False


def test_unmatched_ack_and_foreign_identity_fail_closed(tmp_path):
    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY) as ledger:
        epoch = ledger.begin_epoch()
        with pytest.raises(CheckpointError):
            ledger.record_epoch_signal(epoch, 'ack', 'missing')
        with pytest.raises(CheckpointError):
            read_epoch_snapshot(path, **{**IDENTITY, 'topic': 'wrong'})
        ledger.close_epoch(epoch)
        with pytest.raises(CheckpointError):
            ledger.record_epoch_signal(epoch, 'marker', 'stale')
        assert read_epoch_snapshot(path, **IDENTITY)['epoch'] is None


def test_restart_invalidates_epoch_and_keeps_committed_signals(tmp_path):
    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY) as ledger:
        epoch = ledger.begin_epoch()
        ledger.record_epoch_signal(epoch, 'marker', 'one')
    with LiveObservations(path, **IDENTITY) as ledger:
        assert read_epoch_snapshot(path, **IDENTITY)['epoch'] is None
        with pytest.raises(CheckpointError):
            ledger.record_epoch_signal(epoch, 'ack', 'one')
        assert ledger.db.execute('SELECT count(*) FROM epoch_signals').fetchone() == (1,)


def test_crash_during_epoch_write_rolls_back_and_restart_invalidates(tmp_path):
    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY) as ledger:
        epoch = ledger.begin_epoch()
    code = ("import os,sqlite3,sys; db=sqlite3.connect(sys.argv[1]); db.execute('BEGIN IMMEDIATE'); "
            "db.execute('INSERT INTO epoch_signals(epoch,kind,marker_id) VALUES(?,?,?)',"
            "(sys.argv[2],'marker','not-committed')); os._exit(23)")
    result = subprocess.run([sys.executable, '-c', code, str(path), epoch], check=False)
    assert result.returncode == 23
    with LiveObservations(path, **IDENTITY) as ledger:
        assert read_epoch_snapshot(path, **IDENTITY)['epoch'] is None
        assert ledger.db.execute('SELECT count(*) FROM epoch_signals').fetchone() == (0,)
        assert ledger.db.execute('PRAGMA quick_check').fetchone() == ('ok',)


def test_reader_rejects_foreign_sqlite_without_mutation(tmp_path):
    path = tmp_path / 'other.sqlite'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE important(value INTEGER)')
    before = path.read_bytes()
    with pytest.raises(CheckpointError):
        read_epoch_snapshot(path, **IDENTITY)
    assert path.read_bytes() == before


def test_legacy_v1_migration_preserves_history_and_is_inactive(tmp_path):
    path = tmp_path / 'legacy.sqlite'
    identity = hashlib.sha256(json.dumps(list(IDENTITY.values())).encode()).hexdigest()
    with sqlite3.connect(path) as db:
        db.execute(f'PRAGMA application_id={LiveObservations.APPLICATION_ID}')
        db.execute('PRAGMA user_version=1')
        db.execute('CREATE TABLE identity (id INTEGER PRIMARY KEY, value TEXT NOT NULL)')
        db.execute('INSERT INTO identity VALUES (1,?)', (identity,))
        db.execute('CREATE TABLE observations (id INTEGER PRIMARY KEY, kind TEXT NOT NULL, observed_at TEXT NOT NULL)')
        db.execute("INSERT INTO observations VALUES(1,'start','2026-01-01T00:00:00+00:00')")
    with LiveObservations(path, **IDENTITY) as ledger:
        assert ledger.db.execute('PRAGMA user_version').fetchone() == (2,)
        assert read_epoch_snapshot(path, **IDENTITY)['epoch'] is None
        assert ledger.db.execute('SELECT kind FROM observations ORDER BY id').fetchall() == [('start',), ('restart',)]


def test_v1_with_unexpected_epoch_tables_is_rejected_without_mutation(tmp_path):
    path = tmp_path / 'foreign.sqlite'
    identity = hashlib.sha256(json.dumps(list(IDENTITY.values())).encode()).hexdigest()
    with sqlite3.connect(path) as db:
        db.execute(f'PRAGMA application_id={LiveObservations.APPLICATION_ID}')
        db.execute('PRAGMA user_version=1')
        db.execute('CREATE TABLE identity (id INTEGER PRIMARY KEY, value TEXT NOT NULL)')
        db.execute('INSERT INTO identity VALUES (1,?)', (identity,))
        db.execute('CREATE TABLE observations (id INTEGER PRIMARY KEY, kind TEXT NOT NULL, observed_at TEXT NOT NULL)')
        db.execute('CREATE TABLE epoch_state (secret TEXT)')
        db.execute("INSERT INTO epoch_state VALUES ('do-not-touch')")
    before = path.read_bytes()
    with pytest.raises(CheckpointError):
        LiveObservations(path, **IDENTITY)
    assert path.read_bytes() == before


def test_invalid_persisted_epoch_is_not_silently_reset(tmp_path):
    path = tmp_path / 'state.sqlite'
    with LiveObservations(path, **IDENTITY):
        pass
    with sqlite3.connect(path) as db:
        db.execute("UPDATE epoch_state SET current_epoch='invalid' WHERE id=1")
    before = path.read_bytes()
    with pytest.raises(CheckpointError):
        read_epoch_snapshot(path, **IDENTITY)
    with pytest.raises(CheckpointError):
        LiveObservations(path, **IDENTITY)
    assert path.read_bytes() == before
