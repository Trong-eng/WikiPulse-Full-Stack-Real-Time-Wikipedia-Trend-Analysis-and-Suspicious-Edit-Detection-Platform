import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest

from ingestion.collector.app.checkpoint import Checkpoint, CheckpointError


def open_checkpoint(path, **overrides):
    identity = dict(source='https://example.invalid/events', broker='test:9092',
                    topic='synthetic', run_id='isolated')
    identity.update(overrides)
    return Checkpoint(path, **identity)


def test_checkpoint_survives_restart_and_preserves_observations(tmp_path):
    path = tmp_path / 'cursor.sqlite'
    checkpoint = open_checkpoint(path)
    assert checkpoint.cursor is None
    checkpoint.save('opaque-token')
    checkpoint.observe('disconnected')
    checkpoint.heartbeat()
    checkpoint.close()
    checkpoint = open_checkpoint(path)
    assert checkpoint.cursor == 'opaque-token'
    checkpoint.close()
    with sqlite3.connect(path) as connection:
        assert connection.execute('PRAGMA integrity_check').fetchone() == ('ok',)
        assert connection.execute('SELECT kind FROM observations ORDER BY id').fetchall() == [
            ('start',), ('disconnected',), ('restart',)]
        assert all(row[0] for row in connection.execute(
            'SELECT previous_heartbeat_at FROM observations'))


@pytest.mark.parametrize('change', [dict(source='https://other.invalid'),
                                  dict(broker='other:9092'), dict(topic='other'),
                                  dict(run_id='other')])
def test_identity_mismatch_never_overwrites_cursor(tmp_path, change):
    path = tmp_path / 'cursor.sqlite'
    checkpoint = open_checkpoint(path)
    checkpoint.save('safe')
    checkpoint.close()
    with pytest.raises(CheckpointError):
        open_checkpoint(path, **change)
    checkpoint = open_checkpoint(path)
    assert checkpoint.cursor == 'safe'
    checkpoint.close()


def test_single_writer_lock_is_released_on_close(tmp_path):
    path = tmp_path / 'cursor.sqlite'
    checkpoint = open_checkpoint(path)
    with pytest.raises(CheckpointError):
        open_checkpoint(path)
    checkpoint.close()
    open_checkpoint(path).close()


@pytest.mark.parametrize('contents', [b'', b'not a database'])
def test_corrupt_state_is_not_reinitialized(tmp_path, contents):
    path = tmp_path / 'cursor.sqlite'
    path.write_bytes(contents)
    with pytest.raises(CheckpointError):
        open_checkpoint(path)
    assert path.read_bytes() == contents


def test_unknown_version_is_rejected(tmp_path):
    path = tmp_path / 'cursor.sqlite'
    open_checkpoint(path).close()
    with sqlite3.connect(path) as connection:
        connection.execute('PRAGMA user_version=99')
    with pytest.raises(CheckpointError):
        open_checkpoint(path)


def test_empty_id_is_durable_and_heartbeat_does_not_advance_cursor(tmp_path):
    path = tmp_path / 'cursor.sqlite'
    checkpoint = open_checkpoint(path)
    checkpoint.save('old')
    checkpoint.save('')
    checkpoint.heartbeat()
    checkpoint.close()
    checkpoint = open_checkpoint(path)
    assert checkpoint.cursor == ''
    checkpoint.close()


def test_write_failure_latches_and_preserves_previous_state(tmp_path):
    path = tmp_path / 'cursor.sqlite'
    checkpoint = open_checkpoint(path)
    checkpoint.save('safe')
    checkpoint.connection.execute("""CREATE TRIGGER deny_write BEFORE UPDATE ON state
        BEGIN SELECT RAISE(ABORT, 'synthetic-private-message'); END""")
    checkpoint.connection.commit()
    with pytest.raises(CheckpointError) as error:
        checkpoint.save('unsafe')
    assert 'synthetic-private-message' not in str(error.value)
    with pytest.raises(CheckpointError):
        checkpoint.heartbeat()
    checkpoint.close()
    with sqlite3.connect(path) as connection:
        assert connection.execute('SELECT cursor FROM state').fetchone() == ('safe',)


def test_heartbeat_and_ack_writes_are_serialized(tmp_path):
    path = tmp_path / 'cursor.sqlite'
    checkpoint = open_checkpoint(path)
    with ThreadPoolExecutor(max_workers=2) as executor:
        heartbeat = executor.submit(lambda: [checkpoint.heartbeat() for _ in range(10)])
        for number in range(10):
            checkpoint.save(str(number))
        heartbeat.result()
    checkpoint.close()
    checkpoint = open_checkpoint(path)
    assert checkpoint.cursor == '9'
    checkpoint.close()


@pytest.mark.parametrize('committed', [False, True])
def test_process_crash_recovers_only_committed_cursor(tmp_path, committed):
    path = tmp_path / 'crash.sqlite'
    code = """
import os
import sys
from ingestion.collector.app.checkpoint import Checkpoint
checkpoint = Checkpoint(sys.argv[1], source='https://example.invalid/events',
                        broker='test:9092', topic='synthetic', run_id='isolated')
checkpoint.save('safe')
if sys.argv[2] == 'True':
    checkpoint.save('committed')
else:
    checkpoint.connection.execute('BEGIN IMMEDIATE')
    checkpoint.connection.execute("UPDATE state SET cursor='uncommitted'")
os._exit(9)
"""
    result = subprocess.run([sys.executable, '-c', code, str(path), str(committed)],
                            capture_output=True, timeout=15)
    assert result.returncode == 9, result.stderr.decode()
    checkpoint = open_checkpoint(path)
    assert checkpoint.cursor == ('committed' if committed else 'safe')
    checkpoint.close()


@pytest.mark.parametrize('column,value', [('cursor', 'bad\nheader'),
                                         ('heartbeat_at', 'not-a-time'),
                                         ('acked_at', 'not-a-time')])
def test_invalid_state_fields_are_rejected(tmp_path, column, value):
    path = tmp_path / 'state.sqlite'
    open_checkpoint(path).close()
    with sqlite3.connect(path) as connection:
        connection.execute(f'UPDATE state SET {column}=?', (value,))
    with pytest.raises(CheckpointError):
        open_checkpoint(path)


def test_wal_state_is_rejected(tmp_path):
    path = tmp_path / 'state.sqlite'
    open_checkpoint(path).close()
    with sqlite3.connect(path) as connection:
        connection.execute('PRAGMA journal_mode=WAL')
    with pytest.raises(CheckpointError):
        open_checkpoint(path)
