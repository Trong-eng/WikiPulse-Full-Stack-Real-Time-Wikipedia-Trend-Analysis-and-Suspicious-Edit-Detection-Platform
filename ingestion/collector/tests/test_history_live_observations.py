from datetime import datetime, timezone
from types import SimpleNamespace

import sqlite3
import subprocess
import sys
import threading
import time

import pytest

from ingestion.collector.app import main as entrypoint
from ingestion.collector.app.checkpoint import CheckpointError
from ingestion.collector.app.collector import Collector, run_collector
from ingestion.collector.app.history_live_observations import LiveObservations


def test_batched_ack_writes_only_the_latest_contiguous_vector(tmp_path):
    clock = [0]
    stamp = datetime.now(timezone.utc)
    path = tmp_path / 'batched.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True,
                          ack_flush_seconds=5, clock=lambda: clock[0]) as log:
        epoch = log.begin_epoch()
        log.observe('sse_connected')
        log.record_ack_prefix(epoch, 'f' * 32, stamp.isoformat(), None, None)
        clock[0] = 5
        log.flush_ack_prefix()
        assert log.db.execute('SELECT count(*) FROM ack_prefix').fetchone() == (0,)
        for sequence, partition in [(1, 0), (2, 1), (3, 0)]:
            log.record_ack_prefix(epoch, f'{sequence:032x}', stamp.isoformat(), None,
                                  SimpleNamespace(topic=IDENTITY['topic'], partition=partition, offset=sequence))
        log.flush_ack_prefix()
        assert log.db.execute('SELECT marker,vector FROM ack_prefix').fetchall() == [
            (f'{3:032x}', '{"0":4,"1":3}')]
        log.flush_ack_prefix()
        assert log.db.execute('SELECT count(*) FROM ack_prefix').fetchone() == (1,)


def test_batched_ack_drains_on_orderly_close_but_not_after_restart(tmp_path):
    path = tmp_path / 'terminal.sqlite'
    stamp = datetime.now(timezone.utc).isoformat()
    with LiveObservations(path, **IDENTITY, ack_telemetry=True, ack_flush_seconds=5) as log:
        epoch = log.begin_epoch()
        log.observe('sse_connected')
        metadata = SimpleNamespace(topic=IDENTITY['topic'], partition=0, offset=9)
        log.record_ack_prefix(epoch, 'a' * 32, stamp, None, metadata)
        assert log.close_epoch_if_current(epoch, observation='sse_eof')
        assert log.db.execute('SELECT marker FROM ack_prefix').fetchall() == [('a' * 32,)]
        assert log.db.execute('SELECT kind FROM observations ORDER BY id DESC LIMIT 1').fetchone() == ('sse_eof',)
        another = log.begin_epoch()
        log.record_ack_prefix(another, 'b' * 32, stamp, None, metadata)
    with LiveObservations(path, **IDENTITY, ack_telemetry=True, ack_flush_seconds=5) as log:
        assert log.db.execute('SELECT marker FROM ack_prefix').fetchall() == [('a' * 32,)]
        assert log.db.execute('SELECT current_epoch FROM epoch_state').fetchone() == (None,)


def test_ack_transition_rejects_mutating_or_replaying_previous_marker():
    from datetime import datetime, timezone

    from ingestion.collector.app.history_live_observations import validate_ack_transition

    stamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    previous = {'ack_id': 7, 'marker': 'a' * 32, 'connected_at': stamp, 'marker_at': stamp,
                'recorded_at': stamp, 'vector': {'0': 10}, 'closed': False}
    same = dict(previous)
    validate_ack_transition(previous, same)
    for replacement in ({'vector': {'0': 11}}, {'marker': 'b' * 32}, {'ack_id': 6},
                        {'ack_id': 8}, {'recorded_at': stamp.replace(second=1)},
                        {'connected_at': stamp.replace(second=1)}, {'closed': True}):
        current = dict(same, **replacement)
        old = dict(previous, closed=True) if replacement == {'closed': True} else previous
        with pytest.raises(ValueError, match='regression'):
            validate_ack_transition(old, current)
    later = dict(same, ack_id=8, marker='b' * 32, vector={'0': 11})
    validate_ack_transition(previous, later)
    with pytest.raises(ValueError, match='regression'):
        validate_ack_transition(previous, dict(later, vector={'0': 9}))


def test_collector_epoch_change_requires_new_connection_observation():
    from ingestion.collector.app.history_live_observations import validate_observation_transition

    previous = {'observation_id': 5, 'epoch': 'a' * 32}
    with pytest.raises(ValueError, match='regression'):
        validate_observation_transition(previous, {'observation_id': 4, 'epoch': 'a' * 32})
    with pytest.raises(ValueError, match='epoch'):
        validate_observation_transition(previous, {'observation_id': 5, 'epoch': 'b' * 32})
    validate_observation_transition(previous, {'observation_id': 5, 'epoch': None})
    validate_observation_transition(previous, {'observation_id': 6, 'epoch': 'b' * 32})


def test_current_ack_snapshot_contains_marker_and_clears_on_disconnect(tmp_path):
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace

    from ingestion.collector.app.history_live_observations import read_current_ack_snapshot

    identity = dict(source='https://example.invalid/sse', broker='synthetic:9092',
                    topic='synthetic', run_id='test-run')
    path = tmp_path / 'ack.sqlite'
    with LiveObservations(path, **identity, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        log.observe('sse_connected')
        log.record_ack_prefix(epoch, 'a' * 32, datetime.now(timezone.utc).isoformat(), None,
                              SimpleNamespace(topic='synthetic', partition=0, offset=9))
        snapshot = read_current_ack_snapshot(path, **identity)
        assert (snapshot['status'], snapshot['epoch'], snapshot['marker'], snapshot['vector']) == (
            'observed', epoch, 'a' * 32, {'0': 10})
        assert snapshot['ack_id'] > 0
        with pytest.raises(CheckpointError):
            read_current_ack_snapshot(path, **{**identity, 'run_id': 'other'})
        with log.db:
            log.db.execute("UPDATE ack_prefix SET vector='{\"0\":10,\"0\":11}'")
        with pytest.raises(CheckpointError):
            read_current_ack_snapshot(path, **identity)
        log.close_epoch(epoch)
        log.observe('sse_eof')
        disconnected = read_current_ack_snapshot(path, **identity)
        assert disconnected['status'] == 'unknown'
        assert disconnected['open_gap']['cause'] == 'sse_eof'
        log.begin_epoch()
        log.observe('sse_connected')
        # Windows can report the same wall-clock instant for the two calls.
        # Set a deterministic later instant without weakening the reader's
        # fail-closed handling of ambiguous, equal timestamps.
        eof = log.db.execute("SELECT observed_at FROM observations WHERE kind='sse_eof' ORDER BY id DESC LIMIT 1").fetchone()[0]
        with log.db:
            log.db.execute("UPDATE observations SET observed_at=? WHERE id=(SELECT max(id) FROM observations)",
                           ((datetime.fromisoformat(eof) + timedelta(microseconds=1)).isoformat(),))
        reconnected = read_current_ack_snapshot(path, **identity)
        assert reconnected['open_gap'] is None
        assert len(reconnected['gaps']) == 1 and reconnected['gaps'][0]['cause'] == 'sse_eof'


def test_current_ack_snapshot_rejects_equal_disconnect_and_reconnect_times(tmp_path):
    from ingestion.collector.app.history_live_observations import read_current_ack_snapshot

    identity = dict(source='https://example.invalid/sse', broker='synthetic:9092',
                    topic='synthetic', run_id='test-run')
    path = tmp_path / 'equal.sqlite'
    with LiveObservations(path, **identity, ack_telemetry=True) as log:
        with log.db:
            log.db.execute('DELETE FROM observations')
            log.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
                ('sse_connected', '2026-11-30T08:00:00+00:00'),
                ('sse_eof', '2026-11-30T08:01:00+00:00'),
                ('sse_connected', '2026-11-30T08:01:00+00:00'),
            ])
        with pytest.raises(CheckpointError):
            read_current_ack_snapshot(path, **identity)


def test_current_ack_snapshot_does_not_reuse_previous_epoch_after_restart(tmp_path):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from ingestion.collector.app.history_live_observations import read_current_ack_snapshot

    identity = dict(source='https://example.invalid/sse', broker='synthetic:9092',
                    topic='synthetic', run_id='test-run')
    path = tmp_path / 'restart.sqlite'
    with LiveObservations(path, **identity, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        log.observe('sse_connected')
        log.record_ack_prefix(epoch, 'a' * 32, datetime.now(timezone.utc).isoformat(), None,
                              SimpleNamespace(topic='synthetic', partition=0, offset=9))
        assert read_current_ack_snapshot(path, **identity)['status'] == 'observed'
    with LiveObservations(path, **identity, ack_telemetry=True) as log:
        assert read_current_ack_snapshot(path, **identity)['status'] == 'unknown'
        new_epoch = log.begin_epoch()
        log.observe('sse_connected')
        assert new_epoch != epoch
        assert read_current_ack_snapshot(path, **identity)['status'] == 'unknown'
        log.record_ack_prefix(new_epoch, 'b' * 32, datetime.now(timezone.utc).isoformat(), None,
                              SimpleNamespace(topic='synthetic', partition=0, offset=10))
        snapshot = read_current_ack_snapshot(path, **identity)
        assert snapshot['epoch'] == new_epoch and snapshot['vector'] == {'0': 11}


def test_ack_prefix_telemetry_atomic_and_epoch_fenced(tmp_path):
    from types import SimpleNamespace

    path = tmp_path / 'telemetry.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        metadata = SimpleNamespace(topic=IDENTITY['topic'], partition=1, offset=7)
        log.record_ack_prefix(epoch, 'a' * 32, '2026-01-01T00:00:00+00:00', 'cursor-secret', metadata)
        row = log.db.execute('SELECT marker,vector,cursor_hash FROM ack_prefix').fetchone()
        assert row[0] == 'a' * 32 and row[1] == '{"1":8}'
        assert 'cursor-secret' not in str(row)
        log.close_epoch(epoch)
        with pytest.raises(CheckpointError):
            log.record_ack_prefix(epoch, 'b' * 32, '2026-01-01T00:00:00+00:00', None, metadata)
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        assert log.db.execute('SELECT current_epoch FROM epoch_state').fetchone() == (None,)
        assert log.db.execute('SELECT count(*) FROM ack_prefix').fetchone() == (1,)
        with pytest.raises(CheckpointError):
            log.record_ack_prefix(epoch, 'c' * 32, '2026-01-01T00:00:00+00:00', None, metadata)


def test_ack_prefix_rolls_back_and_rejects_invalid_metadata(tmp_path):
    from types import SimpleNamespace

    with LiveObservations(tmp_path / 'telemetry.sqlite', **IDENTITY, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        bad = SimpleNamespace(topic='different', partition=0, offset=1)
        with pytest.raises(CheckpointError):
            log.record_ack_prefix(epoch, 'a' * 32, '2026-01-01T00:00:00+00:00', None, bad)
        log.db.execute("CREATE TRIGGER fail_ack BEFORE INSERT ON ack_prefix "
                       "BEGIN SELECT RAISE(ABORT, 'synthetic'); END")
        good = SimpleNamespace(topic=IDENTITY['topic'], partition=0, offset=1)
        with pytest.raises(CheckpointError):
            log.record_ack_prefix(epoch, 'b' * 32, '2026-01-01T00:00:00+00:00', None, good)
        assert log.db.execute('SELECT count(*) FROM ack_prefix').fetchone() == (0,)


def test_reader_fifo_marker_records_ack_without_raw_payload(tmp_path):
    from types import SimpleNamespace

    from ingestion.collector.app.collector import consume_connection

    release = threading.Event()
    stop = threading.Event()
    class Response:
        def iter_lines(self, **kwargs):
            yield 'id: private-cursor'
            yield 'data: {"title":"private-title"}'
            yield ''
            release.wait(5)
    class Producer:
        def send(self, topic, *, key, value):
            return SimpleNamespace(is_done=True, exception=None,
                                   value=SimpleNamespace(topic=topic, partition=0, offset=9))
    path = tmp_path / 'telemetry.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        collector = Collector(Producer(), IDENTITY['topic'], observations=log)
        collector._connection_epoch = log.begin_epoch()
        errors = []
        def run():
            try:
                consume_connection(Response(), collector, stop)
            except Exception as exc:
                errors.append(type(exc).__name__)
        thread = threading.Thread(target=run)
        thread.start()
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            with log._mutex:
                row = log.db.execute('SELECT marker,vector,cursor_hash FROM ack_prefix').fetchone()
            if row:
                break
            time.sleep(0.01)
        stop.set()
        release.set()
        thread.join(5)
        assert not thread.is_alive() and not errors
        assert row is not None and row[1] == '{"0":10}'
        assert 'private-cursor' not in str(row) and 'private-title' not in str(row)


def test_reader_backpressure_closes_epoch_without_claiming_ack(tmp_path, caplog):
    from types import SimpleNamespace

    from ingestion.collector.app.collector import consume_connection

    class Response:
        def iter_lines(self, **kwargs):
            for _ in range(400):
                yield 'data: {}'
                yield ''
    class Producer:
        def send(self, topic, *, key, value):
            return SimpleNamespace(is_done=False, exception=None)
    with LiveObservations(tmp_path / 'telemetry.sqlite', **IDENTITY, ack_telemetry=True) as log:
        collector = Collector(Producer(), IDENTITY['topic'], observations=log)
        collector._connection_epoch = log.begin_epoch()
        with pytest.raises(CheckpointError):
            consume_connection(Response(), collector, threading.Event())
        assert 'collector_observation_failed reason=queue_backpressure' in caplog.text
        assert log.db.execute('SELECT current_epoch FROM epoch_state').fetchone() == (None,)
        assert log.db.execute('SELECT count(*) FROM ack_prefix').fetchone() == (0,)


def test_eof_with_pending_ack_drains_cursor_without_stale_telemetry(tmp_path):
    from types import SimpleNamespace

    from ingestion.collector.app.collector import consume_connection

    sent = threading.Event()
    eof = threading.Event()
    future = SimpleNamespace(is_done=False, exception=None,
                             value=SimpleNamespace(topic=IDENTITY['topic'], partition=0, offset=5))
    class Response:
        def iter_lines(self, **kwargs):
            yield 'id: private-cursor'
            yield 'data: {}'
            yield ''
            eof.wait(5)
    class Producer:
        def send(self, topic, *, key, value):
            sent.set()
            return future
    with LiveObservations(tmp_path / 'telemetry.sqlite', **IDENTITY, ack_telemetry=True) as log:
        collector = Collector(Producer(), IDENTITY['topic'], observations=log)
        collector._connection_epoch = log.begin_epoch()
        errors = []
        def run():
            try:
                consume_connection(Response(), collector, threading.Event())
            except Exception as exc:
                errors.append(type(exc).__name__)
        thread = threading.Thread(target=run)
        thread.start()
        assert sent.wait(3)
        eof.set()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            with log._mutex:
                epoch = log.db.execute('SELECT current_epoch FROM epoch_state').fetchone()[0]
            if epoch is None:
                break
            time.sleep(0.01)
        assert epoch is None
        assert thread.is_alive(), 'connection must not return before the final Kafka ACK'
        future.is_done = True
        thread.join(4)
        assert not thread.is_alive() and errors == []
        assert collector.acks.cursor == 'private-cursor'
        assert log.db.execute('SELECT count(*) FROM ack_prefix').fetchone() == (0,)


def test_telemetry_reader_emits_cursor_only_without_checkpoint(tmp_path):
    from ingestion.collector.app.collector import consume_connection

    release = threading.Event()
    stop = threading.Event()
    class Response:
        def iter_lines(self, **kwargs):
            yield 'id: private-cursor'
            yield ''
            release.wait(5)
    class Producer:
        def send(self, *args, **kwargs):
            pytest.fail('cursor-only event must not publish')
    with LiveObservations(tmp_path / 'telemetry.sqlite', **IDENTITY, ack_telemetry=True) as log:
        collector = Collector(Producer(), IDENTITY['topic'], observations=log)
        collector._connection_epoch = log.begin_epoch()
        thread = threading.Thread(target=consume_connection, args=(Response(), collector, stop))
        thread.start()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            with log._mutex:
                row = log.db.execute('SELECT vector FROM ack_prefix').fetchone()
            if row:
                break
            time.sleep(0.01)
        stop.set()
        release.set()
        thread.join(4)
        assert not thread.is_alive() and row == ('{}',)
        assert collector.acks.cursor == 'private-cursor'


def test_failed_epoch_close_blocks_concurrent_ack_marker(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from ingestion.collector.app import collector as module

    sent, eof, entered, unblock, stop = (threading.Event() for _ in range(5))
    real_event = threading.Event
    created = 0
    class DelayedFailureEvent:
        def __init__(self):
            self.inner = real_event()
        def set(self):
            if threading.current_thread().name == 'sse-reader':
                entered.set()
                unblock.wait(5)
            self.inner.set()
        def is_set(self):
            return self.inner.is_set()
        def wait(self, *args):
            return self.inner.wait(*args)
    def event_factory():
        nonlocal created
        created += 1
        return DelayedFailureEvent() if created == 2 else real_event()
    future = SimpleNamespace(is_done=False, exception=None,
                             value=SimpleNamespace(topic=IDENTITY['topic'], partition=0, offset=5))
    class Response:
        def iter_lines(self, **kwargs):
            yield 'id: cursor'
            yield 'data: {}'
            yield ''
            eof.wait(5)
    class Producer:
        def send(self, topic, *, key, value):
            sent.set()
            return future
    with LiveObservations(tmp_path / 'telemetry.sqlite', **IDENTITY, ack_telemetry=True) as log:
        collector = Collector(Producer(), IDENTITY['topic'], observations=log)
        collector._connection_epoch = log.begin_epoch()
        monkeypatch.setattr(log, 'close_epoch_if_current', lambda epoch: (_ for _ in ()).throw(CheckpointError('failed')))
        errors = []
        def run():
            try:
                module.consume_connection(Response(), collector, stop)
            except Exception as exc:
                errors.append(type(exc).__name__)
        thread = threading.Thread(target=run)
        monkeypatch.setattr(module.threading, 'Event', event_factory)
        thread.start()
        assert sent.wait(3)
        eof.set()
        assert entered.wait(3)
        future.is_done = True
        time.sleep(1.3)
        unblock.set()
        thread.join(4)
        assert not thread.is_alive() and errors == ['CheckpointError']
        assert log.db.execute('SELECT count(*) FROM ack_prefix').fetchone() == (0,)

IDENTITY = {'source': 'https://example.invalid/events', 'broker': 'test:9092',
            'topic': 'synthetic', 'run_id': 'isolated'}


def test_observations_survive_restart_without_claiming_source_coverage(tmp_path):
    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY) as log:
        log.observe('sse_connected')
        log.observe('kafka_publish_failed')
    with LiveObservations(path, **IDENTITY) as log:
        log.observe('sse_connected')
        kinds = [row[0] for row in log.db.execute('SELECT kind FROM observations ORDER BY id')]
        assert kinds == ['start', 'sse_connected', 'kafka_publish_failed', 'restart', 'sse_connected']
        with pytest.raises(ValueError):
            log.observe('private payload')
    with sqlite3.connect(path) as db:
        assert db.execute('PRAGMA quick_check').fetchone() == ('ok',)
    with pytest.raises(CheckpointError, match='observations'):
        LiveObservations(path, **{**IDENTITY, 'topic': 'different'})


def test_process_death_preserves_last_committed_observation(tmp_path):
    path = tmp_path / 'observations.sqlite'
    code = ("import os,sys; from ingestion.collector.app.history_live_observations import LiveObservations; "
            "log=LiveObservations(sys.argv[1],source='https://example.invalid/events',"
            "broker='test:9092',topic='synthetic',run_id='isolated'); "
            "log.observe('sse_connected'); os._exit(23)")
    result = subprocess.run([sys.executable, '-c', code, str(path)], check=False)
    assert result.returncode == 23
    with LiveObservations(path, **IDENTITY) as log:
        assert log.db.execute('SELECT kind FROM observations ORDER BY id').fetchall() == [
            ('start',), ('sse_connected',), ('restart',)]


def test_foreign_database_is_not_modified(tmp_path):
    path = tmp_path / 'other.sqlite'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE important(value INTEGER)')
        db.execute('INSERT INTO important VALUES (42)')
    before = path.read_bytes()
    with pytest.raises(CheckpointError, match='observations'):
        LiveObservations(path, **IDENTITY)
    assert path.read_bytes() == before
    assert not path.with_name(path.name + '-wal').exists()


def test_reader_observation_failure_stops_collector(tmp_path):
    class Response:
        status_code = 200
        def iter_lines(self, **kwargs):
            return iter([])
        def close(self):
            pass
    class Session:
        def get(self, *args, **kwargs):
            return Response()
    with LiveObservations(tmp_path / 'state.sqlite', **IDENTITY) as log:
        original = log.observe
        def observe(kind):
            if kind == 'sse_eof':
                raise CheckpointError('private')
            original(kind)
        log.observe = observe
        with pytest.raises(CheckpointError):
            run_collector(Collector(object(), 'synthetic', observations=log), Session(),
                          IDENTITY['source'], threading.Event())


def test_unexpected_reader_observation_failure_stops_collector(tmp_path):
    class Response:
        status_code = 200
        def iter_lines(self, **kwargs):
            return iter([])
        def close(self):
            pass
    class Session:
        def get(self, *args, **kwargs):
            return Response()
    with LiveObservations(tmp_path / 'state.sqlite', **IDENTITY) as log:
        original = log.observe
        def observe(kind):
            if kind == 'sse_eof':
                raise RuntimeError('private')
            original(kind)
        log.observe = observe
        with pytest.raises(CheckpointError):
            run_collector(Collector(object(), 'synthetic', observations=log), Session(),
                          IDENTITY['source'], threading.Event())


def test_parser_failure_is_unknown_not_transport_disconnect(tmp_path):
    stop = threading.Event()
    class Response:
        status_code = 200
        def iter_lines(self, **kwargs):
            return iter([123])
        def close(self):
            pass
    class Session:
        def get(self, *args, **kwargs):
            return Response()
    with LiveObservations(tmp_path / 'state.sqlite', **IDENTITY) as log:
        run_collector(Collector(object(), 'synthetic', observations=log), Session(),
                      IDENTITY['source'], stop, wait=lambda _: stop.set())
        kinds = [row[0] for row in log.db.execute('SELECT kind FROM observations')]
        assert 'sse_reader_error' in kinds
        assert 'sse_transport_error' not in kinds


def test_unexpected_connected_failure_does_not_leave_connected_state(tmp_path, monkeypatch):
    from ingestion.collector.app import collector as module
    stop = threading.Event()
    class Response:
        status_code = 200
        def close(self):
            pass
    class Session:
        def get(self, *args, **kwargs):
            return Response()
    def fail(*_):
        raise ValueError('private payload')
    monkeypatch.setattr(module, 'consume_connection', fail)
    with LiveObservations(tmp_path / 'state.sqlite', **IDENTITY) as log:
        run_collector(Collector(object(), 'synthetic', observations=log), Session(),
                      IDENTITY['source'], stop, wait=lambda _: stop.set())
        kinds = [row[0] for row in log.db.execute('SELECT kind FROM observations ORDER BY id')]
        assert kinds == ['start', 'sse_connected', 'collector_error', 'collector_stopped']


def test_delayed_reader_ledger_failure_cannot_be_lost_during_publish_failure(tmp_path):
    started = threading.Event()
    stop = threading.Event()
    class Response:
        status_code = 200
        def iter_lines(self, **kwargs):
            yield 'data: {}'
            yield ''
        def close(self):
            pass
    class Session:
        def get(self, *args, **kwargs):
            return Response()
    class Producer:
        def send(self, *args, **kwargs):
            assert started.wait(3)
            raise RuntimeError('private')
    with LiveObservations(tmp_path / 'state.sqlite', **IDENTITY) as log:
        original = log.observe
        def observe(kind):
            if kind == 'sse_eof':
                started.set()
                time.sleep(0.5)
                raise CheckpointError('private')
            original(kind)
        log.observe = observe
        with pytest.raises(CheckpointError):
            run_collector(Collector(Producer(), 'synthetic', observations=log), Session(),
                          IDENTITY['source'], stop, wait=lambda _: stop.set())


def test_http_server_error_is_not_recorded_as_kafka_failure(tmp_path):
    stop = threading.Event()
    class Response:
        status_code = 503
        def close(self):
            pass
    class Session:
        def get(self, *args, **kwargs):
            return Response()
    with LiveObservations(tmp_path / 'state.sqlite', **IDENTITY) as log:
        run_collector(Collector(object(), 'synthetic', observations=log), Session(),
                      IDENTITY['source'], stop, wait=lambda _: stop.set())
        assert ('sse_connect_error',) in log.db.execute('SELECT kind FROM observations').fetchall()


@pytest.mark.parametrize('fail_source,expected', [(False, 'sse_eof'), (True, 'sse_transport_error')])
def test_source_end_survives_kafka_failure_before_queue_sentinel(tmp_path, fail_source, expected):
    stop = threading.Event()
    source_recorded = threading.Event()
    class Response:
        status_code = 200
        def iter_lines(self, **kwargs):
            yield 'data: {}'
            yield ''
            if fail_source:
                raise OSError('private')
        def close(self):
            pass
    class Session:
        def get(self, *args, **kwargs):
            return Response()
    class Producer:
        def send(self, *args, **kwargs):
            assert source_recorded.wait(3)
            raise RuntimeError('private')
    with LiveObservations(tmp_path / 'state.sqlite', **IDENTITY) as log:
        original = log.observe
        def observe(kind):
            original(kind)
            if kind == expected:
                source_recorded.set()
        log.observe = observe
        run_collector(Collector(Producer(), 'synthetic', observations=log), Session(),
                      IDENTITY['source'], stop, wait=lambda _: stop.set())
        kinds = [row[0] for row in log.db.execute('SELECT kind FROM observations ORDER BY id')]
        assert kinds.count(expected) == 1
        assert 'kafka_publish_failed' in kinds


@pytest.mark.parametrize('mode,expected', [('eof', 'sse_eof'), ('transport', 'sse_transport_error'),
                                            ('publish', 'kafka_publish_failed')])
def test_collector_distinguishes_source_from_publish_failure(tmp_path, mode, expected):
    path = tmp_path / 'observations.sqlite'
    stop = threading.Event()
    closed = threading.Event()

    class Response:
        status_code = 200
        def iter_lines(self, **kwargs):
            if mode == 'publish':
                yield 'data: {}'
                yield ''
                closed.wait(3)
            elif mode == 'transport':
                raise OSError('private source payload')
            return
        def close(self):
            closed.set()

    class Session:
        def get(self, *args, **kwargs):
            return Response()

    class Producer:
        def send(self, *args, **kwargs):
            raise RuntimeError('private kafka payload')

    with LiveObservations(path, **IDENTITY) as log:
        collector = Collector(Producer(), 'synthetic', observations=log)
        run_collector(collector, Session(), 'https://example.invalid', stop,
                      wait=lambda _: stop.set())
        kinds = [row[0] for row in log.db.execute('SELECT kind FROM observations ORDER BY id')]
        assert expected in kinds
        assert kinds[-1] == 'collector_stopped'
        if mode == 'publish':
            assert 'sse_eof' not in kinds and 'sse_transport_error' not in kinds
        assert 'private' not in repr(kinds)


def test_cli_opens_and_closes_opt_in_ledger(tmp_path, monkeypatch):
    monkeypatch.setenv('PIPELINE_MODE', 'LIVE')
    path = tmp_path / 'observations.sqlite'

    class Producer:
        def __init__(self, **kwargs):
            pass
        def flush(self, **kwargs):
            pass
        def close(self, **kwargs):
            pass

    monkeypatch.setattr(entrypoint, 'KafkaProducer', Producer)
    monkeypatch.setattr(entrypoint, 'run_collector', lambda collector, *args: collector.observations.observe('sse_connected'))
    assert entrypoint.main(['--live-observations', str(path)]) == 0
    with sqlite3.connect(path) as db:
        assert db.execute('SELECT kind FROM observations ORDER BY id').fetchall() == [('start',), ('sse_connected',)]


def test_epoch_snapshot_reads_ack_telemetry_without_claiming_liveness(tmp_path):
    from ingestion.collector.app.history_live_observations import read_epoch_snapshot

    path = tmp_path / 'telemetry.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        result = read_epoch_snapshot(path, **IDENTITY)
    assert result == {'epoch': epoch, 'signals': [], 'liveness_proven': False}


def test_epoch_snapshot_rejects_damaged_ack_ledger_and_wrong_identity(tmp_path):
    from ingestion.collector.app.history_live_observations import read_epoch_snapshot

    path = tmp_path / 'telemetry.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True):
        with pytest.raises(CheckpointError):
            read_epoch_snapshot(path, **{**IDENTITY, 'run_id': 'wrong'})
    with sqlite3.connect(path) as db:
        db.execute('DROP TABLE ack_prefix')
    with pytest.raises(CheckpointError):
        read_epoch_snapshot(path, **IDENTITY)


def test_read_ack_snapshot_reports_latest_current_epoch(tmp_path):
    from types import SimpleNamespace

    from ingestion.collector.app.history_live_observations import read_ack_snapshot

    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        log.observe('sse_connected')
        for i in range(3):
            log.record_ack_prefix(epoch, f'{i:032x}', '2026-11-30T08:00:00+00:00', None,
                                  SimpleNamespace(topic=IDENTITY['topic'], partition=i, offset=10+i))
        snapshot = read_ack_snapshot(path, **IDENTITY)
        assert snapshot['epoch'] == epoch
        assert snapshot['offsets'] == {0: 11, 1: 12, 2: 13}
        assert snapshot['connected_at'] is not None
        assert snapshot['liveness_proven'] is False
        log.close_epoch(epoch)
        assert read_ack_snapshot(path, **IDENTITY)['offsets'] is None


def test_historical_ack_reader_finds_only_unambiguous_closed_connection(tmp_path):
    from ingestion.collector.app.history_live_observations import read_historical_ack_snapshot

    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        with log.db:
            log.db.execute('DELETE FROM observations')
            log.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
                ('sse_connected', '2026-11-30T08:00:00+00:00'),
                ('sse_transport_error', '2026-11-30T08:10:00+00:00'),
                ('sse_connected', '2026-11-30T08:11:00+00:00'),
            ])
            log.db.execute('INSERT INTO ack_prefix VALUES(?,?,?,?,?,?)',
                           ('a' * 32, 'b' * 32, '2026-11-30T08:09:59+00:00',
                            '2026-11-30T08:09:59.1+00:00', None, '{"0":11,"1":12,"2":13}'))
        snapshot = read_historical_ack_snapshot(path, after='2026-11-30T08:01:00+00:00', **IDENTITY)
        assert snapshot['epoch'] == 'a' * 32
        assert snapshot['connected_at'] == '2026-11-30T08:00:00+00:00'
        assert snapshot['marker_at'] == '2026-11-30T08:09:59+00:00'
        assert snapshot['offsets'] == {0: 11, 1: 12, 2: 13}
        assert snapshot['liveness_proven'] is False
        at_marker = read_historical_ack_snapshot(path, after='2026-11-30T08:09:59+00:00', **IDENTITY)
        assert at_marker['disconnect_at'] == '2026-11-30T08:10:00+00:00'
        assert at_marker['disconnect_kind'] == 'sse_transport_error'
        assert at_marker['clean_reconnect'] is True
        with log.db:
            log.db.execute("UPDATE observations SET kind='kafka_publish_failed' WHERE kind='sse_connected' "
                           "AND observed_at='2026-11-30T08:11:00+00:00'")
            log.db.execute('INSERT INTO observations(kind,observed_at) VALUES(?,?)',
                           ('sse_connected', '2026-11-30T08:12:00+00:00'))
        assert not read_historical_ack_snapshot(path, after='2026-11-30T08:09:59+00:00', **IDENTITY)[
            'clean_reconnect']
        with log.db:
            log.db.execute('INSERT INTO ack_prefix VALUES(?,?,?,?,?,?)',
                           ('c' * 32, 'd' * 32, '2026-11-30T08:05:00+00:00',
                            '2026-11-30T08:05:00.1+00:00', None, '{"0":11,"1":12,"2":13}'))
        with pytest.raises(CheckpointError):
            read_historical_ack_snapshot(path, after='2026-11-30T08:01:00+00:00', **IDENTITY)


@pytest.mark.parametrize(('second_marker', 'accepted'), [
    ('2026-11-30T08:05:00.376135+00:00', True),
    ('2026-11-30T08:05:00.000000+00:00', False),
    ('2026-11-30T08:04:59.999999+00:00', False),
])
def test_historical_ack_clock_reversal_never_crosses_revision_second(tmp_path, second_marker, accepted):
    from ingestion.collector.app.history_live_observations import read_historical_ack_snapshot

    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        with log.db:
            log.db.execute('DELETE FROM observations')
            log.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
                ('sse_connected', '2026-11-30T08:00:00+00:00'),
                ('sse_transport_error', '2026-11-30T08:10:00+00:00'),
                ('sse_connected', '2026-11-30T08:11:00+00:00'),
            ])
            rows = [('a' * 32, 'b' * 32, '2026-11-30T08:05:00.377008+00:00',
                     '2026-11-30T08:05:00.400000+00:00', None, '{"0":10}'),
                    ('a' * 32, 'c' * 32, second_marker,
                     '2026-11-30T08:05:00.420000+00:00', None, '{"0":11}'),
                    ('a' * 32, 'd' * 32, '2026-11-30T08:09:00+00:00',
                     '2026-11-30T08:09:00.100000+00:00', None, '{"0":12}')]
            log.db.executemany('INSERT INTO ack_prefix VALUES(?,?,?,?,?,?)', rows)
        if not accepted:
            with pytest.raises(CheckpointError):
                read_historical_ack_snapshot(path, after='2026-11-30T08:01:00+00:00', **IDENTITY)
        else:
            result = read_historical_ack_snapshot(path, after='2026-11-30T08:01:00+00:00', **IDENTITY)
            assert result['marker_at'] == '2026-11-30T08:09:00+00:00'
            assert result['offsets'] == {0: 12}


def test_read_ack_snapshot_rejects_wrong_identity_and_corrupt_vector(tmp_path):
    from types import SimpleNamespace

    from ingestion.collector.app.history_live_observations import read_ack_snapshot

    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        log.record_ack_prefix(epoch, 'a' * 32, '2026-11-30T08:00:00+00:00', None,
                              SimpleNamespace(topic=IDENTITY['topic'], partition=0, offset=10))
        with pytest.raises(CheckpointError):
            read_ack_snapshot(path, **{**IDENTITY, 'run_id': 'wrong'})
        log.db.execute("UPDATE ack_prefix SET vector='{\"0\":true}'")
        log.db.commit()
        with pytest.raises(CheckpointError):
            read_ack_snapshot(path, **IDENTITY)


def test_read_gap_snapshot_reports_closed_observed_disconnect(tmp_path):
    from ingestion.collector.app.history_live_observations import read_gap_snapshot

    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        log.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
            ('sse_connected', '2026-11-30T08:00:00+00:00'),
            ('collector_stopped', '2026-11-30T08:01:00+00:00'),
            ('restart', '2026-11-30T08:01:02+00:00'),
            ('sse_connected', '2026-11-30T08:01:03+00:00'),
        ])
        log.db.commit()
        result = read_gap_snapshot(path, **IDENTITY)
    assert result['gap'] == {'cause': 'collector_stopped', 'start': '2026-11-30T08:01:00+00:00',
                             'end': '2026-11-30T08:01:03+00:00'}
    assert result['source_proven'] is False


def test_read_gap_snapshot_does_not_treat_kafka_failure_as_sse_gap(tmp_path):
    from ingestion.collector.app.history_live_observations import read_gap_snapshot

    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        log.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
            ('sse_connected', '2026-11-30T08:00:00+00:00'),
            ('kafka_publish_failed', '2026-11-30T08:01:00+00:00'),
            ('sse_connected', '2026-11-30T08:01:03+00:00'),
        ])
        log.db.commit()
        assert read_gap_snapshot(path, **IDENTITY)['gap'] is None


def test_read_gap_snapshot_keeps_open_disconnect_unresolved(tmp_path):
    from ingestion.collector.app.history_live_observations import read_gap_snapshot

    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        log.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
            ('sse_connected', '2026-11-30T08:00:00+00:00'),
            ('sse_eof', '2026-11-30T08:01:00+00:00'),
        ])
        log.db.commit()
        result = read_gap_snapshot(path, **IDENTITY)
        assert result['gap'] is None and result['gap_open'] is True
        with pytest.raises(CheckpointError):
            read_gap_snapshot(path, **{**IDENTITY, 'run_id': 'wrong'})


def test_read_gap_snapshot_selects_first_gap_after_frontier(tmp_path):
    from ingestion.collector.app.history_live_observations import read_gap_snapshot

    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        log.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
            ('sse_connected', '2026-11-30T08:00:00+00:00'),
            ('sse_eof', '2026-11-30T08:01:00+00:00'),
            ('sse_connected', '2026-11-30T08:02:00+00:00'),
            ('sse_eof', '2026-11-30T08:03:00+00:00'),
            ('sse_connected', '2026-11-30T08:04:00+00:00'),
        ])
        log.db.commit()
        first = read_gap_snapshot(path, **IDENTITY, after='2026-11-30T08:00:30+00:00')
        next_gap = read_gap_snapshot(path, **IDENTITY, after='2026-11-30T08:02:00+00:00')
        assert first['gap']['start'] == '2026-11-30T08:01:00+00:00'
        assert next_gap['gap']['start'] == '2026-11-30T08:03:00+00:00'


def test_observed_gap_snapshot_keeps_all_closed_and_open_sse_interruptions(tmp_path):
    from ingestion.collector.app.history_live_observations import read_observed_gaps

    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        with log.db:
            log.db.execute('DELETE FROM observations')
            log.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
                ('sse_connected', '2026-11-30T08:00:00+00:00'),
                ('sse_transport_error', '2026-11-30T08:01:00+00:00'),
                ('sse_connected', '2026-11-30T08:02:00+00:00'),
                ('kafka_publish_failed', '2026-11-30T08:03:00+00:00'),
                ('sse_connected', '2026-11-30T08:04:00+00:00'),
                ('sse_eof', '2026-11-30T08:05:00+00:00'),
            ])
        result = read_observed_gaps(path, **IDENTITY)
        assert result == {'gaps': [
            {'cause': 'sse_transport_error', 'start': '2026-11-30T08:01:00+00:00',
             'end': '2026-11-30T08:02:00+00:00'},
            {'cause': 'sse_eof', 'start': '2026-11-30T08:05:00+00:00', 'end': None},
        ], 'source_proven': False}
        with pytest.raises(CheckpointError):
            read_observed_gaps(path, **{**IDENTITY, 'run_id': 'wrong'})


def test_observed_gap_snapshot_rejects_nonmonotonic_log(tmp_path):
    from ingestion.collector.app.history_live_observations import read_observed_gaps

    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY, ack_telemetry=True) as log:
        with log.db:
            log.db.execute('DELETE FROM observations')
            log.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
                ('sse_connected', '2026-11-30T08:01:00+00:00'),
                ('sse_eof', '2026-11-30T08:00:00+00:00'),
            ])
        with pytest.raises(CheckpointError):
            read_observed_gaps(path, **IDENTITY)
