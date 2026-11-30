import threading

import pytest
import requests

from ingestion.collector.app import collector as module
from ingestion.collector.app import main as entrypoint
from ingestion.collector.app.checkpoint import Checkpoint, CheckpointError
from ingestion.collector.app.collector import (
    Collector,
    PermanentStreamError,
    PublishFailure,
    report_counters,
    run_collector,
)
from ingestion.collector.app.sse import SSEEvent, parse_sse

SOURCE = 'https://example.invalid/events'


class Future:
    def __init__(self, done=False, error=None):
        self.is_done = done
        self.exception = error


class Producer:
    def __init__(self, futures):
        self.futures = iter(futures)
        self.sent = 0

    def send(self, *args, **kwargs):
        self.sent += 1
        return next(self.futures)


@pytest.fixture
def checkpoint(tmp_path):
    state = Checkpoint(tmp_path / 'state.sqlite', source=SOURCE, broker='test:9092',
                       topic='synthetic', run_id='isolated')
    yield state
    state.close()


def test_durable_cursor_waits_for_contiguous_ack(checkpoint):
    first, second = Future(), Future(done=True)
    collector = Collector(Producer([first, second]), 'synthetic', checkpoint=checkpoint)
    collector.publish(SSEEvent('{}', 'first'))
    collector.publish(SSEEvent('{}', 'second'))
    collector.poll()
    collector.save_checkpoint(force=True)
    assert checkpoint.cursor is None
    first.is_done = True
    collector.poll()
    collector.save_checkpoint(force=True)
    assert checkpoint.cursor == 'second'
    assert collector.counters.published == 2


def test_failed_prefix_does_not_save_later_ack(checkpoint):
    checkpoint.save('safe')
    collector = Collector(Producer([Future(done=True, error=RuntimeError('private')),
                                    Future(done=True)]), 'synthetic', checkpoint=checkpoint)
    collector.publish(SSEEvent('{}', 'failed'))
    collector.publish(SSEEvent('{}', 'later'))
    with pytest.raises(PublishFailure):
        collector.poll()
    assert checkpoint.cursor == 'safe'


@pytest.mark.parametrize('cursor', [' synthetic', '\u2603'])
def test_unsendable_resume_cursor_is_fatal(checkpoint, cursor, caplog):
    checkpoint.save(cursor)
    collector = Collector(Producer([]), 'synthetic', checkpoint=checkpoint)

    class Session:
        def get(self, url, **kwargs):
            requests.Request('GET', url, headers=kwargs['headers']).prepare()
            kwargs['headers']['Last-Event-ID'].encode('latin-1')
            pytest.fail('Invalid header must not reach transport')

    with pytest.raises(PermanentStreamError):
        run_collector(collector, Session(), SOURCE, threading.Event(),
                      wait=lambda _: pytest.fail('Invalid header must not retry'))
    assert checkpoint.cursor == cursor
    assert cursor not in caplog.text


def test_recorder_startup_failure_releases_checkpoint(monkeypatch, tmp_path):
    monkeypatch.setenv('PIPELINE_MODE', 'LIVE')
    path = tmp_path / 'state.sqlite'
    opened = []

    def open_checkpoint(*args, **kwargs):
        state = Checkpoint(*args, **kwargs)
        opened.append(state)
        return state

    class StubProducer:
        def __init__(self, **kwargs):
            pass

        def close(self, **kwargs):
            raise RuntimeError('private failure')

    def fail_recorder(*args):
        raise entrypoint.RecordingError('private failure')

    monkeypatch.setattr(entrypoint, 'Checkpoint', open_checkpoint)
    monkeypatch.setattr(entrypoint, 'KafkaProducer', StubProducer)
    monkeypatch.setattr(entrypoint, 'Recorder', fail_recorder)
    assert entrypoint.main(['--checkpoint', str(path), '--record',
                            'artifacts/recordings/synthetic.jsonl']) == 2
    import sqlite3
    with pytest.raises(sqlite3.ProgrammingError):
        opened[0].connection.execute('SELECT 1')


def test_id_only_reset_is_ordered_behind_pending_data(checkpoint):
    checkpoint.save('old')
    future = Future()
    producer = Producer([future])
    collector = Collector(producer, 'synthetic', checkpoint=checkpoint)
    collector.publish(SSEEvent('{}', 'next'))
    collector.publish(SSEEvent(None, ''))
    collector.poll()
    collector.save_checkpoint(force=True)
    assert checkpoint.cursor == 'old'
    future.is_done = True
    collector.poll()
    collector.save_checkpoint(force=True)
    assert checkpoint.cursor == ''
    assert producer.sent == collector.counters.published == collector.counters.received == 1


def test_parser_opt_in_emits_id_only_frames_and_ignores_nul():
    assert list(parse_sse(['id: old', '', 'id:', '', 'id: bad\0id', '',
                           'data: {}', ''], include_id_changes=True)) == [
        SSEEvent(None, 'old'), SSEEvent(None, ''), SSEEvent('{}', '')]
    assert list(parse_sse(['id:', ''], initial_id='old')) == []


@pytest.mark.parametrize('cursor', ['opaque-token', ''])
def test_restart_uses_only_saved_nonempty_cursor(checkpoint, cursor):
    checkpoint.save(cursor)
    stop = threading.Event()
    headers = []

    class Session:
        def get(self, url, **kwargs):
            headers.append(kwargs['headers'])
            stop.set()
            return Response()

    run_collector(Collector(Producer([]), 'synthetic', checkpoint=checkpoint),
                  Session(), SOURCE, stop)
    assert headers[0].get('Last-Event-ID') == (cursor or None)


class Response:
    status_code = 200

    def iter_lines(self, **kwargs):
        return iter([])

    def close(self):
        pass


def test_checkpoint_failure_is_fatal_not_a_reconnect(checkpoint, monkeypatch, caplog):
    calls = []

    class Session:
        def get(self, *args, **kwargs):
            calls.append(1)
            return Response()

    def fail(*args):
        raise CheckpointError('state write failed')

    monkeypatch.setattr(module, 'consume_connection', fail)
    with pytest.raises(CheckpointError):
        run_collector(Collector(Producer([]), 'synthetic', checkpoint=checkpoint),
                      Session(), SOURCE, threading.Event(), wait=lambda _: None)
    assert len(calls) == 1
    assert 'collector_connection_failed' not in caplog.text


def test_reporter_failure_requests_stop_and_latches_error(checkpoint):
    class Signal:
        def wait(self, seconds):
            assert seconds == 30
            return False

    stop = threading.Event()
    collector = Collector(Producer([]), 'synthetic', checkpoint=checkpoint)
    checkpoint.connection.close()
    report_counters(collector, Signal(), stop)
    assert stop.is_set()
    with pytest.raises(CheckpointError):
        collector.poll()


def test_source_rejection_preserves_cursor(checkpoint):
    checkpoint.save('saved-private-token')

    class Session:
        def get(self, *args, **kwargs):
            response = Response()
            response.status_code = 409
            return response

    with pytest.raises(PermanentStreamError):
        run_collector(Collector(Producer([]), 'synthetic', checkpoint=checkpoint),
                      Session(), SOURCE, threading.Event())
    assert checkpoint.cursor == 'saved-private-token'
    assert checkpoint.connection.execute(
        "SELECT count(*) FROM observations WHERE kind='source_rejected'").fetchone() == (1,)


def test_invalid_checkpoint_stops_before_kafka(tmp_path, monkeypatch, caplog):
    path = tmp_path / 'state.sqlite'
    path.write_bytes(b'invalid-private-state')
    monkeypatch.setenv('PIPELINE_MODE', 'LIVE')

    def forbidden(**kwargs):
        pytest.fail('Invalid checkpoint must fail before Kafka startup')

    monkeypatch.setattr(entrypoint, 'KafkaProducer', forbidden)
    assert entrypoint.main(['--checkpoint', str(path)]) == 2
    assert path.read_bytes() == b'invalid-private-state'
    assert 'invalid-private-state' not in caplog.text


def test_no_flag_does_not_create_checkpoint(monkeypatch):
    monkeypatch.setenv('PIPELINE_MODE', 'LIVE')

    class StubProducer:
        def __init__(self, **kwargs):
            pass

        def flush(self, **kwargs):
            pass

        def close(self, **kwargs):
            pass

    monkeypatch.setattr(entrypoint, 'KafkaProducer', StubProducer)
    monkeypatch.setattr(entrypoint, 'run_collector', lambda *args: None)
    monkeypatch.setattr(entrypoint, 'Checkpoint', lambda *args, **kwargs: pytest.fail('No flag'))
    assert entrypoint.main() == 0


@pytest.mark.parametrize(('message', 'reason'), [
    ('source observation failed', 'source_observation_failed'),
    ('acknowledgement telemetry unavailable', 'ack_telemetry_unavailable'),
    ('private cursor or payload', 'other'),
])
def test_checkpoint_failure_logs_only_safe_reason(monkeypatch, caplog, message, reason):
    monkeypatch.setenv('PIPELINE_MODE', 'LIVE')
    monkeypatch.setattr(entrypoint, 'configure_logging', lambda *args: None)

    class StubProducer:
        def __init__(self, **kwargs):
            pass

        def flush(self, **kwargs):
            pass

        def close(self, **kwargs):
            pass

    def fail(*args):
        raise CheckpointError(message)

    monkeypatch.setattr(entrypoint, 'KafkaProducer', StubProducer)
    monkeypatch.setattr(entrypoint, 'run_collector', fail)
    assert entrypoint.main() == 1
    assert f'checkpoint_failed reason={reason}' in caplog.text
    assert 'private cursor or payload' not in caplog.text
