"""Synthetic connection epochs; never operates on LIVE."""
import subprocess
import sys
import threading

import pytest

from ingestion.collector.app import collector as module
from ingestion.collector.app.checkpoint import CheckpointError
from ingestion.collector.app.collector import Collector, run_collector
from ingestion.collector.app.history_live_observations import LiveObservations, read_epoch_snapshot

IDENTITY = {'source': 'https://example.invalid/events', 'broker': 'test:9092',
            'topic': 'synthetic', 'run_id': 'isolated'}


def test_stale_reader_cannot_close_new_epoch(tmp_path):
    path = tmp_path / 'observations.sqlite'
    with LiveObservations(path, **IDENTITY) as ledger:
        first = ledger.begin_epoch()
        second = ledger.begin_epoch()
        assert ledger.close_epoch_if_current(first) is False
        assert read_epoch_snapshot(path, **IDENTITY)['epoch'] == second
        assert ledger.close_epoch_if_current(second) is True
        assert ledger.close_epoch_if_current(second) is False


def test_epoch_close_failure_still_closes_response_and_records_checkpoint(tmp_path, monkeypatch):
    path = tmp_path / 'observations.sqlite'
    closed = threading.Event()
    class Response:
        status_code = 200
        def close(self):
            closed.set()
    class Session:
        def get(self, *args, **kwargs):
            return Response()
    class Checkpoint:
        cursor = None
        def __init__(self):
            self.kinds = []
        def observe(self, kind):
            self.kinds.append(kind)
        def check(self):
            pass
    monkeypatch.setattr(module, 'consume_connection', lambda *_: None)
    checkpoint = Checkpoint()
    with LiveObservations(path, **IDENTITY) as ledger:
        def fail(_):
            raise CheckpointError('private')
        ledger.close_epoch_if_current = fail
        with pytest.raises(CheckpointError):
            run_collector(Collector(object(), 'synthetic', checkpoint=checkpoint, observations=ledger),
                          Session(), IDENTITY['source'], threading.Event())
        assert closed.wait(2)
        assert checkpoint.kinds == ['connecting', 'connected', 'disconnected']


def test_collector_crash_leaves_liveness_unknown_and_restart_closes_epoch(tmp_path):
    path = tmp_path / 'observations.sqlite'
    code = """
import os, sys, threading
from ingestion.collector.app.collector import Collector, run_collector
from ingestion.collector.app.history_live_observations import LiveObservations
class Response:
    status_code = 200
    def iter_lines(self, **kwargs):
        os._exit(23)
    def close(self):
        pass
class Session:
    def get(self, *args, **kwargs):
        return Response()
ledger = LiveObservations(sys.argv[1], source='https://example.invalid/events',
                          broker='test:9092', topic='synthetic', run_id='isolated')
run_collector(Collector(object(), 'synthetic', observations=ledger), Session(),
              'https://example.invalid/events', threading.Event())
"""
    result = subprocess.run([sys.executable, '-c', code, str(path)], check=False)
    assert result.returncode == 23
    snapshot = read_epoch_snapshot(path, **IDENTITY)
    assert snapshot['epoch'] and snapshot['liveness_proven'] is False
    with LiveObservations(path, **IDENTITY):
        assert read_epoch_snapshot(path, **IDENTITY)['epoch'] is None


def test_each_connection_epoch_closes_before_reconnect(tmp_path):
    path = tmp_path / 'observations.sqlite'
    stop = threading.Event()
    snapshots = []
    class Response:
        status_code = 200
        def iter_lines(self, **kwargs):
            return iter([])
        def close(self):
            pass
    class Session:
        def get(self, *args, **kwargs):
            return Response()
    waits = iter([None, 'stop'])
    def wait(_):
        if next(waits) == 'stop':
            stop.set()
    with LiveObservations(path, **IDENTITY) as ledger:
        original = ledger.observe
        def observe(kind):
            original(kind)
            if kind in ('sse_connected', 'sse_eof'):
                snapshots.append((kind, read_epoch_snapshot(path, **IDENTITY)['epoch']))
        ledger.observe = observe
        run_collector(Collector(object(), 'synthetic', observations=ledger), Session(),
                      IDENTITY['source'], stop, wait=wait)
        assert [kind for kind, _ in snapshots] == ['sse_connected', 'sse_eof'] * 2
        first, second = snapshots[0][1], snapshots[2][1]
        assert first and second and first != second
        assert snapshots[1][1] is None and snapshots[3][1] is None
        assert read_epoch_snapshot(path, **IDENTITY)['epoch'] is None


def test_kafka_publish_failure_closes_epoch_but_is_not_sse_gap(tmp_path):
    path = tmp_path / 'observations.sqlite'
    stop, release = threading.Event(), threading.Event()
    snapshots = []
    class Response:
        status_code = 200
        def iter_lines(self, **kwargs):
            yield 'data: {}'
            yield ''
            release.wait(3)
        def close(self):
            release.set()
    class Session:
        def get(self, *args, **kwargs):
            return Response()
    class Producer:
        def send(self, *args, **kwargs):
            raise RuntimeError('private')
    with LiveObservations(path, **IDENTITY) as ledger:
        original = ledger.observe
        def observe(kind):
            original(kind)
            snapshots.append((kind, read_epoch_snapshot(path, **IDENTITY)['epoch']))
        ledger.observe = observe
        run_collector(Collector(Producer(), 'synthetic', observations=ledger), Session(),
                      IDENTITY['source'], stop, wait=lambda _: stop.set())
        assert next(epoch for kind, epoch in snapshots if kind == 'sse_connected')
        assert next(epoch for kind, epoch in snapshots if kind == 'kafka_publish_failed') is None
        assert all(kind not in ('sse_eof', 'sse_transport_error') for kind, _ in snapshots)


def test_old_reader_after_reconnect_cannot_end_new_epoch(tmp_path):
    path = tmp_path / 'observations.sqlite'
    stop, old_ready, old_release, old_done, new_connected, new_release = (
        threading.Event() for _ in range(6))
    errors = []
    class OldResponse:
        status_code = 200
        def iter_lines(self, **kwargs):
            try:
                yield 'data: {}'
                yield ''
                old_ready.set()
                assert old_release.wait(4)
                yield 'data: {}'
                yield ''
            finally:
                old_done.set()
        def close(self):
            pass
    class NewResponse:
        status_code = 200
        def iter_lines(self, **kwargs):
            new_release.wait(4)
            return iter([])
        def close(self):
            new_release.set()
    class Session:
        calls = 0
        def get(self, *args, **kwargs):
            self.calls += 1
            return OldResponse() if self.calls == 1 else NewResponse()
    class Producer:
        def send(self, *args, **kwargs):
            assert old_ready.wait(2)
            raise RuntimeError('private')
    with LiveObservations(path, **IDENTITY) as ledger:
        original = ledger.observe
        count = []
        def observe(kind):
            original(kind)
            if kind == 'sse_connected':
                count.append(1)
                if len(count) == 2:
                    new_connected.set()
        ledger.observe = observe
        def run():
            try:
                run_collector(Collector(Producer(), 'synthetic', observations=ledger), Session(),
                              IDENTITY['source'], stop, wait=lambda _: None)
            except BaseException as exc:
                errors.append(type(exc).__name__)
        thread = threading.Thread(target=run)
        thread.start()
        try:
            assert new_connected.wait(3)
            current = read_epoch_snapshot(path, **IDENTITY)['epoch']
            assert current
            old_release.set()
            assert old_done.wait(2)
            assert read_epoch_snapshot(path, **IDENTITY)['epoch'] == current
            assert ledger.db.execute("SELECT count(*) FROM observations WHERE kind='sse_eof'").fetchone() == (0,)
        finally:
            stop.set()
            old_release.set()
            new_release.set()
            thread.join(4)
        assert not thread.is_alive() and errors == []
        assert read_epoch_snapshot(path, **IDENTITY)['epoch'] is None
