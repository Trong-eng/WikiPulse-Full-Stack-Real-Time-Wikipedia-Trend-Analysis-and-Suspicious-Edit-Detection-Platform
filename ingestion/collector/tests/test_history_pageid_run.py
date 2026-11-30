import json
from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app import history_pageid_run as runner
from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter


def test_pageid_worker_runs_independently_with_shared_canonical(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'canonical.sqlite'
    now = datetime.now(timezone.utc)
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', now - timedelta(days=1), now, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))

    class Queue:
        def __init__(self, *args, **kwargs):
            pass
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
    class PageWorker:
        def __init__(self, writer, queue):
            self.writer = writer
        def step(self, *, limit):
            return {'status': 'complete', 'applied': limit}

    monkeypatch.setattr(runner, 'LookupQueue', Queue)
    monkeypatch.setattr(runner, 'PageIdWorker', PageWorker)
    args = ['--canonical', str(path), '--wiki', 'viwiki', '--topic', 'raw', '--partitions', '0',
            '--queue', str(tmp_path / 'queue.sqlite')]
    with ContinuityStore(path, shared_policy2=True) as kafka_store:
        assert runner.main(args) == 0
        assert json.loads(capsys.readouterr().out)['page_id']['applied'] == 50
        assert kafka_store.frontier('viwiki')[1] == now


def test_pageid_worker_retries_busy_shared_source_without_waiting_full_interval(tmp_path, monkeypatch):
    path = tmp_path / 'canonical.sqlite'
    now = datetime.now(timezone.utc)
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', now - timedelta(days=1), now, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))
    class Queue:
        def __init__(self, *args, **kwargs):
            pass
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
    class PageWorker:
        def __init__(self, *args):
            pass
        def step(self, *, limit):
            return {'status': 'retry', 'applied': 0}
    monkeypatch.setattr(runner, 'LookupQueue', Queue)
    monkeypatch.setattr(runner, 'PageIdWorker', PageWorker)
    sleeps = []
    def stop(seconds):
        sleeps.append(seconds)
        raise KeyboardInterrupt
    monkeypatch.setattr(runner.time, 'sleep', stop)
    args = ['--canonical', str(path), '--wiki', 'viwiki', '--topic', 'raw', '--partitions', '0',
            '--queue', str(tmp_path / 'queue.sqlite'), '--loop', '--poll-seconds', '30']
    with pytest.raises(KeyboardInterrupt):
        runner.main(args)
    assert sleeps == [1]
