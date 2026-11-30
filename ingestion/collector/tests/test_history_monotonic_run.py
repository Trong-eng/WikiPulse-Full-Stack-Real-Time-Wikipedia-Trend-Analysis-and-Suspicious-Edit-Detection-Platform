import json
from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app import history_monotonic_run as runner
from ingestion.collector.app.history_continuity import ContinuityStore


def test_one_backlog_batch_uses_durable_canonical_and_never_advances_tx(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'canonical.sqlite'
    base = datetime(2026, 11, 29, 17, tzinfo=timezone.utc)
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', base - timedelta(days=1), base, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: {'epoch': 'a' * 32, 'offsets': {0: 11}})

    class Consumer:
        def close(self):
            pass

    class Reader:
        def __init__(self, consumer, writer, topic, wiki):
            self.writer, self.topic = writer, topic
        def initialize(self):
            pass
        def poll_once(self, **kwargs):
            if self.writer.kafka_offset(self.topic, 0) == 11:
                return 0
            self.writer.apply_kafka([], topic=self.topic, partition=0, start_offset=10, end_offset=11)
            return 1

    monkeypatch.setattr(runner, 'create_consumer', lambda *args, **kwargs: Consumer())
    monkeypatch.setattr(runner, 'KafkaContinuityConsumer', Reader)
    status = runner.main(['--canonical', str(path), '--wiki', 'enwiki', '--topic', 'raw',
                          '--partitions', '0', '--cluster-id', 'cluster', '--topic-id', 'topic'])
    assert status == 0
    result = json.loads(capsys.readouterr().out)
    assert result['status'] == 'processed' and result['records'] == 1
    with ContinuityStore(path, readonly=True) as store:
        assert store.frontier('enwiki')[1] == base
        assert store.kafka_offset('raw', 0) == 11


def test_runner_never_creates_missing_canonical(tmp_path):
    path = tmp_path / 'missing.sqlite'
    status = runner.main(['--canonical', str(path), '--wiki', 'enwiki', '--topic', 'raw',
                          '--partitions', '0', '--cluster-id', 'cluster', '--topic-id', 'topic'])
    assert status != 0 and not path.exists()


def test_shared_kafka_runner_can_process_with_separate_store_open(tmp_path, monkeypatch, capsys):
    from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter

    path = tmp_path / 'canonical.sqlite'
    base = datetime(2026, 11, 29, 17, tzinfo=timezone.utc)
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', base - timedelta(days=1), base, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: {'epoch': 'a' * 32, 'offsets': {0: 11}})

    class Consumer:
        def close(self):
            pass
    class Reader:
        def __init__(self, consumer, writer, topic, wiki):
            self.writer, self.topic = writer, topic
        def initialize(self):
            pass
        def poll_once(self, **kwargs):
            if self.writer.kafka_offset(self.topic, 0) == 11:
                return 0
            self.writer.apply_kafka([], topic=self.topic, partition=0, start_offset=10, end_offset=11)
            return 1

    monkeypatch.setattr(runner, 'create_consumer', lambda *args, **kwargs: Consumer())
    monkeypatch.setattr(runner, 'KafkaContinuityConsumer', Reader)
    args = ['--canonical', str(path), '--wiki', 'enwiki', '--topic', 'raw', '--partitions', '0',
            '--cluster-id', 'cluster', '--topic-id', 'topic', '--shared-policy2']
    with ContinuityStore(path, shared_policy2=True) as other:
        assert runner.main(args) == 0
        assert json.loads(capsys.readouterr().out)['records'] == 1
        assert other.kafka_offset('raw', 0) == 11
        assert other.frontier('enwiki')[1] == base


def test_loop_waits_after_catching_up_without_advancing_tx(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'canonical.sqlite'
    base = datetime(2026, 11, 29, 17, tzinfo=timezone.utc)
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', base - timedelta(days=1), base, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: {'epoch': 'a' * 32, 'offsets': {0: 10}})

    class Consumer:
        def close(self):
            pass

    class Reader:
        def __init__(self, *args):
            pass
        def initialize(self):
            pass
    monkeypatch.setattr(runner, 'create_consumer', lambda *args, **kwargs: Consumer())
    monkeypatch.setattr(runner, 'KafkaContinuityConsumer', Reader)
    sleeps = []

    def stop(seconds):
        sleeps.append(seconds)
        raise KeyboardInterrupt

    monkeypatch.setattr(runner.time, 'sleep', stop)
    try:
        runner.main(['--canonical', str(path), '--wiki', 'enwiki', '--topic', 'raw', '--partitions', '0',
                     '--cluster-id', 'cluster', '--topic-id', 'topic', '--loop', '--poll-seconds', '2'])
    except KeyboardInterrupt:
        pass
    assert sleeps == [2]
    assert json.loads(capsys.readouterr().out)['status'] == 'caught_up'
    with ContinuityStore(path, readonly=True) as store:
        assert store.frontier('enwiki')[1] == base


def test_loop_logs_current_frontier_at_start_of_each_batch(tmp_path, monkeypatch, capsys):
    from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter

    path = tmp_path / 'canonical.sqlite'
    base = datetime(2026, 11, 29, 17, tzinfo=timezone.utc)
    advanced = base + timedelta(minutes=1)
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', base - timedelta(days=1), base, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: {
        'epoch': 'a' * 32, 'offsets': {0: 10}})

    class Consumer:
        def close(self):
            pass

    class Reader:
        def __init__(self, *args):
            pass
        def initialize(self):
            pass
        def poll_once(self, **kwargs):
            return 0

    monkeypatch.setattr(runner, 'create_consumer', lambda *args, **kwargs: Consumer())
    monkeypatch.setattr(runner, 'KafkaContinuityConsumer', Reader)
    sleeps = []

    def advance_then_stop(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 1:
            with ContinuityStore(path, shared_policy2=True) as other:
                with other._transaction():
                    other.db.execute('UPDATE state SET tx=? WHERE wiki=?', (advanced.timestamp(), 'enwiki'))
        else:
            raise KeyboardInterrupt

    monkeypatch.setattr(runner.time, 'sleep', advance_then_stop)
    with pytest.raises(KeyboardInterrupt):
        runner.main(['--canonical', str(path), '--wiki', 'enwiki', '--topic', 'raw', '--partitions', '0',
                     '--cluster-id', 'cluster', '--topic-id', 'topic', '--loop', '--shared-policy2'])
    logs = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert len(logs) == 2
    assert logs[0]['tx_before'] == base.isoformat()
    assert logs[1]['tx_before'] == advanced.isoformat()
    assert logs[1]['tx_after'] == advanced.isoformat()


def test_continuity_mode_checks_live_only_after_ack_prefix_is_processed(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'canonical.sqlite'
    base = datetime(2026, 11, 29, 17, tzinfo=timezone.utc)
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', base - timedelta(days=1), base, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: {'epoch': 'a' * 32, 'offsets': {0: 10}})

    class Consumer:
        def close(self):
            pass

    class Reader:
        def __init__(self, *args):
            pass
        def initialize(self):
            pass

    class Advance:
        def __init__(self, *args, **kwargs):
            pass
        def step(self, *, now):
            return 'advanced'

    monkeypatch.setattr(runner, 'create_consumer', lambda *args, **kwargs: Consumer())
    monkeypatch.setattr(runner, 'KafkaContinuityConsumer', Reader)
    monkeypatch.setattr(runner, 'LiveAdvanceWorker', Advance)
    status = runner.main(['--canonical', str(path), '--wiki', 'enwiki', '--topic', 'raw', '--partitions', '0',
                          '--cluster-id', 'cluster', '--topic-id', 'topic', '--enable-continuity'])
    assert status == 0
    result = json.loads(capsys.readouterr().out)
    assert result['status'] == 'caught_up' and result['continuity'] == 'advanced'


def test_runner_advances_using_closed_epoch_before_later_gap(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'canonical.sqlite'
    base = datetime.now(timezone.utc) - timedelta(minutes=4)
    marker = base + timedelta(minutes=1)
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', base - timedelta(days=1), base, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: {
        'epoch': 'a' * 32, 'offsets': {0: 10}, 'connected_at': (base + timedelta(minutes=2)).isoformat(),
        'marker_at': (base + timedelta(minutes=3)).isoformat()})
    monkeypatch.setattr(runner, 'docker_historical_ack_reader', lambda *args, **kwargs: {
        'epoch': 'b' * 32, 'offsets': {0: 10}, 'connected_at': (base - timedelta(minutes=1)).isoformat(),
        'marker_at': marker.isoformat()})
    monkeypatch.setattr(runner, 'docker_gap_reader', lambda *args, **kwargs: pytest.fail('no gap needed yet'))

    class Consumer:
        def close(self):
            pass
    class Reader:
        def __init__(self, *args):
            pass
        def initialize(self):
            pass

    monkeypatch.setattr(runner, 'create_consumer', lambda *args, **kwargs: Consumer())
    monkeypatch.setattr(runner, 'KafkaContinuityConsumer', Reader)
    args = ['--canonical', str(path), '--wiki', 'enwiki', '--topic', 'raw', '--partitions', '0',
            '--cluster-id', 'cluster', '--topic-id', 'topic', '--enable-continuity']
    assert runner.main(args) == 0
    assert json.loads(capsys.readouterr().out)['continuity'] == 'advanced'
    with ContinuityStore(path, readonly=True) as store:
        assert store.frontier('enwiki')[1] == marker


def test_runner_prioritizes_authorized_gap_over_live_advance(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'canonical.sqlite'
    base = datetime.now(timezone.utc) - timedelta(minutes=2)
    end = base + timedelta(minutes=1)
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', base - timedelta(days=1), base, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: {'epoch': 'a' * 32, 'offsets': {0: 10}})

    class Consumer:
        def close(self):
            pass

    class Reader:
        def __init__(self, *args):
            pass
        def initialize(self):
            pass

    class Advance:
        def __init__(self, *args, **kwargs):
            pass
        def step(self, *, now):
            raise AssertionError('authorized gap must be handled first')

    class Repair:
        def __init__(self, writer, page, *, gap_reader, **kwargs):
            self.gap_reader = gap_reader
        def step(self, *, now):
            assert self.gap_reader()['gap']['cause'] == 'operator_authorized_unknown'
            return 'wait'

    monkeypatch.setattr(runner, 'create_consumer', lambda *args, **kwargs: Consumer())
    monkeypatch.setattr(runner, 'KafkaContinuityConsumer', Reader)
    monkeypatch.setattr(runner, 'LiveAdvanceWorker', Advance)
    monkeypatch.setattr(runner, 'GapRepairWorker', Repair)
    args = ['--canonical', str(path), '--wiki', 'enwiki', '--topic', 'raw', '--partitions', '0',
            '--cluster-id', 'cluster', '--topic-id', 'topic', '--enable-continuity',
            '--authorize-gap-start', base.isoformat(), '--authorize-gap-end', end.isoformat()]
    assert runner.main(args) == 0
    assert json.loads(capsys.readouterr().out)['continuity'] == 'wait'
    with ContinuityStore(path, readonly=True) as store:
        assert store.frontier('enwiki')[1] == base
        assert store.db.execute('SELECT count(*) FROM policy2_operator_gap').fetchone() == (1,)


@pytest.mark.parametrize('source_error', ['cooldown', 'maxlag'])
def test_runner_retries_shared_api_cooldown_without_stopping(tmp_path, monkeypatch, capsys, source_error):
    from ingestion.collector.app.history_bridge import BridgeError
    from ingestion.collector.app.history_continuity_v2_recentchanges import SourceRetry

    path = tmp_path / 'canonical.sqlite'
    base = datetime.now(timezone.utc) - timedelta(minutes=2)
    end = base + timedelta(minutes=1)
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', base - timedelta(days=1), base, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: {'epoch': 'a' * 32, 'offsets': {0: 10}})

    class Consumer:
        def close(self):
            pass
    class Reader:
        def __init__(self, *args):
            pass
        def initialize(self):
            pass
    class Repair:
        def __init__(self, *args, **kwargs):
            pass
        def step(self, *, now):
            if source_error == 'maxlag':
                raise SourceRetry('source temporarily unavailable')
            raise BridgeError('shared API cooldown active', retry_after=2)

    monkeypatch.setattr(runner, 'create_consumer', lambda *args, **kwargs: Consumer())
    monkeypatch.setattr(runner, 'KafkaContinuityConsumer', Reader)
    monkeypatch.setattr(runner, 'GapRepairWorker', Repair)
    args = ['--canonical', str(path), '--wiki', 'enwiki', '--topic', 'raw', '--partitions', '0',
            '--cluster-id', 'cluster', '--topic-id', 'topic', '--enable-continuity',
            '--authorize-gap-start', base.isoformat(), '--authorize-gap-end', end.isoformat()]
    assert runner.main(args) == 0
    assert json.loads(capsys.readouterr().out)['continuity'] == 'retry'
    with ContinuityStore(path, readonly=True) as store:
        assert store.frontier('enwiki')[1] == base


def test_runner_applies_page_ids_with_same_canonical_writer(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'canonical.sqlite'
    base = datetime(2026, 11, 29, 17, tzinfo=timezone.utc)
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', base - timedelta(days=1), base, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: {'epoch': 'a' * 32, 'offsets': {0: 10}})

    class Consumer:
        def close(self):
            pass

    class Reader:
        def __init__(self, *args):
            pass
        def initialize(self):
            pass

    class Queue:
        def __init__(self, *args, **kwargs):
            pass
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass

    class PageWorker:
        def __init__(self, writer, queue):
            assert writer.store.path == path.resolve()
        def step(self, *, limit):
            return {'status': 'complete', 'applied': limit}

    monkeypatch.setattr(runner, 'create_consumer', lambda *args, **kwargs: Consumer())
    monkeypatch.setattr(runner, 'KafkaContinuityConsumer', Reader)
    monkeypatch.setattr(runner, 'LookupQueue', Queue)
    monkeypatch.setattr(runner, 'PageIdWorker', PageWorker)
    status = runner.main(['--canonical', str(path), '--wiki', 'viwiki', '--topic', 'raw', '--partitions', '0',
                          '--cluster-id', 'cluster', '--topic-id', 'topic', '--pageid-queue', str(tmp_path / 'q.sqlite'),
                          '--pageid-limit', '10'])
    assert status == 0
    assert json.loads(capsys.readouterr().out)['page_id'] == {'status': 'complete', 'applied': 10}
    with ContinuityStore(path, readonly=True) as store:
        assert store.frontier('viwiki')[1] == base
