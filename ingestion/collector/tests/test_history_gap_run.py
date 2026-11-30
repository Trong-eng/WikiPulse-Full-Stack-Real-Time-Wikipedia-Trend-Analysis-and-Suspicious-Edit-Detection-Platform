import json
from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app import history_gap_run as runner
from ingestion.collector.app.history_bridge import BridgeError, _lock_writer
from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_continuity_v2_recentchanges import SourceRetry
from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter


def test_separate_gap_worker_waits_for_kafka_then_repairs(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'canonical.sqlite'
    start = datetime.now(timezone.utc) - timedelta(minutes=2)
    end = start + timedelta(minutes=1)
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', start - timedelta(days=1), start, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: {
        'epoch': 'a' * 32, 'offsets': {0: 11}, 'connected_at': end.isoformat(),
        'marker_at': (end + timedelta(seconds=1)).isoformat()})
    monkeypatch.setattr(runner, 'docker_historical_ack_reader', lambda *args, **kwargs: None)
    monkeypatch.setattr(runner, 'docker_gap_reader', lambda *args, **kwargs: {
        'gap': {'cause': 'sse_transport_error', 'start': start.isoformat(), 'end': end.isoformat()},
        'gap_open': False, 'source_proven': False})
    calls = []

    class Page:
        def __init__(self, *args, **kwargs):
            pass
        def fetch(self, wiki, lower, upper, cursor):
            calls.append((lower, upper))
            return [], None

    monkeypatch.setattr(runner, 'RecentChangesPage', Page)
    args = ['--canonical', str(path), '--wiki', 'viwiki', '--topic', 'raw', '--partitions', '0',
            '--cluster-id', 'cluster', '--topic-id', 'topic']
    with ContinuityStore(path, shared_policy2=True) as kafka_store:
        kafka = MonotonicKafkaWriter.install(kafka_store, 'viwiki', topic='raw', partitions=(0,))
        assert runner.main(args) == 0
        assert json.loads(capsys.readouterr().out)['continuity'] == 'backlog'
        assert calls == []
        kafka.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=11)
        assert runner.main(args) == 0
        assert json.loads(capsys.readouterr().out)['continuity'] == 'repaired'
        assert len(calls) == 1
        assert kafka_store.frontier('viwiki')[1] == end


def test_second_gap_worker_is_excluded(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'canonical.sqlite'
    start = datetime.now(timezone.utc) - timedelta(minutes=2)
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', start - timedelta(days=1), start, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    args = ['--canonical', str(path), '--wiki', 'viwiki', '--topic', 'raw', '--partitions', '0',
            '--cluster-id', 'cluster', '--topic-id', 'topic']
    with _lock_writer(path.with_name(path.name + '.repair')):
        assert runner.main(args) == 1
    assert json.loads(capsys.readouterr().out)['status'] == 'error'


@pytest.mark.parametrize(('message', 'reason'), [
    ('collector observations unavailable', 'collector_observations_unavailable'),
    ('private payload or cursor', 'other'),
])
def test_gap_worker_failure_reports_safe_reason(tmp_path, monkeypatch, capsys, message, reason):
    path = tmp_path / 'canonical.sqlite'
    start = datetime.now(timezone.utc) - timedelta(minutes=2)
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', start - timedelta(days=1), start, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
    def fail(**kwargs):
        raise ValueError(message)
    monkeypatch.setattr(runner, 'inspect_identity', fail)
    assert runner.main(['--canonical', str(path), '--wiki', 'viwiki', '--topic', 'raw',
                        '--partitions', '0', '--cluster-id', 'cluster', '--topic-id', 'topic']) == 1
    result = json.loads(capsys.readouterr().out)
    assert result['reason'] == reason
    assert 'private payload or cursor' not in json.dumps(result)


def test_gap_worker_waits_when_collector_observation_unavailable(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'canonical.sqlite'
    start = datetime.now(timezone.utc) - timedelta(minutes=2)
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', start - timedelta(days=1), start, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: (
        _ for _ in ()).throw(ValueError('collector observations unavailable')))
    assert runner.main(['--canonical', str(path), '--wiki', 'viwiki', '--topic', 'raw',
                        '--partitions', '0', '--cluster-id', 'cluster', '--topic-id', 'topic']) == 0
    result = json.loads(capsys.readouterr().out)
    assert result['continuity'] == 'unknown'
    assert result['tx_before'] == result['tx_after'] == start.isoformat()


def test_gap_loop_resumes_after_collector_observation_recovers(tmp_path, monkeypatch, capsys):
    path = tmp_path / 'canonical.sqlite'
    start = datetime.now(timezone.utc) - timedelta(minutes=2)
    target = start + timedelta(seconds=1)
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', start - timedelta(days=1), start, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    calls = 0

    def ack(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ValueError('collector observations unavailable')
        return {'epoch': 'a' * 32, 'offsets': {0: 10},
                'connected_at': (start - timedelta(seconds=1)).isoformat(),
                'marker_at': target.isoformat()}

    waits = 0
    def sleep(_):
        nonlocal waits
        waits += 1
        if waits == 2:
            raise KeyboardInterrupt

    monkeypatch.setattr(runner, 'docker_ack_reader', ack)
    monkeypatch.setattr(runner.time, 'sleep', sleep)
    with pytest.raises(KeyboardInterrupt):
        runner.main(['--canonical', str(path), '--wiki', 'viwiki', '--topic', 'raw',
                     '--partitions', '0', '--cluster-id', 'cluster', '--topic-id', 'topic', '--loop'])
    results = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [row['continuity'] for row in results] == ['unknown', 'advanced']
    assert results[0]['tx_after'] == start.isoformat()
    assert results[1]['tx_after'] == target.isoformat()


@pytest.mark.parametrize(('gap_start_us', 'expected'), [(497900, 'repaired'), (1585000, 'wait')])
def test_historical_wait_allows_only_safe_observed_gap_repair(tmp_path, monkeypatch, capsys, gap_start_us, expected):
    path = tmp_path / 'canonical.sqlite'
    base = (datetime.now(timezone.utc) - timedelta(minutes=2)).replace(microsecond=0)
    frontier = base + timedelta(microseconds=333030)
    gap_start = base + timedelta(microseconds=gap_start_us)
    end = base + timedelta(seconds=3)
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', base - timedelta(days=1), frontier, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)
    current = {'epoch': 'b' * 32, 'offsets': {0: 10}, 'connected_at': end.isoformat(),
               'marker_at': (end + timedelta(seconds=1)).isoformat()}
    historical = {'epoch': 'a' * 32, 'offsets': {0: 10}, 'connected_at': base.isoformat(),
                  'marker_at': frontier.isoformat(), 'clean_reconnect': False}
    gap = {'gap': {'cause': 'collector_stopped', 'start': gap_start.isoformat(),
                   'end': end.isoformat()}, 'gap_open': False, 'source_proven': False}
    monkeypatch.setattr(runner, 'docker_ack_reader', lambda *args, **kwargs: current)
    monkeypatch.setattr(runner, 'docker_historical_ack_reader', lambda *args, **kwargs: historical)
    monkeypatch.setattr(runner, 'docker_gap_reader', lambda *args, **kwargs: gap)
    calls = []

    class Page:
        def __init__(self, *args, **kwargs):
            pass
        def fetch(self, wiki, lower, upper, cursor):
            calls.append((lower, upper))
            assert ((lower + 999_999) // 1_000_000) * 1_000_000 >= int(gap_start.timestamp() * 1_000_000)
            return [], None

    monkeypatch.setattr(runner, 'RecentChangesPage', Page)
    assert runner.main(['--canonical', str(path), '--wiki', 'viwiki', '--topic', 'raw',
                        '--partitions', '0', '--cluster-id', 'cluster', '--topic-id', 'topic']) == 0
    assert json.loads(capsys.readouterr().out)['continuity'] == expected
    assert len(calls) == (1 if expected == 'repaired' else 0)
    with ContinuityStore(path, readonly=True) as store:
        assert store.frontier('viwiki')[1] == (end if expected == 'repaired' else frontier)


@pytest.mark.parametrize(('exception', 'reason'), [
    (BridgeError('shared API cooldown active', retry_after=2), 'cooldown'),
    (BridgeError('bridge database is in use by another writer'), 'lock_busy'),
    (BridgeError('source error', retry_after=2), 'source_backoff'),
    (SourceRetry('source temporarily unavailable'), 'source_unavailable'),
])
def test_retry_log_identifies_safe_reason(tmp_path, monkeypatch, capsys, exception, reason):
    path = tmp_path / 'canonical.sqlite'
    start = datetime.now(timezone.utc) - timedelta(minutes=2)
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', start - timedelta(days=1), start, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))
    monkeypatch.setattr(runner, 'inspect_identity', lambda **kwargs: None)

    class Advance:
        def __init__(self, *args, **kwargs):
            pass
        def step(self, *, now):
            return 'unknown'

    class Repair:
        def __init__(self, *args, **kwargs):
            pass
        def step(self, *, now):
            raise exception

    monkeypatch.setattr(runner, 'LiveAdvanceWorker', Advance)
    monkeypatch.setattr(runner, 'GapRepairWorker', Repair)
    status = runner.main(['--canonical', str(path), '--wiki', 'viwiki', '--topic', 'raw',
                          '--partitions', '0', '--cluster-id', 'cluster', '--topic-id', 'topic'])
    assert status == 0
    output = json.loads(capsys.readouterr().out)
    assert output['continuity'] == 'retry' and output['retry_reason'] == reason
    assert output['tx_before'] == output['tx_after'] == start.isoformat()
