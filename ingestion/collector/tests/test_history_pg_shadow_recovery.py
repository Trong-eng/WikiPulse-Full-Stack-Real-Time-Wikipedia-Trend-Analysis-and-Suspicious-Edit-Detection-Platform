"""The persistent EKS recovery canary accepts only a dedicated local database."""

import pytest

from ingestion.collector.app.history_pg_shadow_recovery import configuration


def test_recovery_configuration_requires_explicit_shadow_scope():
    settings = configuration({'SHADOW_PHASE': 'seed', 'SHADOW_KAFKA_BOOTSTRAP': 'kafka:9092',
                              'SHADOW_CLUSTER_ID': '5L6g3nShT-eMCtK--X86sw',
                              'HISTORY_PG_DSN': 'postgresql://postgres@127.0.0.1:5432/wikipulse_shadow_test'})
    assert settings.phase == 'seed' and settings.directory == '/shadow'
    crash = configuration({'SHADOW_PHASE': 'crash', 'SHADOW_KAFKA_BOOTSTRAP': 'kafka:9092',
                           'SHADOW_CLUSTER_ID': '5L6g3nShT-eMCtK--X86sw',
                           'HISTORY_PG_DSN': 'postgresql://postgres@127.0.0.1:5432/wikipulse_shadow_test'})
    assert crash.phase == 'crash'
    gap = configuration({'SHADOW_PHASE': 'gap', 'SHADOW_KAFKA_BOOTSTRAP': 'kafka:9092',
                         'SHADOW_CLUSTER_ID': '5L6g3nShT-eMCtK--X86sw',
                         'HISTORY_PG_DSN': 'postgresql://postgres@127.0.0.1:5432/wikipulse_shadow_test'})
    assert gap.phase == 'gap'
    for phase in ('gap-seed', 'gap-resume'):
        env = {'SHADOW_PHASE': phase, 'SHADOW_KAFKA_BOOTSTRAP': 'kafka:9092',
               'SHADOW_CLUSTER_ID': '5L6g3nShT-eMCtK--X86sw',
               'HISTORY_PG_DSN': 'postgresql://postgres@127.0.0.1:5432/wikipulse_shadow_test'}
        assert configuration(env).phase == phase


@pytest.mark.parametrize('change', [
    {'SHADOW_PHASE': 'delete'},
    {'SHADOW_KAFKA_BOOTSTRAP': 'other:9092'},
    {'SHADOW_CLUSTER_ID': 'invalid'},
    {'HISTORY_PG_DSN': 'postgresql://postgres@other:5432/wikipulse_shadow_test'},
    {'HISTORY_PG_DSN': 'postgresql://postgres@127.0.0.1:5432/production'},
    {'HISTORY_PG_DSN': 'postgresql://postgres@127.0.0.1:5432/wikipulse_shadow_test?hostaddr=1.2.3.4'},
])
def test_recovery_configuration_refuses_unexpected_targets(change):
    env = {'SHADOW_PHASE': 'seed', 'SHADOW_KAFKA_BOOTSTRAP': 'kafka:9092',
           'SHADOW_CLUSTER_ID': '5L6g3nShT-eMCtK--X86sw',
           'HISTORY_PG_DSN': 'postgresql://postgres@127.0.0.1:5432/wikipulse_shadow_test'}
    env.update(change)
    with pytest.raises(ValueError):
        configuration(env)


def test_import_verifies_same_epoch_and_ack_not_behind(monkeypatch):
    from ingestion.collector.app import history_pg_monotonic, history_pg_shadow_recovery

    monkeypatch.setattr(history_pg_monotonic, 'MonotonicCoordinator', lambda db: db)
    monkeypatch.setattr(history_pg_monotonic, 'import_collector_ack', lambda *args, **kwargs: None)
    class Result:
        def __init__(self, row):
            self.row = row
        def fetchone(self):
            return self.row
    class Database:
        def __init__(self, row):
            self.row = row
        def execute(self, *args):
            return Result(self.row)
    snapshot = {'epoch': 'a' * 32, 'vector': {'0': 5}}
    history_pg_shadow_recovery._import_snapshot(Database(('observed', 'a' * 32, {'0': 6})), 'ledger', {}, snapshot)
    for row in [('unknown', 'a' * 32, {'0': 6}), ('observed', 'b' * 32, {'0': 6}),
                ('observed', 'a' * 32, {'0': 4}), None]:
        with pytest.raises(ValueError, match='import'):
            history_pg_shadow_recovery._import_snapshot(Database(row), 'ledger', {}, snapshot)


def test_observe_does_not_repeat_callback_when_callback_raises_checkpoint_error(monkeypatch):
    import kafka
    import requests

    from ingestion.collector.app import collector, history_live_observations
    from ingestion.collector.app import history_pg_shadow_recovery as recovery
    from ingestion.collector.app.checkpoint import CheckpointError

    class Session:
        def close(self):
            pass

    class Producer:
        def __init__(self, **kwargs):
            pass
        def close(self, timeout):
            pass

    class Ledger:
        def __init__(self, *args, **kwargs):
            pass
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass

    class Thread:
        def __init__(self, *args, **kwargs):
            pass
        def start(self):
            pass
        def join(self, timeout):
            pass
        def is_alive(self):
            return False

    monkeypatch.setattr(requests, 'Session', Session)
    monkeypatch.setattr(kafka, 'KafkaProducer', Producer)
    monkeypatch.setattr(history_live_observations, 'LiveObservations', Ledger)
    monkeypatch.setattr(history_live_observations, 'read_current_ack_snapshot', lambda *a, **k: {
        'status': 'observed', 'vector': {'0': 1}, 'epoch': 'a', 'gaps': [],
    })
    monkeypatch.setattr(collector, 'Collector', lambda *a, **k: None)
    monkeypatch.setattr(recovery.threading, 'Thread', Thread)
    clock = iter([0, 1, 36])
    monkeypatch.setattr(recovery.time, 'monotonic', lambda: next(clock))
    monkeypatch.setattr(recovery.time, 'sleep', lambda _: None)
    calls = []
    def callback(snapshot):
        calls.append(snapshot)
        raise CheckpointError('callback failure')

    config = recovery.Configuration('verify', 'kafka:9092', 'unused', 'unused')
    with pytest.raises(CheckpointError, match='callback failure'):
        recovery._observe(config, {'topic': 'canary'}, 'ledger', on_snapshot=callback)
    assert len(calls) == 1


def test_consume_stops_at_fixed_ack_and_fails_if_not_caught_up():
    from ingestion.collector.app.history_pg_shadow_recovery import _consume_to_ack

    class Store:
        offset = 0
        def checkpoints(self):
            return {0: self.offset}
    class Worker:
        def __init__(self, store, advance):
            self.store, self.advance, self.calls = store, advance, 0
        def initialize(self):
            pass
        def poll_once(self, **kwargs):
            self.calls += 1
            self.store.offset += self.advance
            return self.advance
    store = Store()
    worker = Worker(store, 1)
    assert _consume_to_ack(worker, store, 2, max_polls=4) == 2
    assert worker.calls == 2
    stuck = Store()
    with pytest.raises(ValueError, match='checkpoint'):
        _consume_to_ack(Worker(stuck, 0), stuck, 1, max_polls=2)


def test_select_gap_requires_settled_recent_closed_observation():
    from datetime import datetime, timedelta, timezone

    from ingestion.collector.app.history_pg_shadow_recovery import _select_recoverable_gap

    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    recent = {'start': now - timedelta(minutes=9), 'end': now - timedelta(minutes=3), 'cause': 'sse_eof'}
    selected = _select_recoverable_gap([recent], now=now)
    assert selected == (recent['start'], recent['start'] + timedelta(minutes=5), recent['end'])
    for gap in ({**recent, 'end': now - timedelta(seconds=30)},
                {**recent, 'start': now - timedelta(days=30)},
                {**recent, 'end': None}, {**recent, 'cause': 'unknown'}):
        with pytest.raises(ValueError, match='gap'):
            _select_recoverable_gap([gap], now=now)
