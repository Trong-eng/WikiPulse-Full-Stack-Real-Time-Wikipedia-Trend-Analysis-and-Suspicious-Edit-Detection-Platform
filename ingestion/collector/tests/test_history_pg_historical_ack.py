"""Test import of the closed ACK at the Ohio continuity frontier."""

import json
from datetime import datetime, timedelta, timezone

from ingestion.collector.app.history_live_observations import LiveObservations, read_historical_ack_snapshot


def test_closed_epoch_reader_preserves_original_ack_identity(tmp_path):
    path = tmp_path / 'ledger.sqlite'
    source = dict(source='https://example.invalid/sse', broker='kafka:9092',
                  topic='wikipedia.recentchange.raw', run_id='test')
    now = datetime.now(timezone.utc)
    stamps = [(now - timedelta(seconds=n)).isoformat() for n in (15, 13, 10, 8, 5)]
    with LiveObservations(path, **source, ack_telemetry=True) as ledger:
        epoch = ledger.begin_epoch()
        with ledger.db:
            ledger.db.execute('DELETE FROM observations')
            ledger.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
                ('sse_connected', stamps[0]), ('sse_eof', stamps[3]), ('sse_connected', stamps[4]),
            ])
            ldap = ('b' * 32, stamps[1], stamps[2], json.dumps({'0': 10, '1': 12, '2': 14}))
            ledger.db.execute('INSERT INTO ack_prefix VALUES(?,?,?,?,NULL,?)', (epoch, *ldap))
            ack_id, = ledger.db.execute('SELECT rowid FROM ack_prefix').fetchone()
        receipt = read_historical_ack_snapshot(path, after=stamps[0], **source)
        assert receipt['ack_id'] == ack_id
        assert receipt['marker'] == 'b' * 32
        assert receipt['epoch'] == epoch
        assert receipt['offsets'] == {0: 10, 1: 12, 2: 14}
        assert receipt['identity'] == ledger.db.execute('SELECT value FROM identity').fetchone()[0]


def test_partition_recovery_requires_sustained_backlog_and_multiple_samples():
    from ingestion.collector.app.history_pg_kafka import KafkaPartitionStalls

    watch = KafkaPartitionStalls()
    assert watch.observe({0: (5, 5), 1: (6, 10)}, now=0) == {}
    assert watch.observe({0: (5, 5), 1: (6, 11)}, now=30) == {}
    assert set(watch.observe({0: (5, 5), 1: (6, 11)}, now=40)) == {1}


def test_partition_progress_or_catching_up_resets_only_that_partition():
    from ingestion.collector.app.history_pg_kafka import KafkaPartitionStalls

    watch = KafkaPartitionStalls()
    for now in (0, 10, 20):
        assert watch.observe({0: (5, 9), 1: (6, 10), 2: (7, 10)}, now=now) == {}
    assert set(watch.observe({0: (5, 9), 1: (7, 10), 2: (7, 7)}, now=30)) == {0}
    assert watch.observe({0: (9, 9), 1: (8, 10), 2: (7, 10)}, now=40) == {}
    assert watch.observe({0: (9, 9), 1: (9, 10), 2: (7, 10)}, now=50) == {}
    assert watch.observe({0: (9, 9), 1: (10, 10), 2: (7, 10)}, now=60) == {}
    assert set(watch.observe({0: (9, 9), 1: (10, 10), 2: (7, 10)}, now=70)) == {2}


def test_ohio_worker_logs_safe_checkpoint_stop_reason(monkeypatch, capsys):
    from contextlib import nullcontext

    from ingestion.collector.app import history_pg_eks_viwiki as runtime
    from ingestion.collector.app.history_pg_kafka import KafkaCheckpointSafetyError

    monkeypatch.setattr(runtime.sys, 'argv', ['worker', 'kafka'])
    monkeypatch.setenv('HISTORY_PG_DSN', 'synthetic-dsn')
    monkeypatch.setattr(runtime.psycopg, 'connect', lambda *args, **kwargs: nullcontext(None))
    monkeypatch.setattr(runtime, 'open_transferred_state', lambda *args, **kwargs: (None, None, True))
    monkeypatch.setattr(runtime, 'gap_recovery_since', lambda wiki: None)

    def stop(*args, **kwargs):
        raise KafkaCheckpointSafetyError('Kafka checkpoint outside retention')

    monkeypatch.setattr(runtime, 'kafka_loop', stop)
    assert runtime.main() == 1
    assert capsys.readouterr().err == 'viwiki kafka worker stopped: Kafka checkpoint outside retention\n'


def test_ohio_gap_verification_reads_the_original_sqlite_bounds(tmp_path, monkeypatch):
    from ingestion.collector.app import history_pg_eks_viwiki as runtime

    ledger_path = tmp_path / 'observations.sqlite'
    start = datetime(2026, 12, 4, 4, 25, 14, 102338, tzinfo=timezone.utc)
    reconnect = start + timedelta(seconds=1.406259)
    monkeypatch.setattr(runtime, 'LEDGER', ledger_path)
    with LiveObservations(ledger_path, **runtime.SOURCE, ack_telemetry=True) as ledger:
        with ledger.db:
            ledger.db.execute('DELETE FROM observations')
            ledger.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
                ('sse_connected', (start - timedelta(minutes=1)).isoformat()),
                ('sse_transport_error', start.isoformat()),
                ('sse_connected', reconnect.isoformat()),
            ])
        assert runtime.confirmed_collector_gap(start.timestamp(), reconnect.timestamp())
        assert not runtime.confirmed_collector_gap(start.timestamp() - 0.1, reconnect.timestamp())
        assert not runtime.confirmed_collector_gap(start.timestamp(), reconnect.timestamp() + 0.1)

