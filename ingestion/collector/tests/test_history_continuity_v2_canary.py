"""Synthetic-only tests for the isolated canary runner."""
import pytest

from ingestion.collector.app.history_continuity_kafka import KafkaContinuityError
from ingestion.collector.app.history_continuity_v2_canary import run_canary
from ingestion.collector.tests.test_history_continuity_kafka import Consumer


class Response:
    status_code = 200
    headers = {}
    def raise_for_status(self):
        pass
    def json(self):
        return {'query': {'recentchanges': [{'type': 'edit', 'revid': 11, 'pageid': 12,
                                             'timestamp': '2026-11-29T17:17:36Z'}]}}


class Session:
    def get(self, *args, **kwargs):
        return Response()


def test_canary_uses_temp_store_and_reports_counts_only(tmp_path):
    broker = Consumer()
    broker.commit = lambda: pytest.fail('broker offset must not be committed')
    report = run_canary(session=Session(), consumer=broker, topic='raw', offsets={0: 10},
                        lock_path=tmp_path / 'lock', cluster='c' * 64, topic_id='d' * 64)
    assert report['source'] == {'edit': 1, 'new': 0, 'page_id_present': 1, 'page_id_missing': 0}
    assert report['fake_evidence'] is True
    assert report['live_or_coverage_proof'] is False
    assert report['temporary_store_deleted'] is True
    assert not hasattr(broker, 'committed')
    assert 'revision_id' not in str(report) and 'page_id\':' not in str(report)


def test_canary_rejects_missing_partition_offset_before_source_io(tmp_path):
    class NoSession:
        def get(self, *args, **kwargs):
            pytest.fail('no source request without pinned offsets')
    with pytest.raises(ValueError):
        run_canary(session=NoSession(), consumer=Consumer(), topic='raw', offsets={},
                   lock_path=tmp_path / 'lock', cluster='c' * 64, topic_id='d' * 64)


def test_canary_rejects_retention_mismatch_before_source_io(tmp_path):
    class NoSession:
        def get(self, *args, **kwargs):
            pytest.fail('no source request after Kafka retention mismatch')
    with pytest.raises(KafkaContinuityError, match='retention'):
        run_canary(session=NoSession(), consumer=Consumer(), topic='raw', offsets={0: 1},
                   lock_path=tmp_path / 'lock', cluster='c' * 64, topic_id='d' * 64)


@pytest.mark.parametrize('ipv4', [False, True])
def test_cli_forwards_opt_in_ipv4_loopback(monkeypatch, tmp_path, capsys, ipv4):
    import sys

    from ingestion.collector.app import history_continuity_v2_canary as canary

    class Broker:
        def close(self):
            pass
    class FakeSession:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
    calls = []
    monkeypatch.setattr(canary, 'create_consumer', lambda bootstrap, **options: calls.append((bootstrap, options)) or Broker())
    monkeypatch.setattr(canary.requests, 'Session', FakeSession)
    monkeypatch.setattr(canary, 'run_canary', lambda **kwargs: {'fake_evidence': True})
    args = ['canary', '--kafka-bootstrap', '127.0.0.1:39092', '--topic', 'raw',
            '--cluster-fingerprint', 'c' * 64, '--topic-fingerprint', 'd' * 64,
            '--offset', '0=10', '--api-lock', str(tmp_path / 'lock')]
    if ipv4:
        args.append('--kafka-ipv4-loopback')
    monkeypatch.setattr(sys, 'argv', args)
    canary.main()
    assert calls == [('127.0.0.1:39092', {'ipv4_loopback': ipv4})]
    assert 'fake_evidence' in capsys.readouterr().out


def test_canary_starts_at_actual_fractional_frontier():
    from ingestion.collector.app.history_continuity_v2_canary import END, START

    assert START == 1_795_972_654_736_317
    assert END == START + 60_000_000
