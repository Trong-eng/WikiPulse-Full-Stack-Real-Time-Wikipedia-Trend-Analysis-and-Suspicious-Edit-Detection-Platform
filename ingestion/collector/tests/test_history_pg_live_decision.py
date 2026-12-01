"""No LIVE frontier proposal may skip backlog, unknown evidence, or an SSE gap."""

from datetime import datetime, timedelta, timezone

from ingestion.collector.app.history_pg_batch_commit import assess_live_advance

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
TX = NOW - timedelta(minutes=10)


def evidence(**overrides):
    value = {'status': 'observed', 'epoch': 'a' * 32,
             'connected_at': TX - timedelta(seconds=1), 'marker_at': NOW - timedelta(seconds=2),
             'recorded_at': NOW - timedelta(seconds=1), 'vector': {'0': 10, '1': 20}}
    value.update(overrides)
    return value


def assess(**overrides):
    args = dict(tx=TX, now=NOW, ack=evidence(), checkpoints={0: 10, 1: 20},
                gaps=[], gaps_complete=True, blocked=False, fence=None)
    args.update(overrides)
    return assess_live_advance(**args)


def test_proposal_is_limited_to_five_minutes_and_does_not_commit():
    result = assess()
    assert result.status == 'ready'
    assert result.target == TX + timedelta(minutes=5)
    assert result.commit_allowed is False


def test_kafka_backlog_waits_without_proposing_progress():
    result = assess(checkpoints={0: 9, 1: 20})
    assert result.status == 'backlog' and result.target is None


def test_observed_gap_limits_progress_and_gap_at_frontier_holds():
    start = TX + timedelta(minutes=2)
    result = assess(gaps=[(start, start + timedelta(minutes=1))])
    assert result.status == 'ready' and result.target == start
    result = assess(gaps=[(TX, None)])
    assert result.status == 'gap' and result.target is None


def test_recorded_gap_fence_ahead_can_limit_proposal_without_skipping():
    start = TX + timedelta(minutes=2)
    end = start + timedelta(minutes=1)
    result = assess(gaps=[(start, end)], fence=(TX, start, end))
    assert result.status == 'ready' and result.target == start
    assert assess(fence=(TX, start, end)).status == 'unknown'
    assert assess(gaps=[(start, None)], fence=(TX, start, end)).status == 'unknown'


def test_uncertain_stale_or_malformed_evidence_never_proposes_progress():
    cases = [
        {'gaps_complete': False}, {'blocked': True}, {'ack': evidence(status='unknown')},
        {'ack': evidence(connected_at=TX + timedelta(seconds=1))},
        {'ack': evidence(recorded_at=NOW - timedelta(minutes=3), marker_at=NOW - timedelta(minutes=4))},
        {'ack': evidence(recorded_at=NOW + timedelta(seconds=1))},
        {'ack': evidence(vector={'0': 10})}, {'checkpoints': {0: 10}},
        {'gaps': [(TX + timedelta(seconds=10), TX)]},
    ]
    for case in cases:
        result = assess(**case)
        assert result.status == 'unknown' and result.target is None
