"""Proposed policy-v2 validation; no route or producer is connected."""
from copy import deepcopy

import pytest
from pydantic import ValidationError

from api.app.live_continuity_contract import LiveContinuityResponse, validate_snapshot


def sample():
    return {
        'wiki': 'enwiki', 'scope_start': '2026-01-01T00:00:00Z',
        'start': '2026-01-01T00:00:00Z', 'tx': '2026-01-02T00:00:00Z',
        'end': '2026-01-04T00:00:00Z', 'as_of': '2026-01-04T00:00:00Z',
        'policy_version': 2, 'generation': 2, 'stream_status': 'sse_gap',
        'segments': [
            {'start': '2026-01-01T00:00:00Z', 'end': '2026-01-02T00:00:00Z', 'status': 'full'},
            {'start': '2026-01-02T00:00:00Z', 'end': '2026-01-03T00:00:00Z', 'status': 'gap'},
            {'start': '2026-01-03T00:00:00Z', 'end': '2026-01-04T00:00:00Z', 'status': 'pending'},
        ],
        'period': 'day',
        'data': [
            {'interval_start': '2026-01-01T00:00:00Z', 'interval_end': '2026-01-02T00:00:00Z',
             'coverage': 'full', 'revision_count': 2, 'observed_revision_count': 2},
            {'interval_start': '2026-01-02T00:00:00Z', 'interval_end': '2026-01-03T00:00:00Z',
             'coverage': 'gap', 'revision_count': None, 'observed_revision_count': 1},
            {'interval_start': '2026-01-03T00:00:00Z', 'interval_end': '2026-01-04T00:00:00Z',
             'coverage': 'pending', 'revision_count': None, 'observed_revision_count': 0},
        ],
    }


def test_gap_and_pending_have_unknown_official_counts():
    assert LiveContinuityResponse.model_validate(sample()).data[1].revision_count is None


def test_backlog_empty_period_is_pending_not_gap_or_zero():
    payload = sample()
    payload['stream_status'] = 'kafka_backlog'
    payload['segments'][1]['status'] = 'pending'
    payload['data'][1]['coverage'] = 'pending'
    assert LiveContinuityResponse.model_validate(payload).data[1].revision_count is None


@pytest.mark.parametrize('change', [
    lambda p: p.update(policy_version=1),
    lambda p: p.update(stream_status='connected'),
    lambda p: p['data'][1].update(revision_count=0),
    lambda p: p['data'][0].update(revision_count=3),
    lambda p: p['segments'][0].update(end='2026-01-01T12:00:00Z'),
    lambda p: p['segments'][1].update(status='full'),
    lambda p: p['data'][1].update(coverage='data'),
    lambda p: p['data'][2].update(interval_start='2026-01-03T00:00:01Z'),
    lambda p: p.update(generation=True),
])
def test_rejects_inconsistent_or_wrong_policy(change):
    payload = deepcopy(sample())
    change(payload)
    with pytest.raises(ValidationError):
        LiveContinuityResponse.model_validate(payload)


def test_bucket_crossing_gap_is_gap_and_official_count_unknown():
    payload = sample()
    payload['period'] = 'month'
    payload['data'] = [{'interval_start': payload['start'], 'interval_end': payload['end'],
                        'coverage': 'gap', 'revision_count': None, 'observed_revision_count': 3}]
    assert LiveContinuityResponse.model_validate(payload).data[0].coverage == 'gap'


def test_repair_gap_can_be_read_but_unsafe_fence_or_conflict_cannot():
    assert validate_snapshot(sample(), unsafe_fence=False, conflict_count=0).stream_status == 'sse_gap'
    for fence, conflicts in [(True, 0), (False, 1), (False, True), ('no', 0)]:
        with pytest.raises(ValueError):
            validate_snapshot(sample(), unsafe_fence=fence, conflict_count=conflicts)


def test_float_policy_version_is_not_accepted():
    payload = sample()
    payload['policy_version'] = 2.0
    with pytest.raises(ValidationError):
        LiveContinuityResponse.model_validate(payload)


def test_week_buckets_cannot_be_split_into_days():
    payload = sample()
    payload['period'] = 'week'
    with pytest.raises(ValidationError):
        LiveContinuityResponse.model_validate(payload)


def test_month_buckets_cannot_be_split_into_days():
    payload = sample()
    payload['period'] = 'month'
    with pytest.raises(ValidationError):
        LiveContinuityResponse.model_validate(payload)


def test_data_segment_may_cross_bucket_with_no_observed_revisions():
    payload = sample()
    payload['segments'] = [payload['segments'][0],
                           {'start': '2026-01-02T00:00:00Z', 'end': '2026-01-04T00:00:00Z',
                            'status': 'data'}]
    payload['data'][1].update(coverage='data', observed_revision_count=0)
    payload['data'][2].update(coverage='data', observed_revision_count=1)
    response = LiveContinuityResponse.model_validate(payload)
    assert response.data[1].revision_count is None
    assert response.data[1].observed_revision_count == 0


def test_mixed_gap_bucket_may_have_observations():
    payload = sample()
    payload['period'] = 'month'
    payload['data'] = [{'interval_start': payload['start'], 'interval_end': payload['end'],
                        'coverage': 'gap', 'revision_count': None, 'observed_revision_count': 42}]
    assert LiveContinuityResponse.model_validate(payload).data[0].observed_revision_count == 42


def test_equivalent_offsets_are_normalized_to_utc():
    payload = sample()
    payload['start'] = '2026-01-01T07:00:00+07:00'
    payload['segments'][0]['start'] = payload['start']
    payload['data'][0]['interval_start'] = payload['start']
    response = LiveContinuityResponse.model_validate(payload)
    assert response.start.utcoffset().total_seconds() == 0
    assert response.segments[0].start.utcoffset().total_seconds() == 0
    assert response.data[0].interval_start.utcoffset().total_seconds() == 0


@pytest.mark.parametrize(('period', 'boundaries'), [
    ('day', ['2026-01-01T12:00:00Z', '2026-01-02T00:00:00Z', '2026-01-02T05:00:00Z']),
    ('week', ['2026-01-04T12:00:00Z', '2026-01-05T00:00:00Z', '2026-01-06T05:00:00Z']),
    ('month', ['2024-02-28T12:00:00Z', '2024-03-01T00:00:00Z', '2024-03-02T05:00:00Z']),
])
def test_utc_calendar_boundaries_allow_clipped_edges(period, boundaries):
    payload = sample()
    payload.update(scope_start=boundaries[0], start=boundaries[0], tx=boundaries[-1],
                   end=boundaries[-1], as_of=boundaries[-1], period=period)
    payload['segments'] = [{'start': boundaries[0], 'end': boundaries[-1], 'status': 'full'}]
    payload['data'] = [{'interval_start': left, 'interval_end': right, 'coverage': 'full',
                        'revision_count': 0, 'observed_revision_count': 0}
                       for left, right in zip(boundaries, boundaries[1:])]
    assert len(LiveContinuityResponse.model_validate(payload).data) == 2
