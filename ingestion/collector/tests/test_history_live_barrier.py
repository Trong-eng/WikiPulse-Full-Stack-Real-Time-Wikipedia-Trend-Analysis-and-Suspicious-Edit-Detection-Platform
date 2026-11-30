from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app.history_live_barrier import Barrier, eligible_frontier

BASE = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)


def barrier(**changes):
    values = dict(wiki='enwiki', source_id='source-a', epoch='epoch-1', topic='raw',
                  candidate_time=BASE + timedelta(minutes=1), offsets={0: 11, 1: 21})
    values.update(changes)
    return Barrier(**values)


def assess(candidate=None, **changes):
    values = dict(frontier=BASE, now=BASE + timedelta(minutes=2),
                  wiki='enwiki', source_id='source-a', epoch='epoch-1', topic='raw',
                  consumed_offsets={0: 11, 1: 21}, policy_accepted=True,
                  source_state='live', gap_open=False)
    values.update(changes)
    return eligible_frontier(candidate or barrier(), **values)


def test_progress_only_when_all_offsets_cover_the_barrier():
    assert assess() == (BASE + timedelta(minutes=1), 'offsets_covered')
    assert assess(consumed_offsets={0: 11, 1: 20}) == (BASE, 'backlog')
    assert assess(consumed_offsets={0: 12, 1: 21}) == (BASE + timedelta(minutes=1), 'offsets_covered')


@pytest.mark.parametrize('offsets', [{0: 11}, {0: 11, 1: 21, 2: 0}, {}])
def test_changed_or_missing_partition_never_advances(offsets):
    assert assess(consumed_offsets=offsets) == (BASE, 'unknown')


@pytest.mark.parametrize('changes', [dict(wiki='viwiki'), dict(source_id='other'),
                                     dict(epoch='epoch-2'), dict(topic='different')])
def test_wrong_source_or_epoch_never_advances(changes):
    assert assess(barrier(**changes)) == (BASE, 'unknown')


def test_policy_is_required_and_older_barrier_never_rewinds():
    assert assess(policy_accepted=False) == (BASE, 'unknown')
    assert assess(barrier(candidate_time=BASE - timedelta(minutes=1))) == (BASE, 'offsets_covered')


@pytest.mark.parametrize('state', ['sse_gap', 'kafka_backlog', 'unknown', 'unexpected', None])
def test_non_live_source_never_advances(state):
    assert assess(source_state=state) == (BASE, 'unknown')


def test_open_gap_never_advances_even_when_offsets_cover_barrier():
    assert assess(gap_open=True) == (BASE, 'unknown')


@pytest.mark.parametrize('value', [None, 0, 1, 'false'])
def test_gap_state_must_be_known_boolean(value):
    assert assess(gap_open=value) == (BASE, 'unknown')


def test_future_barrier_never_advances():
    assert assess(barrier(candidate_time=BASE + timedelta(days=1))) == (BASE, 'unknown')


@pytest.mark.parametrize('offsets', [{0: -1, 1: 21}, {0: True, 1: 21}, {'0': 11, 1: 21}])
def test_invalid_checkpoint_cannot_be_used(offsets):
    with pytest.raises(ValueError):
        assess(consumed_offsets=offsets)


def test_naive_and_non_utc_timestamps_are_rejected():
    with pytest.raises(ValueError):
        assess(barrier(candidate_time=BASE.replace(tzinfo=None)))
