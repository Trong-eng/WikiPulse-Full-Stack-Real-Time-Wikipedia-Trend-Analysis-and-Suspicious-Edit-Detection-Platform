from datetime import datetime, timezone

import pytest

from ingestion.collector.app.history_live_ack_barrier import PrefixAckTracker

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)


def tracker():
    return PrefixAckTracker(source_id='source', epoch='epoch', topic='raw',
                            baseline_offsets={0: 10, 1: 20})


def test_out_of_order_ack_cannot_advance_prefix_or_skip_partition():
    state = tracker()
    first = state.enqueue('cursor-1')
    second = state.enqueue('cursor-2')
    marker = state.mark(NOW)
    state.ack(second, topic='raw', partition=1, offset=20)
    assert state.resolve(marker) is None
    state.ack(first, topic='raw', partition=0, offset=10)
    result = state.resolve(marker)
    assert result.offsets == {0: 11, 1: 21}
    assert result.cursor == 'cursor-2'
    assert (result.source_id, result.epoch, result.topic, result.observed_at) == ('source', 'epoch', 'raw', NOW)


def test_marker_snapshot_excludes_later_events_even_when_they_ack_first():
    state = tracker()
    one = state.enqueue('first')
    marker = state.mark(NOW)
    two = state.enqueue('second')
    state.ack(two, topic='raw', partition=0, offset=11)
    assert state.resolve(marker) is None
    state.ack(one, topic='raw', partition=0, offset=10)
    assert state.resolve(marker).offsets == {0: 11, 1: 20}
    assert state.resolve(marker).cursor == 'first'


def test_publish_failure_invalidates_marker_and_blocks_future_events():
    state = tracker()
    one = state.enqueue('first')
    marker = state.mark(NOW)
    state.reject(one)
    with pytest.raises(ValueError):
        state.resolve(marker)
    with pytest.raises(ValueError):
        state.enqueue('next')


def test_restart_or_other_instance_cannot_resolve_old_marker():
    state = tracker()
    marker = state.mark(NOW)
    replacement = tracker()
    with pytest.raises(ValueError):
        replacement.resolve(marker)


@pytest.mark.parametrize('metadata', [dict(topic='other', partition=0, offset=10),
                                       dict(topic='raw', partition=2, offset=10),
                                       dict(topic='raw', partition=0, offset=9),
                                       dict(topic='raw', partition=0, offset=True)])
def test_bad_metadata_poison_tracker(metadata):
    state = tracker()
    one = state.enqueue('first')
    marker = state.mark(NOW)
    with pytest.raises(ValueError):
        state.ack(one, **metadata)
    with pytest.raises(ValueError):
        state.resolve(marker)


def test_repeated_ack_or_ack_for_unregistered_event_is_rejected():
    state = tracker()
    one = state.enqueue('first')
    state.ack(one, topic='raw', partition=0, offset=10)
    with pytest.raises(ValueError):
        state.ack(one, topic='raw', partition=0, offset=10)
    with pytest.raises(ValueError):
        state.resolve(state.mark(NOW))


def test_cursor_only_event_follows_same_prefix_order():
    state = tracker()
    one = state.enqueue('cursor-only', cursor_only=True)
    marker = state.mark(NOW)
    state.ack_cursor_only(one)
    assert state.resolve(marker).cursor == 'cursor-only'
    assert state.resolve(marker).offsets == {0: 10, 1: 20}


def test_regular_event_cannot_be_acknowledged_as_cursor_only():
    state = tracker()
    one = state.enqueue('first')
    with pytest.raises(ValueError):
        state.ack_cursor_only(one)


def test_pending_limit_applies_backpressure_without_losing_events():
    state = PrefixAckTracker(source_id='source', epoch='epoch', topic='raw',
                             baseline_offsets={0: 0}, max_pending=2, max_markers=2)
    first = state.enqueue('one')
    second = state.enqueue('two')
    with pytest.raises(BufferError):
        state.enqueue('three')
    state.ack(second, topic='raw', partition=0, offset=1)
    with pytest.raises(BufferError):
        state.enqueue('three')
    state.ack(first, topic='raw', partition=0, offset=0)
    third = state.enqueue('three')
    state.ack(third, topic='raw', partition=0, offset=2)
    assert state.resolve(state.mark(NOW)).offsets == {0: 3}


def test_marker_release_is_explicit_and_only_for_resolved_marker():
    state = PrefixAckTracker(source_id='source', epoch='epoch', topic='raw',
                             baseline_offsets={0: 0}, max_pending=2, max_markers=1)
    event = state.enqueue('one')
    marker = state.mark(NOW)
    with pytest.raises(BufferError):
        state.mark(NOW)
    with pytest.raises(ValueError):
        state.release(marker)
    state.ack(event, topic='raw', partition=0, offset=0)
    assert state.resolve(marker).offsets == {0: 1}
    state.release(marker)
    with pytest.raises(ValueError):
        state.resolve(marker)
    newer = state.mark(NOW)
    assert newer != marker
    assert state.resolve(newer).offsets == {0: 1}


def test_many_released_markers_and_acknowledged_events_have_bounded_state():
    state = PrefixAckTracker(source_id='source', epoch='epoch', topic='raw',
                             baseline_offsets={0: 0}, max_pending=2, max_markers=2)
    for index in range(1000):
        event = state.enqueue(None)
        marker = state.mark(NOW)
        state.ack(event, topic='raw', partition=0, offset=index)
        assert state.resolve(marker).offsets == {0: index + 1}
        state.release(marker)
        assert state.pending_count == 0
        assert state.marker_count == 0
