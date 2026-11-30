"""Synthetic protocol exploration only; no collector runtime is changed."""
import queue
import threading
from collections import deque
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from ingestion.collector.app.collector import Collector, PublishFailure, run_collector
from ingestion.collector.app.history_live_ack_barrier import PrefixAckTracker
from ingestion.collector.app.history_live_barrier import Barrier, eligible_frontier
from ingestion.collector.app.recording import RecordingError
from ingestion.collector.app.sse import SSEEvent

NOW = datetime(2026, 11, 29, 12, tzinfo=timezone.utc)


class Future:
    def __init__(self, partition, offset):
        self.is_done = False
        self.exception = None
        self.value = SimpleNamespace(topic='raw', partition=partition, offset=offset)


class Producer:
    def __init__(self, futures):
        self.futures = iter(futures)
        self.sent = 0
    def send(self, *args, **kwargs):
        self.sent += 1
        return next(self.futures)


class Lab:
    def __init__(self, futures, *, max_pending=100):
        self.tracker = PrefixAckTracker(source_id='test', epoch='epoch', topic='raw',
                                        baseline_offsets={0: 10, 1: 20}, max_pending=max_pending)
        self.collector = Collector(Producer(futures), 'raw')
        self.sequences = deque()
        self.current = None
        original_add = self.collector.acks.add
        original_publish = self.collector.publish
        def add(cursor, future, on_ack=None):
            if self.current is None:
                raise ValueError('missing reserved prefix sequence')
            seq = self.current
            def on_prefix_ack():
                try:
                    if on_ack is not None:
                        on_ack()
                    if future is None:
                        self.tracker.ack_cursor_only(seq)
                    else:
                        metadata = future.value
                        self.tracker.ack(seq, topic=metadata.topic, partition=metadata.partition,
                                         offset=metadata.offset)
                    assert self.sequences.popleft() == seq
                except BaseException:
                    self.tracker.invalidate()
                    raise
            original_add(cursor, future, on_prefix_ack)
        self.collector.acks.add = add
        def publish(event):
            with self.tracker.serialized():
                if self.current is not None:
                    raise ValueError('concurrent publish unsupported')
                # Caller keeps the dequeued event and retries after BufferError.
                seq = self.tracker.enqueue(event.id, cursor_only=event.data is None)
                self.sequences.append(seq)
                self.current = seq
                try:
                    original_publish(event)
                except BaseException:
                    self.tracker.invalidate()
                    raise
                finally:
                    self.current = None
        self.collector.publish = publish

    def poll(self):
        with self.tracker.serialized():
            try:
                self.collector.poll()
            except BaseException:
                self.tracker.invalidate()
                raise


def test_actual_collector_ordered_ack_and_id_only_marker():
    first, second = Future(0, 10), Future(1, 20)
    lab = Lab([first, second])
    lab.collector.publish(SSEEvent('{}', 'one'))
    lab.collector.publish(SSEEvent(None, 'cursor-only'))
    lab.collector.publish(SSEEvent('{}', 'two'))
    marker = lab.tracker.mark(NOW)
    second.is_done = True
    lab.poll()
    assert lab.tracker.resolve(marker) is None
    first.is_done = True
    lab.poll()
    observation = lab.tracker.resolve(marker)
    assert observation.offsets == {0: 11, 1: 21}
    assert observation.cursor == 'two'


def test_failed_future_invalidates_marker():
    first = Future(0, 10)
    lab = Lab([first])
    lab.collector.publish(SSEEvent('{}', 'one'))
    marker = lab.tracker.mark(NOW)
    first.is_done, first.exception = True, RuntimeError('synthetic')
    with pytest.raises(PublishFailure):
        lab.poll()
    with pytest.raises(ValueError, match='invalid'):
        lab.tracker.resolve(marker)


@pytest.mark.parametrize('metadata', [None, SimpleNamespace(topic='raw', partition=0),
                                      SimpleNamespace(topic='wrong', partition=0, offset=10)])
def test_missing_or_bad_future_metadata_invalidates_marker(metadata):
    future = Future(0, 10)
    lab = Lab([future])
    lab.collector.publish(SSEEvent('{}', 'one'))
    marker = lab.tracker.mark(NOW)
    future.is_done, future.value = True, metadata
    with pytest.raises((AttributeError, ValueError)):
        lab.poll()
    with pytest.raises(ValueError, match='invalid'):
        lab.tracker.resolve(marker)


def test_recorder_callback_failure_invalidates_marker():
    class Recorder:
        def prepare(self, payload):
            return object()
        def write(self, record):
            raise RecordingError('synthetic failure')
    future = Future(0, 10)
    lab = Lab([future])
    lab.collector.recorder = Recorder()
    lab.collector.publish(SSEEvent('{}', 'one'))
    marker = lab.tracker.mark(NOW)
    future.is_done = True
    with pytest.raises(RecordingError):
        lab.poll()
    with pytest.raises(ValueError, match='invalid'):
        lab.tracker.resolve(marker)


def test_full_tracker_rejects_before_send_and_event_can_be_retried():
    first, second = Future(0, 10), Future(1, 20)
    lab = Lab([first, second], max_pending=1)
    lab.collector.publish(SSEEvent('{}', 'one'))
    event = SSEEvent('{}', 'two')
    with pytest.raises(BufferError):
        lab.collector.publish(event)
    assert lab.collector.producer.sent == 1
    first.is_done = True
    lab.poll()
    lab.collector.publish(event)
    marker = lab.tracker.mark(NOW)
    second.is_done = True
    lab.poll()
    assert lab.tracker.resolve(marker).offsets == {0: 11, 1: 21}


def test_send_failure_invalidates_marker_before_send():
    lab = Lab([])
    marker = lab.tracker.mark(NOW)
    with pytest.raises(PublishFailure):
        lab.collector.publish(SSEEvent('{}', 'one'))
    with pytest.raises(ValueError, match='invalid'):
        lab.tracker.resolve(marker)


def test_ack_registration_failure_after_send_invalidates_marker(monkeypatch):
    future = Future(0, 10)
    lab = Lab([future])
    marker = lab.tracker.mark(NOW)
    def fail(*args, **kwargs):
        raise RuntimeError('synthetic')
    monkeypatch.setattr(lab.collector.acks, 'add', fail)
    with pytest.raises(RuntimeError):
        lab.collector.publish(SSEEvent('{}', 'one'))
    assert lab.collector.producer.sent == 1
    with pytest.raises(ValueError, match='invalid'):
        lab.tracker.resolve(marker)


def test_exception_after_ack_invalidates_already_resolved_marker():
    class BrokenDeque(deque):
        def popleft(self):
            raise RuntimeError('synthetic after ack')
    future = Future(0, 10)
    lab = Lab([future])
    lab.sequences = BrokenDeque()
    lab.collector.publish(SSEEvent('{}', 'one'))
    marker = lab.tracker.mark(NOW)
    future.is_done = True
    with pytest.raises(RuntimeError, match='after ack'):
        lab.poll()
    with pytest.raises(ValueError, match='invalid'):
        lab.tracker.resolve(marker)


def test_marker_cannot_resolve_between_ack_and_failed_cleanup():
    entered, release, resolved = threading.Event(), threading.Event(), threading.Event()
    outcomes = []
    class BrokenDeque(deque):
        def popleft(self):
            entered.set()
            assert release.wait(3)
            raise RuntimeError('synthetic after ack')
    future = Future(0, 10)
    lab = Lab([future])
    lab.sequences = BrokenDeque()
    lab.collector.publish(SSEEvent('{}', 'one'))
    marker = lab.tracker.mark(NOW)
    future.is_done = True
    def poll():
        try:
            lab.poll()
        except RuntimeError:
            pass
    def resolve():
        try:
            outcomes.append(lab.tracker.resolve(marker))
        except ValueError:
            outcomes.append('invalid')
        finally:
            resolved.set()
    poll_thread = threading.Thread(target=poll)
    poll_thread.start()
    assert entered.wait(2)
    resolver = threading.Thread(target=resolve)
    resolver.start()
    try:
        assert not resolved.wait(0.2)
    finally:
        release.set()
        poll_thread.join(2)
        resolver.join(2)
    assert outcomes == ['invalid']


def test_reentrant_callback_cannot_resolve_or_create_marker_during_cleanup():
    observed = []
    class BrokenDeque(deque):
        def popleft(self):
            with pytest.raises(ValueError, match='in progress'):
                lab.tracker.resolve(marker)
            with pytest.raises(ValueError, match='in progress'):
                lab.tracker.mark(NOW)
            observed.append('blocked')
            raise RuntimeError('synthetic after ack')
    future = Future(0, 10)
    lab = Lab([future])
    lab.sequences = BrokenDeque()
    lab.collector.publish(SSEEvent('{}', 'one'))
    marker = lab.tracker.mark(NOW)
    future.is_done = True
    with pytest.raises(RuntimeError, match='after ack'):
        lab.poll()
    assert observed == ['blocked']
    with pytest.raises(ValueError, match='invalid'):
        lab.tracker.resolve(marker)


def test_single_reader_fifo_marker_waits_for_backpressured_event():
    events = queue.Queue(maxsize=1)
    trying_second, second_queued = threading.Event(), threading.Event()
    def reader():
        events.put(SSEEvent('{}', 'one'))
        trying_second.set()
        events.put(SSEEvent('{}', 'two'))
        second_queued.set()
        events.put(NOW)
    thread = threading.Thread(target=reader)
    thread.start()
    assert trying_second.wait(2)
    assert not second_queued.is_set()
    first, second = Future(0, 10), Future(1, 20)
    lab = Lab([first, second])
    lab.collector.publish(events.get(timeout=2))
    lab.collector.publish(events.get(timeout=2))
    marker = lab.tracker.mark(events.get(timeout=2))
    thread.join(timeout=2)
    assert not thread.is_alive()
    first.is_done = True
    lab.poll()
    assert lab.tracker.resolve(marker) is None
    second.is_done = True
    lab.poll()
    assert lab.tracker.resolve(marker).offsets == {0: 11, 1: 21}


def test_reconnect_can_begin_while_previous_reader_is_still_blocked():
    """A future marker implementation must isolate epochs across these threads."""
    reader_blocked, reader_release, reader_finished = (threading.Event() for _ in range(3))
    stop = threading.Event()
    observed_overlap = []
    class OldResponse:
        status_code = 200
        def iter_lines(self, **kwargs):
            try:
                yield 'data: {}'
                yield ''
                reader_blocked.set()
                assert reader_release.wait(3)
                yield 'data: {}'
                yield ''
            finally:
                reader_finished.set()
        def close(self):
            pass  # Model transport which remains blocked despite async close.
    class NewResponse:
        status_code = 200
        def iter_lines(self, **kwargs):
            return iter([])
        def close(self):
            pass
    class Session:
        calls = 0
        def get(self, *args, **kwargs):
            self.calls += 1
            if self.calls == 1:
                return OldResponse()
            observed_overlap.append(not reader_finished.is_set())
            stop.set()
            return NewResponse()
    class FailingProducer:
        def send(self, *args, **kwargs):
            assert reader_blocked.wait(2)
            raise RuntimeError('synthetic')
    class Observations:
        def __init__(self):
            self.kinds = []
            self.current = None
            self.sequence = 0
        def begin_epoch(self):
            self.sequence += 1
            self.current = f'{self.sequence:032x}'
            return self.current
        def close_epoch_if_current(self, epoch):
            if self.current != epoch:
                return False
            self.current = None
            return True
        def observe(self, kind):
            self.kinds.append(kind)
    observations = Observations()
    collector = Collector(FailingProducer(), 'raw', observations=observations)
    try:
        run_collector(collector, Session(), 'https://example.invalid', stop, wait=lambda _: None)
        assert observed_overlap == [True]
        assert collector.counters.received == 1
    finally:
        reader_release.set()
    assert reader_finished.wait(2)
    assert collector.counters.received == 1
    assert 'sse_eof' not in observations.kinds
    assert 'sse_transport_error' not in observations.kinds


def test_caller_supplied_baseline_cannot_be_treated_as_proven_live_marker():
    """Demonstrate that helper inputs can be fabricated without a collector or broker."""
    tracker = PrefixAckTracker(source_id='invented', epoch='invented', topic='raw',
                               baseline_offsets={0: 20})
    token = tracker.mark(NOW)
    observation = tracker.resolve(token)
    barrier = Barrier(wiki='viwiki', source_id=observation.source_id, epoch=observation.epoch,
                      topic=observation.topic, candidate_time=observation.observed_at,
                      offsets=observation.offsets)
    frontier = NOW - timedelta(minutes=1)
    proposed, status = eligible_frontier(barrier, frontier=frontier, now=NOW, wiki='viwiki',
                                         source_id='invented', epoch='invented', topic='raw',
                                         consumed_offsets={0: 20}, policy_accepted=True,
                                         source_state='live', gap_open=False)
    assert proposed == NOW and status == 'offsets_covered'
    # This value is caller-authored, not an independently verified collector/broker observation.
