"""Synthetic ordered ACK-prefix barrier; not connected to the LIVE collector.

The caller must register each event in reader order before it can be published,
and place each marker after registering all preceding enqueued events. A supplied
baseline/epoch must already be validated and pinned by the caller. This tracker
does not persist or authenticate observations and cannot prove event-time coverage.
"""
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from threading import RLock
from uuid import uuid4


@dataclass(frozen=True)
class Marker:
    instance: str
    sequence: int


@dataclass(frozen=True)
class PrefixObservation:
    source_id: str
    epoch: str
    topic: str
    observed_at: datetime
    offsets: dict[int, int]
    cursor: str | None


class PrefixAckTracker:
    def __init__(self, *, source_id, epoch, topic, baseline_offsets, max_pending=100, max_markers=32):
        if any(not isinstance(value, str) or not value for value in (source_id, epoch, topic)):
            raise ValueError('invalid source identity')
        if (not isinstance(baseline_offsets, dict) or not baseline_offsets
                or any(type(p) is not int or p < 0 or type(o) is not int or not 0 <= o < 2**63
                       for p, o in baseline_offsets.items())):
            raise ValueError('invalid offset baseline')
        if (type(max_pending) is not int or max_pending <= 0
                or type(max_markers) is not int or max_markers <= 0):
            raise ValueError('invalid tracker limits')
        self.source_id, self.epoch, self.topic = source_id, epoch, topic
        self._offsets = dict(baseline_offsets)
        self._instance = uuid4().hex
        self._lock = RLock()
        self._events, self._markers = {}, {}
        self._next_sequence, self._next_marker = 0, 0
        self._max_pending, self._max_markers = max_pending, max_markers
        self._prefix, self._cursor, self._failed = 0, None, False
        self._adapter_active = False

    def _check(self):
        if self._failed:
            raise ValueError('ACK prefix is invalid')

    def _invalid(self):
        self._failed = True
        raise ValueError('invalid ACK observation')

    def invalidate(self):
        """Permanently poison this process-local tracker after adapter failure."""
        with self._lock:
            self._failed = True

    @contextmanager
    def serialized(self):
        """Prevent marker resolution until adapter bookkeeping has completed."""
        with self._lock:
            self._check()
            if self._adapter_active:
                raise ValueError('adapter transaction in progress')
            self._adapter_active = True
            try:
                yield
            finally:
                self._adapter_active = False

    def enqueue(self, cursor, *, cursor_only=False):
        with self._lock:
            self._check()
            if (type(cursor_only) is not bool or (cursor is not None and
                    (not isinstance(cursor, str) or len(cursor) > 65536 or
                     any(char in cursor for char in '\r\n\x00')))):
                self._invalid()
            if len(self._events) >= self._max_pending:
                raise BufferError('ACK prefix pending limit reached')
            sequence = self._next_sequence
            self._next_sequence += 1
            self._events[sequence] = {'cursor': cursor, 'cursor_only': cursor_only, 'ack': None}
            return sequence

    def mark(self, observed_at):
        with self._lock:
            self._check()
            if self._adapter_active:
                raise ValueError('adapter transaction in progress')
            if (not isinstance(observed_at, datetime) or observed_at.tzinfo is None
                    or observed_at.utcoffset() != timedelta(0)):
                self._invalid()
            if len(self._markers) >= self._max_markers:
                raise BufferError('marker limit reached')
            token = Marker(self._instance, self._next_marker)
            self._next_marker += 1
            self._markers[token.sequence] = {'boundary': self._next_sequence, 'time': observed_at, 'result': None}
            self._capture()
            return token

    def _capture(self):
        for marker in self._markers.values():
            if marker['result'] is None and marker['boundary'] == self._prefix:
                marker['result'] = (dict(self._offsets), self._cursor)

    def _store_ack(self, sequence, value, cursor_only):
        self._check()
        if (type(sequence) is not int or sequence < self._prefix or sequence not in self._events
                or self._events[sequence]['ack'] is not None
                or self._events[sequence]['cursor_only'] is not cursor_only):
            self._invalid()
        self._events[sequence]['ack'] = value
        while self._prefix < self._next_sequence:
            event = self._events[self._prefix]
            if event['ack'] is None:
                break
            if event['ack'] is not False:
                partition, offset = event['ack']
                if offset < self._offsets[partition]:
                    self._invalid()
                self._offsets[partition] = offset + 1
            if event['cursor'] is not None:
                self._cursor = event['cursor']
            del self._events[self._prefix]
            self._prefix += 1
            self._capture()

    def ack(self, sequence, *, topic, partition, offset):
        with self._lock:
            self._check()
            if (topic != self.topic or type(partition) is not int or partition not in self._offsets
                    or type(offset) is not int or not 0 <= offset < 2**63 - 1):
                self._invalid()
            self._store_ack(sequence, (partition, offset), False)

    def ack_cursor_only(self, sequence):
        with self._lock:
            self._store_ack(sequence, False, True)

    def reject(self, sequence):
        with self._lock:
            self._check()
            if type(sequence) is not int or sequence < self._prefix or sequence not in self._events:
                self._invalid()
            self._failed = True

    def resolve(self, token):
        with self._lock:
            self._check()
            if self._adapter_active:
                raise ValueError('adapter transaction in progress')
            if (not isinstance(token, Marker) or token.instance != self._instance
                    or type(token.sequence) is not int or token.sequence not in self._markers):
                raise ValueError('unknown marker')
            marker = self._markers[token.sequence]
            if marker['result'] is None:
                return None
            offsets, cursor = marker['result']
            return PrefixObservation(self.source_id, self.epoch, self.topic, marker['time'], dict(offsets), cursor)

    def release(self, token):
        """Release a completed marker only after its consumer has handled it."""
        with self._lock:
            self._check()
            if self._adapter_active:
                raise ValueError('adapter transaction in progress')
            if (not isinstance(token, Marker) or token.instance != self._instance
                    or type(token.sequence) is not int or token.sequence not in self._markers):
                raise ValueError('unknown marker')
            if self._markers[token.sequence]['result'] is None:
                raise ValueError('marker is not ready')
            del self._markers[token.sequence]

    @property
    def pending_count(self):
        with self._lock:
            return len(self._events)

    @property
    def marker_count(self):
        with self._lock:
            return len(self._markers)
