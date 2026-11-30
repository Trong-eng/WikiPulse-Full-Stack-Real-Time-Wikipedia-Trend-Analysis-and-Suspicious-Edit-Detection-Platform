"""Compare an already accepted observation barrier with durable Kafka offsets.

This opt-in pure helper does not create a barrier or verify source provenance,
upstream event-time completeness, or the consistency of the caller's snapshot.
It is not connected to the LIVE worker.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta


@dataclass(frozen=True)
class Barrier:
    wiki: str
    source_id: str
    epoch: str
    topic: str
    candidate_time: datetime
    offsets: dict[int, int]


def _timestamp(value):
    if (not isinstance(value, datetime) or value.tzinfo is None
            or value.utcoffset() != timedelta(0)):
        raise ValueError('barrier timestamps must be UTC')
    return value


def _offsets(value):
    if not isinstance(value, dict):
        raise ValueError('invalid offset vector')
    if any(type(partition) is not int or partition < 0 or type(offset) is not int or offset < 0
           for partition, offset in value.items()):
        raise ValueError('invalid offset vector')
    return value


def eligible_frontier(barrier, *, frontier, now, wiki, source_id, epoch, topic,
                      consumed_offsets, policy_accepted, source_state, gap_open):
    """Return a candidate frontier and status from a coherent, trusted input snapshot.

    Offsets are exclusive and represent a validated producer ACK prefix and durable
    consumer checkpoints. A matching vector does not prove source completeness.
    The caller must also read all inputs from a coherent snapshot and compare them
    again atomically with any frontier commit.
    """
    if not isinstance(barrier, Barrier) or type(policy_accepted) is not bool:
        raise ValueError('invalid barrier input')
    if any(not isinstance(value, str) or not value for value in
           (wiki, source_id, epoch, topic, barrier.wiki, barrier.source_id, barrier.epoch, barrier.topic)):
        raise ValueError('invalid barrier identity')
    frontier, now, candidate = map(_timestamp, (frontier, now, barrier.candidate_time))
    expected, consumed = _offsets(barrier.offsets), _offsets(consumed_offsets)
    if (not policy_accepted or source_state != 'live' or type(gap_open) is not bool or gap_open
            or now < frontier or candidate > now
            or (barrier.wiki, barrier.source_id, barrier.epoch, barrier.topic) !=
            (wiki, source_id, epoch, topic) or not expected or set(expected) != set(consumed)):
        return frontier, 'unknown'
    if any(consumed[partition] < offset for partition, offset in expected.items()):
        return frontier, 'backlog'
    return max(frontier, candidate), 'offsets_covered'
