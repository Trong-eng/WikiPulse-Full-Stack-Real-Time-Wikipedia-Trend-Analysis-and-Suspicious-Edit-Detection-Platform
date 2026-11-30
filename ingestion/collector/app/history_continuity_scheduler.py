"""Pure, unconnected decision sketch for a future monotonic continuity worker.

Caller-supplied values are assertions, not verified source evidence. This module
does not write T_x, fetch RecentChanges, observe Kafka, or access LIVE state.
"""

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class Gap:
    start: int
    end: int | None
    cause: Literal['sse_disconnect', 'app_stop']


@dataclass(frozen=True)
class Observation:
    source: Literal['live', 'sse_disconnected', 'app_stopped', 'unknown']
    source_epoch: int
    processed_epoch: int | None
    kafka: Literal['caught_up', 'backlog', 'unknown']
    tx: int
    now: int
    confirmed_through: int | None
    gap: Gap | None
    source_recentchanges_earliest: int | None


@dataclass(frozen=True)
class Decision:
    action: Literal['wait', 'recover_gap', 'advance_candidate', 'unknown', 'snapshot_required']
    candidate: int | None = None
    interval: tuple[int, int] | None = None


def _nonnegative(value):
    return type(value) is int and 0 <= value < 2**63


def decide(observation):
    """Return a decision only; the caller must authenticate all observations."""
    if (type(observation) is not Observation
            or type(observation.source) is not str or type(observation.kafka) is not str
            or observation.source not in {'live', 'sse_disconnected', 'app_stopped', 'unknown'}
            or observation.kafka not in {'caught_up', 'backlog', 'unknown'}
            or not _nonnegative(observation.source_epoch)
            or (observation.processed_epoch is not None and not _nonnegative(observation.processed_epoch))
            or not _nonnegative(observation.tx) or not _nonnegative(observation.now)
            or observation.tx > observation.now
            or (observation.source_recentchanges_earliest is not None and
                (not _nonnegative(observation.source_recentchanges_earliest)
                 or observation.source_recentchanges_earliest > observation.now))
            or (observation.confirmed_through is not None and
                (not _nonnegative(observation.confirmed_through) or observation.confirmed_through > observation.now))):
        raise ValueError('invalid continuity observation')
    gap = observation.gap
    if gap is not None:
        if (type(gap) is not Gap or type(gap.cause) is not str or gap.cause not in {'sse_disconnect', 'app_stop'}
                or not _nonnegative(gap.start) or not observation.tx <= gap.start <= observation.now
                or (gap.end is not None and (not _nonnegative(gap.end)
                    or not gap.start < gap.end <= observation.now))):
            raise ValueError('invalid continuity gap')
    if observation.kafka == 'backlog':
        return Decision('wait')
    if (observation.kafka == 'unknown' or observation.source == 'unknown'
            or observation.processed_epoch != observation.source_epoch):
        return Decision('unknown')
    if gap is not None and gap.start == observation.tx:
        if gap.end is None:
            return Decision('wait')
        earliest = observation.source_recentchanges_earliest
        if earliest is None:
            return Decision('unknown')
        if gap.start < earliest:
            return Decision('snapshot_required')
        return Decision('recover_gap', interval=(gap.start, min(gap.end, gap.start + 300)))
    if observation.source != 'live':
        return Decision('unknown' if gap is None else 'wait')
    through = observation.confirmed_through
    if through is None or through < observation.tx:
        return Decision('unknown')
    end = min(through, gap.start) if gap is not None else through
    if end <= observation.tx:
        return Decision('wait')
    return Decision('advance_candidate', candidate=end)
