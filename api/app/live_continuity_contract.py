"""Proposed policy 2 response validation, not connected to a producer or route.

The caller must read state, segments and counts in one snapshot and reject
unsafe fences/conflicts before using this model. Validation cannot prove source
completeness, read isolation, or that a gap observation is authentic.
"""

from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

Count = Annotated[int, Field(strict=True, ge=0)]
Status = Literal['full', 'data', 'gap', 'pending']
StreamStatus = Literal['live', 'kafka_backlog', 'sse_gap', 'unknown']
PRIORITY = {'full': 0, 'data': 1, 'pending': 2, 'gap': 3}


def _next_boundary(value, period):
    start = value.replace(hour=0, minute=0, second=0, microsecond=0)
    try:
        if period == 'day':
            return start + timedelta(days=1)
        if period == 'week':
            return start + timedelta(days=7 - start.weekday())
        if start.month == 12:
            return start.replace(year=start.year + 1, month=1, day=1)
        return start.replace(month=start.month + 1, day=1)
    except (OverflowError, ValueError):
        return datetime.max.replace(tzinfo=timezone.utc)


class Segment(BaseModel):
    model_config = ConfigDict(extra='forbid')
    start: AwareDatetime
    end: AwareDatetime
    status: Status

    @field_validator('start', 'end')
    @classmethod
    def utc_times(cls, value):
        return value.astimezone(timezone.utc)


class Bucket(BaseModel):
    model_config = ConfigDict(extra='forbid')
    interval_start: AwareDatetime
    interval_end: AwareDatetime
    coverage: Status
    revision_count: Count | None
    observed_revision_count: Count

    @field_validator('interval_start', 'interval_end')
    @classmethod
    def utc_times(cls, value):
        return value.astimezone(timezone.utc)


class LiveContinuityResponse(BaseModel):
    model_config = ConfigDict(extra='forbid')
    wiki: Annotated[str, Field(pattern=r'^[a-z][a-z0-9_]{1,63}$')]
    scope_start: AwareDatetime
    start: AwareDatetime
    end: AwareDatetime
    tx: AwareDatetime
    as_of: AwareDatetime
    policy_version: Literal[2]
    generation: Annotated[int, Field(strict=True, ge=1)]
    stream_status: StreamStatus
    segments: Annotated[list[Segment], Field(min_length=1, max_length=100000)]
    period: Literal['day', 'week', 'month']
    data: Annotated[list[Bucket], Field(min_length=1, max_length=733)]

    @field_validator('scope_start', 'start', 'end', 'tx', 'as_of')
    @classmethod
    def utc_times(cls, value):
        return value.astimezone(timezone.utc)

    @field_validator('policy_version', mode='before')
    @classmethod
    def check_policy_type(cls, value):
        if type(value) is not int:
            raise ValueError('invalid policy version')
        return value

    @model_validator(mode='after')
    def check_consistency(self):
        if not (self.scope_start <= self.start < self.end <= self.as_of
                and self.scope_start <= self.tx <= self.as_of):
            raise ValueError('invalid continuity bounds')
        cursor = self.start
        for segment in self.segments:
            if segment.start != cursor or not segment.start < segment.end <= self.end:
                raise ValueError('segments must cover the interval exactly')
            if ((segment.status == 'full' and segment.end > self.tx)
                    or (segment.status != 'full' and segment.start < self.tx)):
                raise ValueError('segment disagrees with frontier')
            cursor = segment.end
        if cursor != self.end:
            raise ValueError('incomplete segment coverage')
        cursor = self.start
        segment_index = 0
        for bucket in self.data:
            expected_end = min(self.end, _next_boundary(cursor, self.period))
            if bucket.interval_start != cursor or bucket.interval_end != expected_end:
                raise ValueError('buckets must cover the interval exactly')
            while self.segments[segment_index].end <= bucket.interval_start:
                segment_index += 1
            index = segment_index
            statuses = []
            while index < len(self.segments) and self.segments[index].start < bucket.interval_end:
                statuses.append(self.segments[index].status)
                index += 1
            if not statuses or bucket.coverage != max(statuses, key=PRIORITY.get):
                raise ValueError('bucket coverage disagrees with segments')
            if bucket.coverage == 'full':
                if bucket.revision_count != bucket.observed_revision_count:
                    raise ValueError('full bucket count differs from observations')
            elif bucket.revision_count is not None:
                raise ValueError('non-full bucket count is unknown')
            cursor = bucket.interval_end
        if cursor != self.end:
            raise ValueError('incomplete bucket coverage')
        return self


def validate_snapshot(payload, *, unsafe_fence, conflict_count):
    """Validate caller-observed fence state; the caller owns snapshot isolation."""
    if (type(unsafe_fence) is not bool or type(conflict_count) is not int
            or conflict_count < 0 or unsafe_fence or conflict_count):
        raise ValueError('continuity is not safe to read')
    return LiveContinuityResponse.model_validate(payload)
