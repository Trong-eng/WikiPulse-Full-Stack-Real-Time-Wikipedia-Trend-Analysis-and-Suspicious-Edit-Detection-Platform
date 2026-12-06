"""Strict public history schemas and query/calendar checks at the HTTP boundary."""

from calendar import monthrange
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, ValidationError

Coverage = Literal["unverified", "gap"]
NonNegative = Annotated[int, Field(ge=0)]
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
Snapshot = Annotated[str, Field(pattern=r"^\d{4}-(0[1-9]|1[0-2])$")]
MAX_HISTORY_MONTHS = 24


def utc(value: str) -> datetime:
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.utcoffset() != timedelta(0):
        raise ValueError("UTC timestamp required")
    return stamp


def _utc_string(value: str) -> str:
    utc(value)
    return value


UTC = Annotated[str, AfterValidator(_utc_string)]


class _Schema(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class _Source(_Schema):
    source_id: Digest
    source_kind: Literal["snapshot", "bridge", "live"] | None
    snapshot: Snapshot | None
    start_utc: UTC | None
    end_utc: UTC | None


class _Provenance(_Schema):
    sources: Annotated[list[_Source], Field(min_length=1, max_length=32)]
    correction_count: NonNegative


class _Metadata(_Schema):
    wiki: str
    start: UTC
    end: UTC
    dataset_version: Digest
    dataset_kind: Literal["observed", "replay_fixture"]
    publication_start: UTC
    publication_end: UTC
    t0: UTC
    policy_version: Annotated[int, Field(ge=1)]
    provenance: _Provenance
    coverage: Coverage
    generated_at: UTC
    source: Literal["revision_batch"]


class _Bucket(_Schema):
    bucket_start: UTC
    bucket_end: UTC
    interval_start: UTC
    interval_end: UTC
    partial: bool
    revision_count: NonNegative
    coverage: Coverage


class _Revisions(_Metadata):
    period: Literal["day", "week", "month"]
    data: Annotated[list[_Bucket], Field(min_length=1, max_length=800)]


class _Evidence(_Schema):
    start_utc: UTC
    end_utc: UTC
    status: Coverage
    source: Literal["registry", "reconciliation", "review"]
    snapshot: Snapshot | None
    method: Literal["checkpoint_observation", "source_comparison", "manual_review"]
    checked_at: UTC
    evidence_sha256: Digest


class _Segment(_Schema):
    start: UTC
    end: UTC
    status: Coverage
    evidence: list[_Evidence]


class _Coverage(_Metadata):
    data: Annotated[list[_Segment], Field(min_length=1, max_length=200)]


class _Job(_Schema):
    id: Annotated[int, Field(gt=0)]
    wiki: str
    start: UTC
    end: UTC
    kind: Literal["candidate", "heartbeat", "checkpoint", "offset", "resume_rejected"]
    coverage: Coverage
    route: Literal["kafka", "sse", "recentchanges", "snapshot"]
    status: Literal["queued", "running", "retry", "waiting", "completed", "failed"]
    failures: NonNegative
    next_attempt: UTC
    checked_at: UTC
    error_code: Literal["collector_resume_required", "downstream_resume_required", "snapshot_required",
                        "interrupted", "api_busy", "source_error"] | None
    observed_revision_rows: NonNegative | None
    snapshot_id: Snapshot | None


class _Jobs(_Schema):
    data: Annotated[list[_Job], Field(max_length=100)]
    wiki: str
    start: UTC
    end: UTC
    limit: Annotated[int, Field(ge=1, le=100)]
    has_more: bool
    generated_at: UTC
    source: Literal["recovery_registry"]


def window(start: datetime, end: datetime, max_months=MAX_HISTORY_MONTHS) -> tuple[datetime, datetime]:
    if start.utcoffset() is None or end.utcoffset() is None:
        raise ValueError("timezone required")
    start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    target_year = start.year + max_months // 12
    anniversary = start.replace(year=target_year,
                                day=min(start.day, monthrange(target_year, start.month)[1]))
    if not start < end <= anniversary:
        raise ValueError(f"expected nonempty interval of at most {max_months} calendar months")
    return start, end


def publication_window(start, end, publication_start, publication_end):
    start, end = window(start, end)
    if not publication_start <= start < end <= publication_end:
        raise ValueError("outside publication")
    if any(stamp != boundary and stamp != stamp.replace(hour=0, minute=0, second=0, microsecond=0)
           for stamp, boundary in ((start, publication_start), (end, publication_end))):
        raise ValueError("day or corresponding publication boundary required")
    return start, end


_SUBDAY_MINUTES = {"minute": 1, "5min": 5, "15min": 15, "hour": 60}


def _bucket_start(stamp, period):
    if period in _SUBDAY_MINUTES:
        minutes = _SUBDAY_MINUTES[period]
        return stamp.replace(minute=stamp.minute // minutes * minutes, second=0, microsecond=0)
    midnight = stamp.replace(hour=0, minute=0, second=0, microsecond=0)
    if period == "week":
        return midnight - timedelta(days=midnight.weekday())
    return midnight.replace(day=1) if period == "month" else midnight


def _bucket_end(stamp, period):
    if period in _SUBDAY_MINUTES:
        return stamp + timedelta(minutes=_SUBDAY_MINUTES[period])
    if period == "month":
        return stamp.replace(year=stamp.year + (stamp.month == 12), month=stamp.month % 12 + 1)
    return stamp + timedelta(days=7 if period == "week" else 1)


def _status(statuses):
    return "gap" if "gap" in statuses else "unverified"


def _valid_buckets(payload, start, end, period):
    cursor = _bucket_start(start, period)
    for row in payload["data"]:
        stop = _bucket_end(cursor, period)
        lower, upper = max(cursor, start), min(stop, end)
        if (cursor >= end or utc(row["bucket_start"]) != cursor or utc(row["bucket_end"]) != stop
                or utc(row["interval_start"]) != lower or utc(row["interval_end"]) != upper
                or row["partial"] != (lower != cursor or upper != stop)):
            return False
        cursor = stop
    return cursor >= end and payload["coverage"] == _status(row["coverage"] for row in payload["data"])


def _valid_segments(payload, start, end):
    cursor, previous = start, None
    fields = tuple(_Evidence.model_fields)
    all_evidence = {tuple(record[key] for key in fields)
                    for segment in payload["data"] for record in segment["evidence"]}
    for segment in payload["data"]:
        lower, upper = utc(segment["start"]), utc(segment["end"])
        evidence = [tuple(record[key] for key in fields) for record in segment["evidence"]]
        active = {record for record in all_evidence if utc(record[0]) < upper and utc(record[1]) > lower}
        if (lower != cursor or not lower < upper <= end or set(evidence) != active
                or evidence != sorted(active, key=lambda record: tuple(value or "" for value in record))
                or any(not utc(record[0]) <= lower < upper <= utc(record[1]) for record in active)
                or segment["status"] != _status(record[2] for record in active)
                or previous == (segment["status"], evidence)):
            return False
        cursor, previous = upper, (segment["status"], evidence)
    return cursor == end and payload["coverage"] == _status(row["status"] for row in payload["data"])


def valid_response(payload, kind, wiki, start=None, end=None, period="day", expected_version=None,
                   limit=20):
    try:
        schema = {"revisions": _Revisions, "coverage": _Coverage, "recovery-jobs": _Jobs}[kind]
        schema.model_validate(payload)
        max_months = 12 if kind == "recovery-jobs" else MAX_HISTORY_MONTHS
        lower, upper = window(utc(payload["start"]), utc(payload["end"]), max_months)
        if payload["wiki"] != wiki or (start is None) != (end is None):
            return False
        if start is not None and (lower, upper) != window(start, end, max_months):
            return False
        if kind == "recovery-jobs":
            rows = payload["data"]
            return (payload["limit"] == limit and len(rows) <= limit
                    and (not payload["has_more"] or len(rows) == limit)
                    and [row["id"] for row in rows] == sorted({row["id"] for row in rows}, reverse=True)
                    and all(row["wiki"] == wiki and utc(row["start"]) < utc(row["end"])
                            and utc(row["start"]) < upper and utc(row["end"]) > lower for row in rows))
        pub_start, pub_end = utc(payload["publication_start"]), utc(payload["publication_end"])
        publication_window(lower, upper, pub_start, pub_end)
        if (start is None and (lower, upper) != (pub_start, pub_end)
                or expected_version is not None and payload["dataset_version"] != expected_version):
            return False
        for source in payload["provenance"]["sources"]:
            if source["start_utc"] and source["end_utc"] and utc(source["start_utc"]) >= utc(source["end_utc"]):
                return False
        return (_valid_buckets(payload, lower, upper, period) and payload["period"] == period
                if kind == "revisions" else _valid_segments(payload, lower, upper))
    except (ValidationError, ValueError, TypeError, KeyError, OverflowError, AttributeError):
        return False


def same_publication(left, right):
    keys = ("wiki", "dataset_version", "dataset_kind", "publication_start", "publication_end",
            "t0", "policy_version", "provenance", "source")
    return all(left[key] == right[key] for key in keys)


def matching_coverage(revisions, coverage):
    if (not same_publication(revisions, coverage)
            or any(utc(revisions[key]) != utc(coverage[key]) for key in ("start", "end"))
            or revisions["coverage"] != coverage["coverage"]):
        return False
    return all(row["coverage"] == _status(segment["status"] for segment in coverage["data"]
               if utc(segment["start"]) < utc(row["interval_end"])
               and utc(segment["end"]) > utc(row["interval_start"])) for row in revisions["data"])
