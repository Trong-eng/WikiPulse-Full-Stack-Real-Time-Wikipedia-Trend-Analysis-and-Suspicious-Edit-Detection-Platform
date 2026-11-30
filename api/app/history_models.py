"""Public, privacy-limited history response schema."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

Coverage = Literal["unverified", "gap"]


class HistorySource(BaseModel):
    source_id: str
    source_kind: Literal["snapshot", "bridge", "live"] | None
    snapshot: str | None
    start_utc: datetime | None
    end_utc: datetime | None


class Provenance(BaseModel):
    sources: list[HistorySource]
    correction_count: int


class HistoryMetadata(BaseModel):
    wiki: str
    start: datetime
    end: datetime
    dataset_version: str
    dataset_kind: Literal["observed", "replay_fixture"]
    publication_start: datetime
    publication_end: datetime
    t0: datetime
    policy_version: int
    provenance: Provenance
    coverage: Coverage
    generated_at: datetime
    source: Literal["revision_batch"]


class RevisionBucket(BaseModel):
    bucket_start: datetime
    bucket_end: datetime
    interval_start: datetime
    interval_end: datetime
    partial: bool
    revision_count: int
    coverage: Coverage


class HistoryRevisions(HistoryMetadata):
    period: Literal["day", "week", "month"]
    data: list[RevisionBucket]


class HistoricalPage(BaseModel):
    page_id: int
    revision_count: int


class HistoryPages(BaseModel):
    wiki: str
    start: datetime
    end: datetime
    dataset_version: str
    coverage: Coverage
    total_revision_count: int
    indexed_revision_count: int
    missing_page_id_count: int
    data: list[HistoricalPage]


class CoverageEvidence(BaseModel):
    start_utc: datetime
    end_utc: datetime
    status: Coverage
    source: Literal["registry", "reconciliation", "review"]
    snapshot: str | None
    method: Literal["checkpoint_observation", "source_comparison", "manual_review"]
    checked_at: datetime
    evidence_sha256: str


class CoverageSegment(BaseModel):
    start: datetime
    end: datetime
    status: Coverage
    evidence: list[CoverageEvidence]


class HistoryCoverage(HistoryMetadata):
    data: list[CoverageSegment]


class RecoveryJob(BaseModel):
    id: int
    wiki: str
    start: datetime
    end: datetime
    kind: Literal["candidate", "heartbeat", "checkpoint", "offset", "resume_rejected"]
    coverage: Coverage
    route: Literal["kafka", "sse", "recentchanges", "snapshot"]
    status: Literal["queued", "running", "retry", "waiting", "completed", "failed"]
    failures: int
    next_attempt: datetime
    checked_at: datetime
    error_code: Literal["collector_resume_required", "downstream_resume_required", "snapshot_required",
                        "interrupted", "api_busy", "source_error"] | None
    observed_revision_rows: int | None
    snapshot_id: str | None


class HistoryRecoveryJobs(BaseModel):
    data: list[RecoveryJob]
    wiki: str
    start: datetime
    end: datetime
    limit: int
    has_more: bool
    generated_at: datetime
    source: Literal["recovery_registry"]
