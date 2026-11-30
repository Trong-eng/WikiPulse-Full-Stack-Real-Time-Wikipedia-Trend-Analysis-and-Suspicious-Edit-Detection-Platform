"""Opt-in frozen SQLite continuity; never substitutes for the LIVE v1 API."""

import hashlib
import json
import os
import re
import sqlite3
import threading
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, Request
from pydantic import AwareDatetime, BaseModel, Field

from api.app import continuity
from api.app.continuity import (
    MAX_BUCKETS,
    MAX_SEGMENTS,
    ContinuityErrorResponse,
    ContinuityReader,
    ContinuitySegment,
    ContinuousRevisionBucket,
    Count,
    Period,
    Wiki,
    error,
    unique_object,
)
from ingestion.collector.app.history_eks_snapshot import validate_capture_receipt

HEX = re.compile(r"[0-9a-f]{64}\Z")
# One process-wide slot across every app instance and both v2 routes. A sync
# handler holds it until its worker thread actually returns, even after a client disconnect.
_FROZEN_SLOT = threading.BoundedSemaphore(1)


class FrozenMetadata:
    """Strictly validated operator selection; cutoff is a trusted source lower bound."""

    def __init__(self, wiki, selection):
        keys = {"path", "receipt", "receipt_sha256"}
        if not isinstance(selection, dict) or set(selection) != keys:
            raise ValueError("invalid frozen selection")
        raw_path, receipt = selection["path"], selection["receipt"]
        if not isinstance(receipt, dict):
            raise ValueError("invalid frozen receipt")
        digest = receipt.get("snapshot_sha256")
        if (not isinstance(raw_path, str) or not raw_path.strip() or "\x00" in raw_path
                or not Path(raw_path).is_absolute() or not isinstance(digest, str) or not HEX.fullmatch(digest)):
            raise ValueError("invalid frozen identity")
        validate_capture_receipt(receipt, expected_sha256=selection["receipt_sha256"], expected_wiki=wiki,
                                 expected_snapshot_sha256=digest)
        if receipt["fence_count"] or receipt["conflict_count"]:
            raise ValueError("snapshot receipt has fence or conflict")
        self.wiki, self.path, self.sha256, self.receipt = wiki, Path(raw_path), digest, receipt
        self.cutoff = self.capture_start = datetime.fromisoformat(receipt["capture_lower"]).astimezone(timezone.utc)
        self.capture_end = datetime.fromisoformat(receipt["capture_upper"]).astimezone(timezone.utc)

    def verify_file(self):
        path = self.path
        if any(part.is_symlink() for part in (path, *path.parents)) or not path.is_file():
            raise ValueError("snapshot missing or linked")
        sidecars = [Path(str(path) + suffix) for suffix in ("-wal", "-shm", "-journal")]
        if any(sidecar.exists() or sidecar.is_symlink() for sidecar in sidecars):
            raise ValueError("snapshot has a journal sidecar")
        before = path.stat()
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        after = path.stat()
        def identity(stat):
            return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns
        if digest != self.sha256 or after.st_size != self.receipt["snapshot_bytes"] or identity(before) != identity(after):
            raise ValueError("snapshot checksum mismatch")
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
            if db.execute("PRAGMA journal_mode").fetchone() != ("delete",):
                raise ValueError("snapshot journal mode is not self-contained")
        return identity(after)


class FrozenContinuityReader:
    def __init__(self, allowlist):
        self.allowlist = frozenset(allowlist)
        self.selections = {}
        try:
            raw = os.environ.get("HISTORY_FROZEN_SNAPSHOTS")
            digest = os.environ.get("HISTORY_FROZEN_SNAPSHOTS_SHA256")
            if os.environ.get("HISTORY_FROZEN_MAX_CONCURRENCY", "1") != "1":
                raise ValueError("unsupported frozen concurrency")
            if not isinstance(raw, str) or not isinstance(digest, str) or not HEX.fullmatch(digest):
                raise ValueError("frozen selection unavailable")
            values = json.loads(raw, object_pairs_hook=unique_object)
            canonical = json.dumps(values, sort_keys=True, separators=(",", ":")).encode("utf-8")
            if (not isinstance(values, dict) or not values or hashlib.sha256(canonical).hexdigest() != digest
                    or not set(values).issubset(self.allowlist)):
                raise ValueError("invalid trusted frozen selection")
            self.selections = {wiki: FrozenMetadata(wiki, value) for wiki, value in values.items()}
        except (TypeError, ValueError, RecursionError, OverflowError):
            self.selections = {}

    def query(self, request, wiki, start, end, period=None):
        if wiki not in self.allowlist:
            raise error(422, "INVALID_QUERY", "wiki must be in WIKI_ALLOWLIST")
        selection = self.selections.get(wiki)
        if not selection:
            raise error(503, "DEPENDENCY_UNAVAILABLE", "Frozen snapshot is unavailable")
        reader = ContinuityReader(self.allowlist)
        reader.paths, reader.postgres_dsn, reader.configuration_error = {wiki: str(selection.path)}, None, None
        start, end = reader.validate_query(request, wiki, start, end, period)
        try:
            scope = datetime.fromtimestamp(selection.receipt["scope_start"], timezone.utc)
        except (ValueError, OSError, OverflowError):
            raise error(503, "DEPENDENCY_UNAVAILABLE", "Frozen scope is invalid") from None
        if not scope <= start < end <= selection.cutoff:
            raise error(422, "INVALID_QUERY", "Range must lie inside frozen snapshot cutoff")
        now = continuity.utc_now()
        if now < selection.capture_end:
            raise error(503, "DEPENDENCY_UNAVAILABLE", "Frozen capture clock is invalid")
        if not _FROZEN_SLOT.acquire(blocking=False):
            raise error(503, "CAPACITY_EXCEEDED", "Frozen snapshot reader is busy")
        try:
            before = selection.verify_file()
            result = reader.query(request, wiki, start, end, period, as_of_override=selection.cutoff)
            if (result.wiki != selection.receipt["wiki"]
                    or result.scope_start.timestamp() != selection.receipt["scope_start"]
                    or result.tx.timestamp() != selection.receipt["tx"]
                    or result.generation != selection.receipt["generation"]):
                raise ValueError("snapshot state differs from capture receipt")
            if selection.verify_file() != before:
                raise ValueError("snapshot changed during query")
        except (OSError, sqlite3.Error, TypeError, ValueError, OverflowError):
            raise error(503, "DEPENDENCY_UNAVAILABLE", "Frozen snapshot is unavailable or invalid") from None
        finally:
            _FROZEN_SLOT.release()
        values = result.model_dump()
        values.pop("as_of")
        snapshot_lag = values.pop("lag_seconds")
        return {**values, "source_mode": "frozen", "is_live": False,
                "snapshot_cutoff": selection.cutoff, "capture_start": selection.capture_start,
                "capture_end": selection.capture_end, "server_now": now,
                "cutoff_semantics": "event_time_upper_bound", "snapshot_backfill_lag_seconds": snapshot_lag,
                "snapshot_age_seconds_min": (now - selection.capture_end).total_seconds(),
                "snapshot_age_seconds_max": (now - selection.capture_start).total_seconds()}


class FrozenContinuityResponse(BaseModel):
    wiki: str
    scope_start: AwareDatetime
    tx: AwareDatetime
    segments: list[ContinuitySegment] = Field(max_length=MAX_SEGMENTS)
    policy_version: Literal[1]
    generation: Count
    revision_count: Count
    conflict_count: Count
    source_mode: Literal["frozen"]
    is_live: Literal[False]
    snapshot_cutoff: AwareDatetime
    cutoff_semantics: Literal["event_time_upper_bound"]
    capture_start: AwareDatetime
    capture_end: AwareDatetime
    server_now: AwareDatetime
    snapshot_backfill_lag_seconds: float = Field(ge=0, allow_inf_nan=False)
    snapshot_age_seconds_min: float = Field(ge=0)
    snapshot_age_seconds_max: float = Field(ge=0)


class FrozenContinuousRevisionsResponse(FrozenContinuityResponse):
    period: Period
    data: list[ContinuousRevisionBucket] = Field(max_length=MAX_BUCKETS)


router = APIRouter(prefix="/api/v2/history", responses={
    status: {"model": ContinuityErrorResponse} for status in (404, 422, 503)
})


@router.get("/frozen-continuity", response_model=FrozenContinuityResponse)
def frozen_continuity(request: Request, wiki: Wiki, start: datetime, end: datetime):
    return request.app.state.frozen_continuity_reader.query(request, wiki, start, end)


@router.get("/frozen-continuous-revisions", response_model=FrozenContinuousRevisionsResponse)
def frozen_continuous_revisions(request: Request, wiki: Wiki, start: datetime, end: datetime,
                                period: Period = "day"):
    return request.app.state.frozen_continuity_reader.query(request, wiki, start, end, period)
