"""Read-only HTTP access to durable continuity, separate from frozen publications."""

import calendar
import json
import math
import os
import re
import sqlite3
from datetime import datetime, timezone
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import AwareDatetime, BaseModel, Field

from api.app.continuity_postgres import PostgresContinuityStore, PostgresUnavailable

MAX_QUERY_MONTHS = 24
MAX_SEGMENTS = 100_000
MAX_BUCKETS = 733
Status = Literal["full", "data", "gap"]
Period = Literal["day", "week", "month"]
Count = Annotated[int, Field(strict=True, ge=0)]
Wiki = Annotated[str, Query(min_length=2, max_length=64, pattern=r"^[a-z][a-z0-9_]*$")]
ISO_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:[Zz]|[+-]\d{2}:\d{2})"
)


class ContinuitySegment(BaseModel):
    start: AwareDatetime
    end: AwareDatetime
    status: Status


class ContinuityResponse(BaseModel):
    wiki: str
    scope_start: AwareDatetime
    tx: AwareDatetime
    as_of: AwareDatetime
    lag_seconds: Annotated[float, Field(ge=0, allow_inf_nan=False)]
    segments: Annotated[list[ContinuitySegment], Field(max_length=MAX_SEGMENTS)]
    policy_version: Literal[1]
    generation: Count
    revision_count: Count
    conflict_count: Count


class ContinuityScopeResponse(BaseModel):
    wiki: str
    scope_start: AwareDatetime
    tx: AwareDatetime
    as_of: AwareDatetime
    generation: Count
    policy_version: Literal[1]


class ContinuousRevisionBucket(BaseModel):
    bucket_start: AwareDatetime
    bucket_end: AwareDatetime
    interval_start: AwareDatetime
    interval_end: AwareDatetime
    revision_count: Count | None
    observed_revision_count: Count
    coverage: Status


class ContinuousRevisionsResponse(ContinuityResponse):
    period: Period
    data: Annotated[list[ContinuousRevisionBucket], Field(max_length=MAX_BUCKETS)]


class ContinuityErrorDetail(BaseModel):
    code: Literal["INVALID_QUERY", "HISTORY_NOT_FOUND", "DEPENDENCY_UNAVAILABLE", "CAPACITY_EXCEEDED"]
    message: str
    source: Literal["history_continuity"] = "history_continuity"


class ContinuityErrorResponse(BaseModel):
    detail: ContinuityErrorDetail


def error(status, code, message):
    return HTTPException(status, {"code": code, "message": message, "source": "history_continuity"})


def utc_now():
    return datetime.now(timezone.utc)


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate configuration key")
        result[key] = value
    return result


class ContinuityReader:
    def __init__(self, allowlist):
        self.allowlist = frozenset(allowlist)
        self.paths = {}
        self.postgres_dsn = os.environ.get("HISTORY_CONTINUITY_POSTGRES_DSN")
        self.configuration_error = "Continuity databases are not configured"
        raw = os.environ.get("HISTORY_CONTINUITY_DATABASES")
        if self.postgres_dsn is not None:
            if raw is not None or not self.postgres_dsn.strip() or "\x00" in self.postgres_dsn:
                self.configuration_error = "Invalid continuity backend configuration"
                return
            self.paths = {wiki: None for wiki in self.allowlist}
            self.configuration_error = None
            return
        if raw is None:
            return
        try:
            paths = json.loads(raw, object_pairs_hook=unique_object)
            if not isinstance(paths, dict) or not paths:
                raise ValueError("expected nonempty wiki map")
            for wiki, path in paths.items():
                if (wiki not in self.allowlist or not re.fullmatch(r"[a-z][a-z0-9_]{1,63}", wiki)
                        or not isinstance(path, str) or not path.strip()
                        or path.lower().startswith("file:") or "\x00" in path):
                    raise ValueError("invalid database selection")
            self.paths = paths
            self.configuration_error = None
        except (ValueError, TypeError, RecursionError):
            self.configuration_error = "Invalid HISTORY_CONTINUITY_DATABASES configuration"

    def validate_query(self, request, wiki, start, end, period=None, *, extra=frozenset()):
        allowed = {"wiki", "start", "end"} | ({"period"} if period is not None else set()) | set(extra)
        if any(key not in allowed or len(request.query_params.getlist(key)) != 1
               for key in request.query_params):
            raise error(422, "INVALID_QUERY", "Unknown or repeated continuity query parameter")
        if wiki not in self.allowlist:
            raise error(422, "INVALID_QUERY", "wiki must be in WIKI_ALLOWLIST")
        for name, value in (("start", start), ("end", end)):
            if not ISO_TIMESTAMP.fullmatch(request.query_params.get(name, "")) or value.tzinfo is None:
                raise error(422, "INVALID_QUERY", "start and end require ISO timestamps with timezone")
        start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
        try:
            last_year = start.year + MAX_QUERY_MONTHS // 12
            last = start.replace(year=last_year, day=min(
                start.day, calendar.monthrange(last_year, start.month)[1]))
        except ValueError:
            last = datetime.max.replace(tzinfo=timezone.utc)
        if not start < end <= last:
            raise error(422, "INVALID_QUERY", "Range must be nonempty and at most 24 calendar months")
        return start, end

    def scope(self, request, wiki):
        if (wiki is None or not re.fullmatch(r"[a-z][a-z0-9_]{1,63}", wiki)
                or wiki not in self.allowlist or set(request.query_params) != {"wiki"}
                or len(request.query_params.getlist("wiki")) != 1):
            raise error(422, "INVALID_QUERY", "Provide one allowed wiki only")
        as_of = utc_now()
        if self.configuration_error or self.postgres_dsn is not None:
            raise error(503, "DEPENDENCY_UNAVAILABLE", "SQLite continuity is unavailable")
        if wiki not in self.paths:
            raise error(404, "HISTORY_NOT_FOUND", "No continuity database selected for this wiki")
        try:
            from ingestion.collector.app.history_continuity import (
                ContinuityConflict,
                ContinuityStore,
            )
        except ImportError:
            raise error(503, "DEPENDENCY_UNAVAILABLE", "Continuity reader is unavailable") from None
        try:
            with ContinuityStore(self.paths[wiki], readonly=True) as store:
                with store.db:
                    store.db.execute("BEGIN")
                    store._check_fence(wiki)
                    scope, tx, generation = store._state(wiki)
                    if store.db.execute("SELECT 1 FROM conflicts WHERE wiki=? LIMIT 1", (wiki,)).fetchone():
                        raise ContinuityConflict("source conflict")
                    if (type(scope) not in (int, float) or type(tx) not in (int, float)
                            or not math.isfinite(scope) or not math.isfinite(tx)
                            or type(generation) is not int or generation < 0
                            or as_of.tzinfo is None or as_of.utcoffset() is None):
                        raise ValueError("invalid scope metadata")
                    scope, tx = (datetime.fromtimestamp(value, timezone.utc) for value in (scope, tx))
                    if not scope <= tx <= as_of:
                        raise ValueError("invalid scope bounds")
                    return ContinuityScopeResponse(wiki=wiki, scope_start=scope, tx=tx, as_of=as_of,
                                                   generation=generation, policy_version=1)
        except (ContinuityConflict, KeyError, OSError, TypeError, ValueError,
                OverflowError, sqlite3.Error):
            raise error(503, "DEPENDENCY_UNAVAILABLE", "Continuity state is unavailable or invalid") from None

    def query(self, request, wiki, start, end, period=None, *, as_of_override=None):
        start, end = self.validate_query(request, wiki, start, end, period)
        as_of = utc_now() if as_of_override is None else as_of_override
        if self.configuration_error:
            raise error(503, "DEPENDENCY_UNAVAILABLE", self.configuration_error)
        if wiki not in self.paths:
            raise error(404, "HISTORY_NOT_FOUND", "No continuity database selected for this wiki")
        try:
            from ingestion.collector.app.history_continuity import (
                ContinuityConflict,
                ContinuityStore,
            )

            store = (PostgresContinuityStore(self.postgres_dsn) if self.postgres_dsn is not None
                     else ContinuityStore(self.paths[wiki], readonly=True))
        except (ImportError, OSError, ValueError, sqlite3.Error, PostgresUnavailable):
            raise error(503, "DEPENDENCY_UNAVAILABLE", "Continuity database is unavailable") from None
        try:
            with store:
                scope, frontier = store.frontier(wiki)
                if as_of < frontier:
                    raise error(503, "DEPENDENCY_UNAVAILABLE", "Server clock is behind continuity tx")
                if not scope <= start < end <= as_of:
                    raise error(422, "INVALID_QUERY", "Range must lie inside scope_start and as_of")
                try:
                    result = (store.read(wiki, start, end, as_of) if period is None
                              else store.series(wiki, start, end, as_of, period=period))
                except ContinuityConflict:
                    raise error(503, "DEPENDENCY_UNAVAILABLE",
                                "Continuity data is unavailable during reconciliation or unresolved conflicts") from None
                except ValueError:
                    if as_of < store.frontier(wiki)[1]:
                        raise error(503, "DEPENDENCY_UNAVAILABLE", "Server clock is behind continuity tx")
                    raise error(422, "INVALID_QUERY", "Invalid or excessive continuity range") from None
                model = ContinuityResponse if period is None else ContinuousRevisionsResponse
                response = model.model_validate(result)
                if (response.wiki != wiki or response.as_of != as_of
                        or not response.scope_start <= response.tx <= as_of
                        or response.scope_start > start
                        or not math.isclose(response.lag_seconds,
                                            (as_of - response.tx).total_seconds(),
                                            rel_tol=0, abs_tol=0.000001)):
                    raise ValueError("inconsistent continuity metadata")
                cursor = start
                for segment in response.segments:
                    if segment.start != cursor or not segment.start < segment.end <= end:
                        raise ValueError("invalid continuity segments")
                    cursor = segment.end
                if cursor != end:
                    raise ValueError("incomplete continuity segments")
                return response
        except KeyError:
            raise error(404, "HISTORY_NOT_FOUND", "No continuity state for this wiki") from None
        except (OSError, TypeError, ValueError, OverflowError, sqlite3.Error, PostgresUnavailable):
            raise error(503, "DEPENDENCY_UNAVAILABLE", "Continuity state is unavailable or invalid") from None


router = APIRouter(prefix="/api/v1/history", responses={
    status: {"model": ContinuityErrorResponse} for status in (404, 422, 503)
})

scope_router = APIRouter(prefix="/api/v2/history", responses={
    status: {"model": ContinuityErrorResponse} for status in (404, 422, 503)
})


@scope_router.get("/continuity-scope", response_model=ContinuityScopeResponse)
def continuity_scope(request: Request, response: Response, wiki: str | None = None):
    """Locate one SQLite snapshot's managed scope; never caches or asserts completeness."""
    response.headers['Cache-Control'] = 'no-store'
    try:
        return request.app.state.continuity_reader.scope(request, wiki)
    except HTTPException as exc:
        exc.headers = {**(exc.headers or {}), 'Cache-Control': 'no-store'}
        raise


@router.get("/continuity", response_model=ContinuityResponse)
def continuity(request: Request, wiki: Wiki, start: datetime, end: datetime):
    """Read full/data/gap segments from one committed generation with a fixed server UTC as_of."""
    return request.app.state.continuity_reader.query(request, wiki, start, end)


@router.get("/continuous-revisions", response_model=ContinuousRevisionsResponse)
def continuous_revisions(request: Request, wiki: Wiki, start: datetime, end: datetime,
                         period: Period = "day"):
    """Read observed revision buckets and continuity from one generation; gap counts are unknown."""
    return request.app.state.continuity_reader.query(request, wiki, start, end, period)
