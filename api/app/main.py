"""FastAPI application serving Cassandra-backed activity, trends, suspicious edits and events."""

import logging
import re
from collections.abc import Callable
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Path, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from wikipulse_core.config import Settings
from wikipulse_core.logging import configure_logging
from wikipulse_core.serving import (
    MAX_ACTIVITY_RANGE_MINUTES,
    MAX_SUSPICIOUS_MINUTES,
    TREND_WINDOW,
    CapacityExceeded,
    CassandraActivityStore,
    RiskReason,
)

from api.app.continuity import ContinuityReader
from api.app.continuity import router as continuity_router
from api.app.continuity import scope_router as continuity_scope_router
from api.app.continuous_pages import router as continuous_pages_router
from api.app.continuous_pages import serving_postgres
from api.app.frozen_continuity import FrozenContinuityReader
from api.app.frozen_continuity import router as frozen_continuity_router
from api.app.history import HistoryStore
from api.app.hourly import router as hourly_router
from api.app.history_models import (
    HistoryCoverage,
    HistoryPages,
    HistoryRecoveryJobs,
    HistoryRevisions,
)
from api.app.models import (
    ActivityEnvelope,
    ErrorResponse,
    EventEnvelope,
    HealthResponse,
    PageActivityEnvelope,
    SuspiciousEditEnvelope,
    TrendEnvelope,
    TrendV2Envelope,
)

logger = logging.getLogger(__name__)

WikiParam = Annotated[str, Query(
    min_length=2, max_length=64, pattern=r"^[a-z][a-z0-9_]*$",
    description="Wiki in WIKI_ALLOWLIST, e.g. enwiki.",
)]
LimitParam = Annotated[int, Query(ge=1, le=100, description="Maximum rows returned.")]
WindowParam = Annotated[datetime | None, Query(
    description="Timezone-aware ISO window start; omitted means the latest window.",
)]
QUERY_ERRORS = {422: {"model": ErrorResponse}, 503: {"model": ErrorResponse}}


def api_error(status: int, code: str, message: str, **extra) -> HTTPException:
    return HTTPException(status_code=status, detail={"code": code, "message": message, **extra})


def invalid_query(name: str, message: str) -> HTTPException:
    return api_error(422, "INVALID_QUERY", message, fields=[{"name": name, "message": message}])


def create_app(
    settings: Settings | None = None,
    store_factory: Callable[[Settings], CassandraActivityStore] = CassandraActivityStore,
) -> FastAPI:
    settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        configure_logging("api")
        application.state.history_store = HistoryStore()
        application.state.continuity_reader = ContinuityReader(settings.wiki_allowlist)
        application.state.policy2_postgres = serving_postgres(settings.wiki_allowlist)
        application.state.frozen_continuity_reader = FrozenContinuityReader(settings.wiki_allowlist)
        store = store_factory(settings)
        application.state.activity_store = store
        try:
            try:
                store.health()
            except Exception:
                # Start unready so an outage is observable through HTTP 503 and can recover.
                logger.warning("Cassandra is unavailable during API startup")
            yield
        finally:
            store.close()

    application = FastAPI(title="WikiPulse API", version="0.2.0", lifespan=lifespan)
    application.include_router(continuity_router)
    application.include_router(continuity_scope_router)
    application.include_router(continuous_pages_router)
    application.include_router(frozen_continuity_router)
    application.state.hourly_wikis = settings.wiki_allowlist
    application.state.hourly_mode = settings.pipeline_mode
    application.include_router(hourly_router)

    @application.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        # Same shape as every other error instead of FastAPI's default list.
        fields = [
            {"name": str(error["loc"][-1]), "message": error["msg"]} for error in exc.errors()
        ]
        return JSONResponse(status_code=422, content={"detail": {
            "code": "INVALID_QUERY", "message": "Invalid query parameters", "fields": fields,
        }})

    def checked(wiki: str, window: datetime | None) -> datetime | None:
        if wiki not in settings.wiki_allowlist:
            raise invalid_query("wiki", "wiki must be in WIKI_ALLOWLIST")
        if window is not None and (window.tzinfo is None or window.utcoffset() is None):
            raise invalid_query("window", "window must include a UTC timezone")
        return window.astimezone(timezone.utc) if window is not None else None

    def query(request: Request, method: str, *args, **kwargs):
        try:
            return getattr(request.app.state.activity_store, method)(*args, **kwargs)
        except CapacityExceeded as exc:
            raise api_error(503, "CAPACITY_EXCEEDED", str(exc)) from exc
        except Exception as exc:
            logger.warning("Cassandra query failed: %s", method)
            raise api_error(
                503, "DEPENDENCY_UNAVAILABLE", "Cassandra is unavailable", source="cassandra"
            ) from exc

    def now() -> datetime:
        return datetime.now(timezone.utc)

    @application.get(
        "/health", response_model=HealthResponse, responses={503: {"model": HealthResponse}}
    )
    def health(request: Request, response: Response) -> HealthResponse:
        try:
            ready = request.app.state.activity_store.health()
        except Exception:
            ready = False
        if not ready:
            response.status_code = 503
        return HealthResponse(
            status="ok" if ready else "unavailable",
            pipeline_mode=settings.pipeline_mode,
            dependencies={"cassandra": "ready" if ready else "unavailable"},
        )

    @application.get("/api/v1/activity", response_model=ActivityEnvelope, responses=QUERY_ERRORS)
    def activity(
        request: Request,
        wiki: WikiParam = "enwiki",
        window: WindowParam = None,
        limit: LimitParam = 20,
    ) -> ActivityEnvelope:
        """One-minute activity windows of a wiki, newest first; one window when `window` is set."""
        window = checked(wiki, window)
        rows = query(request, "get_activity", wiki, window=window, limit=limit)
        return ActivityEnvelope(data=rows, generated_at=now(), pipeline_mode=settings.pipeline_mode)

    @application.get(
        "/api/v1/activity/range", response_model=ActivityEnvelope, responses=QUERY_ERRORS
    )
    def activity_range(
        request: Request, start: datetime, end: datetime, wiki: WikiParam = "enwiki"
    ) -> ActivityEnvelope:
        """Activity windows within a UTC-minute-aligned half-open range, up to 120 minutes."""
        iso_timestamp = re.compile(
            r"\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?"
            r"(?:[Zz]|[+-]\d{2}:\d{2})"
        )
        for name in ("start", "end"):
            if not iso_timestamp.fullmatch(request.query_params.get(name, "")):
                raise invalid_query(name, "timestamp must use ISO 8601 with a timezone")
        start = checked(wiki, start)
        end = checked(wiki, end)
        if start.second or start.microsecond or end.second or end.microsecond:
            raise invalid_query("start/end", "start and end must align to UTC minutes")
        if not timedelta(0) < end - start <= timedelta(minutes=MAX_ACTIVITY_RANGE_MINUTES):
            raise invalid_query("start/end", "range must be between one and 120 minutes")
        rows = query(request, "get_activity_range", wiki, start, end)
        return ActivityEnvelope(data=rows, generated_at=now(), pipeline_mode=settings.pipeline_mode)

    @application.get("/api/v1/trends", response_model=TrendEnvelope, responses=QUERY_ERRORS)
    def trends(
        request: Request,
        wiki: WikiParam = "enwiki",
        window: WindowParam = None,
        limit: LimitParam = 20,
    ) -> TrendEnvelope:
        """Top pages of one 5-minute window; the latest window when `window` is omitted."""
        window = checked(wiki, window)
        start, rows = query(request, "get_trends", wiki, window=window, limit=limit)
        return TrendEnvelope(
            data=rows,
            window_start=start,
            window_end=start + TREND_WINDOW if start else None,
            generated_at=now(),
            pipeline_mode=settings.pipeline_mode,
        )

    @application.get("/api/v2/trends", response_model=TrendV2Envelope, responses=QUERY_ERRORS)
    def trends_v2(
        request: Request,
        wiki: WikiParam = "enwiki",
        duration_minutes: Annotated[int, Query()] = 5,
        window_start: WindowParam = None,
        namespace: int | None = None,
        limit: LimitParam = 20,
    ) -> TrendV2Envelope:
        """Provisional full-partition ranking, filtered by namespace before Top-N."""
        if duration_minutes not in (5, 15, 30, 60):
            raise invalid_query("duration_minutes", "duration must be 5, 15, 30 or 60 minutes")
        if window_start is not None and not re.fullmatch(
            r"\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:[Zz]|[+-]\d{2}:\d{2})",
            request.query_params.get("window_start", ""),
        ):
            raise invalid_query("window_start", "timestamp must use ISO 8601 with a timezone")
        window_start = checked(wiki, window_start)
        if window_start is not None and (window_start.second or window_start.microsecond):
            raise invalid_query("window_start", "window_start must align to UTC minutes")
        if window_start is None:
            if settings.pipeline_mode == "LIVE":
                anchor = now().replace(second=0, microsecond=0)
            else:
                activity = query(request, "get_activity", wiki, window=None, limit=1)
                if not activity:
                    return TrendV2Envelope(data=[], window_start=None, window_end=None,
                                           duration_minutes=duration_minutes, namespace=namespace,
                                           generated_at=now(), pipeline_mode=settings.pipeline_mode)
                anchor = activity[0]["window_end"]
                if anchor.tzinfo is None:
                    anchor = anchor.replace(tzinfo=timezone.utc)
                anchor = anchor.astimezone(timezone.utc)
                if anchor.second or anchor.microsecond:
                    raise api_error(503, "DEPENDENCY_UNAVAILABLE", "Invalid activity anchor")
            window_start = anchor - timedelta(minutes=duration_minutes)
        start, rows = query(request, "get_trends_v2", wiki, duration_minutes,
                            window_start, namespace, limit)
        return TrendV2Envelope(data=rows, window_start=start,
                               window_end=start + timedelta(minutes=duration_minutes) if start else None,
                               duration_minutes=duration_minutes, namespace=namespace,
                               generated_at=now(), pipeline_mode=settings.pipeline_mode)

    @application.get("/api/v2/trends/page-activity", response_model=PageActivityEnvelope,
                     responses=QUERY_ERRORS)
    def page_activity(
        request: Request,
        start: datetime,
        end: datetime,
        page_key: Annotated[list[str], Query(min_length=1, max_length=5)],
        wiki: WikiParam = "enwiki",
    ) -> PageActivityEnvelope:
        """Sparse observed one-minute page edits; absent minutes are unknown."""
        pattern = (r"\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?"
                   r"(?:[Zz]|[+-]\d{2}:\d{2})")
        for name in ("start", "end"):
            if not re.fullmatch(pattern, request.query_params.get(name, "")):
                raise invalid_query(name, "timestamp must use ISO 8601 with a timezone")
        if len(set(page_key)) != len(page_key) or any(not key.strip() or len(key) > 512 for key in page_key):
            raise invalid_query("page_key", "provide one to five distinct nonempty page keys")
        start, end = checked(wiki, start), checked(wiki, end)
        if (start.second or start.microsecond or end.second or end.microsecond
                or not timedelta(0) < end - start <= timedelta(minutes=60)):
            raise invalid_query("start/end", "range must align to UTC minutes and be at most 60 minutes")
        rows = query(request, "get_page_activity", wiki, page_key, start, end)
        return PageActivityEnvelope(data=rows, start=start, end=end, generated_at=now(),
                                    pipeline_mode=settings.pipeline_mode)

    @application.get(
        "/api/v1/suspicious-edits", response_model=SuspiciousEditEnvelope, responses=QUERY_ERRORS
    )
    def suspicious_edits(
        request: Request,
        wiki: WikiParam = "enwiki",
        window: WindowParam = None,
        minutes: Annotated[int, Query(
            ge=1, le=MAX_SUSPICIOUS_MINUTES, description="One-minute buckets to read."
        )] = 5,
        min_score: Annotated[int, Query(
            ge=0, le=100, description="Lowest risk_score returned."
        )] = 0,
        limit: LimitParam = 20,
        include_bots: Annotated[bool, Query(description="Include edits flagged as bot.")] = True,
        risk_reason: Annotated[RiskReason | None, Query(description="Filter by a risk signal.")] = None,
    ) -> SuspiciousEditEnvelope:
        """Edits of the last `minutes` one-minute buckets ending at `window` or the latest one."""
        window = checked(wiki, window)
        rows = query(
            request, "get_suspicious_edits", wiki,
            window=window, minutes=minutes, min_score=min_score, limit=limit,
            include_bots=include_bots, risk_reason=risk_reason,
        )
        return SuspiciousEditEnvelope(
            data=rows, generated_at=now(), pipeline_mode=settings.pipeline_mode
        )

    @application.get(
        "/api/v1/events/{event_id}",
        response_model=EventEnvelope,
        responses={404: {"model": ErrorResponse}, 503: {"model": ErrorResponse}},
    )
    def event(
        request: Request, event_id: Annotated[str, Path(min_length=1, max_length=256)]
    ) -> EventEnvelope:
        """Detail of one Silver event, kept 7 days; 404 EVENT_NOT_FOUND when absent or expired."""
        row = query(request, "get_event", event_id)
        if row is None:
            raise api_error(404, "EVENT_NOT_FOUND", "No event with this event_id")
        return EventEnvelope(data=row, generated_at=now(), pipeline_mode=settings.pipeline_mode)

    history_errors = {**QUERY_ERRORS, 404: {"model": ErrorResponse}}

    @application.get("/api/v1/history/revisions", response_model=HistoryRevisions,
                     responses=history_errors)
    def history_revisions(request: Request, wiki: WikiParam,
                          start: datetime | None = None, end: datetime | None = None,
                          period: Literal["day", "week", "month"] = "day"):
        """Query frozen observed eligible revision counts; UTC day boundaries or publication bounds."""
        checked(wiki, None)
        return request.app.state.history_store.selected(wiki).response(start, end, period)

    @application.get("/api/v1/history/pages", response_model=HistoryPages, responses=history_errors)
    def history_pages(request: Request, wiki: WikiParam, start: datetime, end: datetime,
                      limit: LimitParam = 20):
        """Rank eligible observed revisions with known page IDs in a frozen publication."""
        checked(wiki, None)
        return request.app.state.history_store.pages(wiki, start, end, limit)

    @application.get("/api/v1/history/coverage", response_model=HistoryCoverage,
                     responses=history_errors)
    def history_coverage(request: Request, wiki: WikiParam,
                         start: datetime | None = None, end: datetime | None = None):
        """Read frozen unverified/gap evidence; successful recovery never establishes completeness."""
        checked(wiki, None)
        return request.app.state.history_store.selected(wiki).response(start, end)

    @application.get("/api/v1/history/recovery-jobs", response_model=HistoryRecoveryJobs,
                     responses=QUERY_ERRORS)
    def history_recovery_jobs(request: Request, wiki: WikiParam, start: datetime, end: datetime,
                              limit: LimitParam = 20):
        """Observe overlapping recovery jobs in a bounded read-only registry transaction."""
        checked(wiki, None)
        return request.app.state.history_store.jobs(wiki, start, end, limit)

    return application


app = create_app()
