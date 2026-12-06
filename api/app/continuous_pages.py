"""Observed policy-2 history from a single committed snapshot."""
import calendar
import json
import math
import os
import re
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import AwareDatetime, BaseModel, Field

from api.app import continuity
from api.app.continuity import (
    ContinuityErrorResponse,
    ContinuousRevisionsResponse,
    Wiki,
    error,
)


class PageScope(BaseModel):
    wiki: str
    scope_start: AwareDatetime
    tx: AwareDatetime
    as_of: AwareDatetime
    generation: Annotated[int, Field(ge=1)]
    policy_version: int = 2


class PageRow(BaseModel):
    page_id: Annotated[int, Field(gt=0)]
    revision_count: Annotated[int, Field(gt=0)]


class Pages(PageScope):
    start: AwareDatetime
    end: AwareDatetime
    observed_revision_count: Annotated[int, Field(ge=0)]
    indexed_revision_count: Annotated[int, Field(ge=0)]
    missing_page_id_count: Annotated[int, Field(ge=0)]
    data: list[PageRow]


LivePeriod = Literal['minute', '5min', '15min', 'hour', 'day', 'week', 'month']
SUBDAY_MINUTES = {'minute': 1, '5min': 5, '15min': 15, 'hour': 60}
MAX_BUCKETS = 733


class RevisionsV2(ContinuousRevisionsResponse):
    policy_version: Literal[2] = 2
    period: LivePeriod


def serving_postgres(allowlist):
    raw = os.environ.get('HISTORY_CONTINUITY_POLICY2_POSTGRES')
    if raw is None:
        return {}
    try:
        selected = json.loads(raw, object_pairs_hook=continuity.unique_object)
        if not isinstance(selected, dict) or not selected or set(selected) - set(allowlist):
            raise ValueError('invalid policy-2 wiki selection')
        for connection in selected.values():
            if (not isinstance(connection, dict) or set(connection) != {'dsn', 'schema'}
                    or not isinstance(connection['dsn'], str) or not connection['dsn'].strip()
                    or '\x00' in connection['dsn'] or not isinstance(connection['schema'], str)
                    or not re.fullmatch(r'wp_[a-z0-9_]{1,60}', connection['schema'])):
                raise ValueError('invalid policy-2 PostgreSQL selection')
        return selected
    except (ValueError, TypeError, RecursionError):
        return None


@contextmanager
def _postgres_snapshot(selection, wiki):
    import psycopg

    from ingestion.collector.app.history_pg_serving import open_dashboard_snapshot

    try:
        with psycopg.connect(selection['dsn'], connect_timeout=5, autocommit=True) as db:
            with open_dashboard_snapshot(db, selection['schema'], wiki) as store:
                yield store, PageScope(wiki=wiki, scope_start=datetime.fromtimestamp(store.scope_start, timezone.utc),
                                       tx=datetime.fromtimestamp(store.tx, timezone.utc),
                                       as_of=store.as_of.astimezone(timezone.utc),
                                       generation=store.generation)
    except psycopg.Error:
        raise ValueError('PostgreSQL continuity is unavailable') from None


@contextmanager
def snapshot(request, wiki):
    reader = request.app.state.continuity_reader
    postgres = request.app.state.policy2_postgres
    if postgres is None:
        raise error(503, 'DEPENDENCY_UNAVAILABLE', 'Continuity state is unavailable or invalid')
    try:
        if wiki in postgres:
            with _postgres_snapshot(postgres[wiki], wiki) as selected:
                yield selected
            return
        if postgres and reader.postgres_dsn is None and 'HISTORY_CONTINUITY_DATABASES' not in os.environ:
            raise error(404, 'HISTORY_NOT_FOUND', 'No continuity database selected for this wiki')
        with _sqlite_snapshot(reader, wiki) as selected:
            yield selected
    except HTTPException:
        raise
    except (ImportError, OSError, sqlite3.Error, KeyError, TypeError, ValueError, OverflowError):
        raise error(503, 'DEPENDENCY_UNAVAILABLE', 'Continuity state is unavailable or invalid') from None


@contextmanager
def _sqlite_snapshot(reader, wiki):
    if reader.configuration_error or reader.postgres_dsn is not None:
        raise error(503, 'DEPENDENCY_UNAVAILABLE', 'SQLite continuity is unavailable')
    if wiki not in reader.paths:
        raise error(404, 'HISTORY_NOT_FOUND', 'No continuity database selected for this wiki')
    from ingestion.collector.app.history_continuity import ContinuityStore

    with ContinuityStore(reader.paths[wiki], readonly=True) as store:
        with store.db:
            store.db.execute('BEGIN')
            if not store.db.execute("SELECT 1 FROM sqlite_master WHERE type='trigger' "
                                    "AND name='policy2_tx_monotonic'").fetchone():
                raise ValueError('monotonic policy unavailable')
            scope, tx, generation = store._state(wiki)
            fence = store.db.execute('SELECT frontier,query_start,query_end FROM reconciliation_fences '
                                     'WHERE wiki=?', (wiki,)).fetchone()
            blocks = store.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                      "AND name='policy2_blocks'").fetchone()
            if (not blocks or store.db.execute('SELECT 1 FROM policy2_blocks WHERE wiki=?', (wiki,)).fetchone()
                    or store.db.execute('SELECT 1 FROM conflicts WHERE wiki=?', (wiki,)).fetchone()):
                raise ValueError('continuity blocked')
            if (type(scope) not in (int, float) or type(tx) not in (int, float)
                    or not math.isfinite(scope) or not math.isfinite(tx)
                    or type(generation) is not int or generation < 1 or scope > tx):
                raise ValueError('invalid continuity state')
            if fence is not None and (fence[0] != tx or fence[1] != tx or fence[2] <= tx):
                raise ValueError('unsafe fence')
            as_of = continuity.utc_now()
            if as_of.tzinfo is None or as_of.utcoffset() is None or tx > as_of.timestamp():
                raise ValueError('invalid server clock')
            yield SqliteSnapshot(store.db, wiki, fence[2] if fence else None, as_of), PageScope(
                wiki=wiki, scope_start=datetime.fromtimestamp(scope, timezone.utc),
                tx=datetime.fromtimestamp(tx, timezone.utc), as_of=as_of, generation=generation)


router = APIRouter(prefix='/api/v2/history', responses={
    status: {'model': ContinuityErrorResponse} for status in (404, 422, 503)
})


@router.get('/continuous-pages-scope', response_model=PageScope)
def pages_scope(request: Request, response: Response, wiki: str | None = None):
    """Locate the observed canonical scope without asserting post-frontier completeness."""
    response.headers['Cache-Control'] = 'no-store'
    try:
        reader = request.app.state.continuity_reader
        if (wiki is None or not re.fullmatch(r'[a-z][a-z0-9_]{1,63}', wiki) or wiki not in reader.allowlist
                or set(request.query_params) != {'wiki'} or len(request.query_params.getlist('wiki')) != 1):
            raise error(422, 'INVALID_QUERY', 'Provide one allowed wiki only')
        with snapshot(request, wiki) as (_, scope):
            return scope
    except HTTPException as exc:
        exc.headers = {**(exc.headers or {}), 'Cache-Control': 'no-store'}
        raise


@router.get('/continuous-pages', response_model=Pages)
def pages(request: Request, response: Response, wiki: Wiki, start: datetime, end: datetime,
          limit: Annotated[int, Query(ge=1, le=100)] = 20):
    """Rank observed revisions with known page IDs from one committed snapshot."""
    response.headers['Cache-Control'] = 'no-store'
    try:
        reader = request.app.state.continuity_reader
        start, end = reader.validate_query(request, wiki, start, end, extra={'limit'})
        with snapshot(request, wiki) as (store, scope):
            if not scope.scope_start <= start < end <= scope.as_of:
                raise error(422, 'INVALID_QUERY', 'Range must lie within the managed scope')
            observed, indexed, rows = store.pages(start.timestamp(), end.timestamp(), limit)
            return Pages(**scope.model_dump(), start=start, end=end, observed_revision_count=observed,
                         indexed_revision_count=indexed, missing_page_id_count=observed-indexed,
                         data=[PageRow(page_id=page_id, revision_count=count)
                               for page_id, count in rows])
    except HTTPException as exc:
        exc.headers = {**(exc.headers or {}), 'Cache-Control': 'no-store'}
        raise


def _observed_count(db, wiki, start, end):
    first, last = math.ceil(start / 60) * 60, math.floor(end / 60) * 60
    if first >= last:
        return db.execute('SELECT count(*) FROM revisions WHERE wiki=? AND event_time>=? AND event_time<?',
                          (wiki, start, end)).fetchone()[0]
    total = db.execute('SELECT coalesce(sum(count),0) FROM minutes WHERE wiki=? AND minute>=? AND minute<?',
                       (wiki, first, last)).fetchone()[0]
    for left, right in ((start, first), (last, end)):
        if left < right:
            total += db.execute('SELECT count(*) FROM revisions WHERE wiki=? AND event_time>=? AND event_time<?',
                                (wiki, left, right)).fetchone()[0]
    return total


class SqliteSnapshot:
    def __init__(self, db, wiki, fence_end, as_of):
        self.db, self.wiki, self.fence_end, self.as_of = db, wiki, fence_end, as_of

    @property
    def has_gaps(self):
        return bool(self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                    "AND name='policy2_observed_sse_gaps'").fetchone())

    @property
    def ledger_fresh(self):
        if not self.has_gaps:
            return True
        sync = self.db.execute('SELECT observed_at FROM policy2_observed_sse_sync WHERE wiki=?',
                               (self.wiki,)).fetchone()
        return (sync is not None and type(sync[0]) in (int, float) and math.isfinite(sync[0])
                and 0 <= self.as_of.timestamp() - sync[0] <= 120)

    def count(self, start, end):
        return _observed_count(self.db, self.wiki, start, end)

    def minutes(self, start, end):
        return (minute for (minute,) in self.db.execute(
            'SELECT minute FROM minutes WHERE wiki=? AND minute>=? AND minute<? ORDER BY minute',
            (self.wiki, start, end)))

    def gaps(self, start, end):
        if not self.has_gaps:
            return []
        rows = self.db.execute('SELECT start,end,cause FROM policy2_observed_sse_gaps WHERE wiki=? AND start<? '
                               'AND (end IS NULL OR end>?) ORDER BY start', (self.wiki, end, start)).fetchall()
        if any(cause not in {'sse_eof', 'sse_transport_error', 'collector_stopped'} for _, _, cause in rows):
            raise ValueError('invalid observed SSE gap')
        return [(left, right) for left, right, _ in rows]

    def pages(self, start, end, limit):
        rows = self.db.execute(
            'WITH grouped AS (SELECT page_id,count(*) AS n FROM revisions '
            'WHERE wiki=? AND event_time>=? AND event_time<? GROUP BY page_id), '
            'totals AS (SELECT coalesce(sum(n),0) AS observed, '
            'coalesce(sum(CASE WHEN page_id IS NOT NULL THEN n ELSE 0 END),0) AS indexed_n, '
            "coalesce(sum(CASE WHEN page_id IS NOT NULL AND (typeof(page_id)!='integer' "
            'OR page_id<=0) THEN n ELSE 0 END),0) AS invalid FROM grouped) '
            'SELECT totals.observed,totals.indexed_n,totals.invalid,grouped.page_id,grouped.n '
            'FROM totals LEFT JOIN grouped ON grouped.page_id IS NOT NULL '
            'ORDER BY grouped.n DESC,grouped.page_id ASC LIMIT ?', (self.wiki, start, end, limit)).fetchall()
        observed, indexed, invalid = rows[0][:3]
        if invalid or not 0 <= indexed <= observed:
            raise ValueError('invalid page metadata')
        return observed, indexed, [(page_id, count) for _, _, _, page_id, count in rows if page_id is not None]


def _series(store, scope, start, end, period):
    minutes = SUBDAY_MINUTES.get(period)
    step = None
    if minutes is not None:
        step = timedelta(minutes=minutes)
        stamp = start.replace(minute=start.minute // minutes * minutes, second=0, microsecond=0)
        if end - stamp > MAX_BUCKETS * step:
            raise error(503, 'CAPACITY_EXCEEDED', 'Too many continuity buckets')
    else:
        stamp = start.replace(hour=0, minute=0, second=0, microsecond=0)
        if period == 'month':
            stamp = stamp.replace(day=1)
        elif period == 'week':
            stamp -= timedelta(days=stamp.weekday())

    wiki, tx = scope.wiki, scope.tx.timestamp()
    lower, upper = start.timestamp(), end.timestamp()
    segments = []

    def append(left, right, status):
        if left >= right:
            return
        if segments and segments[-1][2] == status and segments[-1][1] == left:
            segments[-1] = (segments[-1][0], right, status)
        else:
            segments.append((left, right, status))
        if len(segments) > 100_000:
            raise error(503, 'CAPACITY_EXCEEDED', 'Too many continuity segments')

    append(lower, min(upper, tx), 'full')
    cursor = max(lower, tx)
    if store.fence_end is not None and cursor < upper:
        gap_end = min(upper, store.fence_end)
        append(cursor, gap_end, 'gap')
        cursor = max(cursor, gap_end)
    if cursor < upper:
        for minute in store.minutes(math.floor(cursor / 60) * 60, upper):
            append(cursor, min(upper, minute), 'gap')
            left, right = max(cursor, minute), min(upper, minute + 60)
            if left < right:
                has_data = (left == minute and right == minute + 60) or store.count(left, right) > 0
                append(left, right, 'data' if has_data else 'gap')
                cursor = right
        append(cursor, upper, 'gap')
    if upper > tx and not store.ledger_fresh:
        raise ValueError('SSE observations are stale')
    observed_gaps = store.gaps(max(lower, tx), upper)
    if observed_gaps:
        intervals = []
        for gap_start, gap_end in observed_gaps:
            if (type(gap_start) not in (int, float) or not math.isfinite(gap_start)
                    or (gap_end is not None and (type(gap_end) not in (int, float)
                        or not math.isfinite(gap_end) or gap_end <= gap_start))):
                raise ValueError('invalid observed SSE gap')
            intervals.append((max(gap_start, tx), upper if gap_end is None else gap_end))
        original, segments, index = segments, [], 0

        def observed_part(left, right):
            if left < right:
                append(left, right, 'data' if store.count(left, right) > 0 else 'gap')

        for left, right, status in original:
            if status != 'data':
                append(left, right, status)
                continue
            while index < len(intervals) and intervals[index][1] <= left:
                index += 1
            if index == len(intervals) or intervals[index][0] >= right:
                append(left, right, status)
                continue
            current, scan = left, index
            while scan < len(intervals) and intervals[scan][0] < right:
                gap_start, gap_end = intervals[scan]
                observed_part(current, min(right, max(current, gap_start)))
                append(max(current, gap_start), min(right, gap_end), 'gap')
                current = max(current, min(right, gap_end))
                scan += 1
            observed_part(current, right)
    if not segments:
        raise ValueError('empty continuity segments')

    rows, segment_index, total = [], 0, 0
    while stamp.timestamp() < upper:
        next_stamp = stamp + (step or timedelta(days=calendar.monthrange(stamp.year, stamp.month)[1]
                                              if period == 'month' else 7 if period == 'week' else 1))
        left, right = max(lower, stamp.timestamp()), min(upper, next_stamp.timestamp())
        count = store.count(left, right)
        while segment_index < len(segments) and segments[segment_index][1] <= left:
            segment_index += 1
        index, statuses = segment_index, set()
        while index < len(segments) and segments[index][0] < right:
            statuses.add(segments[index][2])
            index += 1
        status = 'gap' if 'gap' in statuses else 'data' if 'data' in statuses else 'full'
        rows.append({'bucket_start': stamp, 'bucket_end': next_stamp,
                     'interval_start': datetime.fromtimestamp(left, timezone.utc),
                     'interval_end': datetime.fromtimestamp(right, timezone.utc),
                     'revision_count': None if status == 'gap' else count,
                     'observed_revision_count': count, 'coverage': status})
        if len(rows) > MAX_BUCKETS:
            raise error(503, 'CAPACITY_EXCEEDED', 'Too many continuity buckets')
        total += count
        stamp = next_stamp
    return RevisionsV2(wiki=wiki, scope_start=scope.scope_start, tx=scope.tx, as_of=scope.as_of,
                       lag_seconds=(scope.as_of - scope.tx).total_seconds(), generation=scope.generation,
                       revision_count=total, conflict_count=0, period=period, data=rows,
                       segments=[{'start': datetime.fromtimestamp(left, timezone.utc),
                                  'end': datetime.fromtimestamp(right, timezone.utc), 'status': status}
                                 for left, right, status in segments])


@router.get('/continuous-revisions', response_model=RevisionsV2)
def revisions(request: Request, response: Response, wiki: Wiki, start: datetime, end: datetime,
              period: LivePeriod = 'day'):
    """Return observed revision buckets, including an actively protected gap."""
    response.headers['Cache-Control'] = 'no-store'
    try:
        reader = request.app.state.continuity_reader
        start, end = reader.validate_query(request, wiki, start, end, period)
        with snapshot(request, wiki) as (store, scope):
            if not scope.scope_start <= start < end <= scope.as_of:
                raise error(422, 'INVALID_QUERY', 'Range must lie within the managed scope')
            return _series(store, scope, start, end, period)
    except HTTPException as exc:
        exc.headers = {**(exc.headers or {}), 'Cache-Control': 'no-store'}
        raise
