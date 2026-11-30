"""Opt-in dispatch reservation only; no real evidence adapter exists yet.

An adapter's output is trusted input, not independently verified by this module.
No HTTP, canonical T_x advance or runtime CLI is implemented here.
"""
import hashlib
import json
import re
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass

from ingestion.collector.app.history_continuity_v2_store import Conflict, Policy2Store, _number


class _AncestryConflict(ValueError):
    def __init__(self, revision_id, old_time, new_time):
        self.marker = (revision_id, old_time, new_time)
        super().__init__('replanned revision conflicts with ancestry')


@dataclass(frozen=True)
class Evidence:
    wiki: str
    source: str
    epoch: int
    gap_start: int
    gap_end: int
    proof: str
    cause: str
    kafka: str
    retention_start: int


@dataclass(frozen=True)
class PageEvidence:
    wiki: str
    token: str
    cursor: str
    next_cursor: str | None
    rows_sha256: str


@dataclass(frozen=True)
class CompletionEvidence:
    wiki: str
    attempt: str
    chain_sha256: str


@dataclass(frozen=True)
class StoppedEvidence:
    wiki: str
    token: str
    attempt: str
    epoch: int
    source: str
    flight_sha256: str
    stop_sha256: str


@dataclass(frozen=True)
class ReplanEvidence:
    wiki: str
    attempt: str
    token: str
    epoch: int
    source: str
    flight_sha256: str
    stop_sha256: str
    tx: int
    gap_end: int
    new_epoch: int


def page_digest(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def _validate_evidence(evidence, wiki, *, allow_wait=False):
    if type(evidence) is not Evidence:
        raise ValueError('source evidence unavailable')
    for value in (evidence.epoch, evidence.gap_start, evidence.gap_end, evidence.retention_start):
        _number(value)
    if (evidence.wiki != wiki or not isinstance(evidence.source, str)
            or not re.fullmatch(r'[0-9a-f]{64}', evidence.source)
            or evidence.cause not in {'sse_gap', 'app_stop'}
            or evidence.kafka not in ({'caught_up', 'backlog', 'unknown'} if allow_wait else {'caught_up'})
            or not isinstance(evidence.proof, str) or not re.fullmatch(r'[0-9a-f]{64}', evidence.proof)):
        raise ValueError('invalid source evidence')


class EvidenceAdapter(ABC):
    """Boundary for source-backed evidence; no implementation is provided."""

    @abstractmethod
    def snapshot(self, wiki):
        """Return authenticated evidence or raise when unavailable."""

    def verify_page(self, wiki, token, cursor, next_cursor, rows):
        """No real page verifier is implemented; absence fails closed."""
        return None

    def verify_completion(self, wiki, attempt, digest):
        """No real complete-source verifier is implemented."""
        return None

    def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
        """No real request-stopped verifier is implemented."""
        return None

    def verify_replan(self, wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch):
        """No real source replan verifier is implemented."""
        return None


class DispatchGate:
    """Reserve requests and persist verified pages without advancing T_x."""

    def __init__(self, store, adapter, clock):
        if adapter is not None and not isinstance(adapter, EvidenceAdapter):
            raise ValueError('evidence adapter required')
        if clock is not None and not callable(clock):
            raise ValueError('clock must be callable')
        self.store, self.db, self.adapter, self.clock = store, store.db, adapter, clock

    @classmethod
    def install(cls, store, *, adapter=None, clock=None, page_ids=False):
        if type(page_ids) is not bool:
            raise ValueError('invalid page ID mode')
        if type(store) is not Policy2Store:
            raise ValueError('policy-2 store required')
        if adapter is not None and not isinstance(adapter, EvidenceAdapter):
            raise ValueError('evidence adapter required')
        if clock is not None and not callable(clock):
            raise ValueError('clock must be callable')
        db = store.db
        db.execute('BEGIN IMMEDIATE')
        try:
            if (db.execute('PRAGMA user_version').fetchone() != (3,)
                    or db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone()
                    or db.execute('SELECT 1 FROM invalidations LIMIT 1').fetchone()):
                raise ValueError('store is not ready for dispatch schema')
            db.execute('CREATE TABLE dispatch_source (id INTEGER PRIMARY KEY CHECK(id=1), wiki TEXT NOT NULL, '
                       "source TEXT NOT NULL CHECK(length(source)=64 AND source NOT GLOB '*[^0-9a-f]*'), "
                       'epoch INTEGER NOT NULL, gap_start INTEGER NOT NULL, '
                       'gap_end INTEGER NOT NULL, proof TEXT NOT NULL,cause TEXT NOT NULL,kafka TEXT NOT NULL, '
                       'retention_start INTEGER NOT NULL)')
            db.execute('CREATE TABLE dispatch_job (id INTEGER PRIMARY KEY CHECK(id=1), attempt TEXT NOT NULL, '
                       'epoch INTEGER NOT NULL, frontier INTEGER NOT NULL, start INTEGER NOT NULL, '
                       'end INTEGER NOT NULL, cursor TEXT, lease_until INTEGER NOT NULL)')
            db.execute('CREATE TABLE dispatch_flight (id INTEGER PRIMARY KEY CHECK(id=1), token TEXT NOT NULL, '
                       'attempt TEXT NOT NULL, epoch INTEGER NOT NULL, frontier INTEGER NOT NULL, '
                       'start INTEGER NOT NULL, end INTEGER NOT NULL, proof TEXT NOT NULL, '
                       'cursor TEXT NOT NULL, lease_until INTEGER NOT NULL,reserved_at INTEGER NOT NULL, '
                       'source TEXT NOT NULL,gap_end INTEGER NOT NULL,cause TEXT NOT NULL,kafka TEXT NOT NULL, '
                       'retention_start INTEGER NOT NULL)')
            db.execute('CREATE TABLE dispatch_pages (attempt TEXT NOT NULL,input_cursor TEXT NOT NULL, '
                       'next_cursor TEXT,digest TEXT NOT NULL,PRIMARY KEY(attempt,input_cursor))')
            db.execute('CREATE TABLE dispatch_stage (attempt TEXT NOT NULL,revision_id INTEGER NOT NULL, '
                       'event_time INTEGER NOT NULL,event_type TEXT NOT NULL,PRIMARY KEY(attempt,revision_id))')
            db.execute('CREATE TABLE dispatch_page_rows (attempt TEXT NOT NULL,input_cursor TEXT NOT NULL, '
                       'ordinal INTEGER NOT NULL,revision_id INTEGER NOT NULL,event_time INTEGER NOT NULL, '
                       'event_type TEXT NOT NULL,PRIMARY KEY(attempt,input_cursor,ordinal))')
            if page_ids:
                db.execute('ALTER TABLE dispatch_stage ADD COLUMN page_id INTEGER')
                db.execute('ALTER TABLE dispatch_page_rows ADD COLUMN page_id INTEGER')
            db.execute('CREATE TABLE dispatch_commits (attempt TEXT PRIMARY KEY,epoch INTEGER NOT NULL, '
                       'start INTEGER NOT NULL,end INTEGER NOT NULL,chain_digest TEXT NOT NULL,row_count INTEGER NOT NULL)')
            db.execute('CREATE TABLE dispatch_abandoned (attempt TEXT PRIMARY KEY,epoch INTEGER NOT NULL, '
                       'token TEXT NOT NULL,flight_digest TEXT NOT NULL,stop_proof TEXT NOT NULL,replanned_to TEXT, '
                       'source TEXT NOT NULL,gap_start INTEGER NOT NULL,gap_end INTEGER NOT NULL)')
            db.execute('PRAGMA user_version=' + ('13' if page_ids else '11'))
            db.commit()
        except BaseException:
            db.rollback()
            raise
        return cls(store, adapter, clock)

    @classmethod
    def open(cls, store, *, adapter=None, clock=None):
        if type(store) is not Policy2Store or store.db.execute('PRAGMA user_version').fetchone()[0] not in (11, 12, 13, 14):
            raise ValueError('dispatch schema unavailable')
        return cls(store, adapter, clock)

    def accept_gap(self, wiki, *, now):
        """Persist one attested gap, or update only its Kafka readiness."""
        _number(now)
        if self.adapter is None:
            return None
        if self.clock is None:
            raise ValueError('trusted clock unavailable')
        baseline = self.db.execute('SELECT wiki,scope,tx,generation FROM state').fetchone()
        baseline_source = self.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                          'FROM dispatch_source WHERE id=1').fetchone()
        baseline_job = self.db.execute('SELECT attempt,epoch,frontier,start,end,cursor,lease_until '
                                       'FROM dispatch_job WHERE id=1').fetchone()
        evidence = self.adapter.snapshot(wiki)
        if evidence is None:
            return None
        _validate_evidence(evidence, wiki, allow_wait=True)
        self.db.execute('BEGIN IMMEDIATE')
        try:
            fresh_now = _number(self.clock())
            state = self.db.execute('SELECT wiki,scope,tx,generation FROM state').fetchone()
            source = self.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                     'FROM dispatch_source WHERE id=1').fetchone()
            job = self.db.execute('SELECT attempt,epoch,frontier,start,end,cursor,lease_until '
                                  'FROM dispatch_job WHERE id=1').fetchone()
            expected = (evidence.wiki, evidence.source, evidence.epoch, evidence.gap_start, evidence.gap_end,
                        evidence.proof, evidence.cause, evidence.kafka, evidence.retention_start)
            last_epoch = self.db.execute('SELECT MAX(epoch) FROM dispatch_commits').fetchone()[0]
            if (state != baseline or not state or state[0] != wiki or fresh_now < now
                    or source != baseline_source or job != baseline_job
                    or (last_epoch is not None and evidence.epoch < last_epoch)
                    or evidence.gap_start != state[2] or evidence.gap_start < state[1]
                    or evidence.gap_start < evidence.retention_start
                    or not evidence.gap_start < evidence.gap_end <= fresh_now
                    or (job is not None and (source is None or job[1] != evidence.epoch
                        or job[2] != evidence.gap_start or job[3] != evidence.gap_start
                        or not job[3] < job[4] <= evidence.gap_end or fresh_now >= job[6]))
                    or any(self.db.execute(f'SELECT 1 FROM {table} LIMIT 1').fetchone()
                           for table in ('dispatch_flight', 'conflicts', 'invalidations'))
                    or self.db.execute('SELECT 1 FROM dispatch_abandoned WHERE replanned_to IS NULL LIMIT 1').fetchone()):
                raise ValueError('stale or unavailable gap observation')
            if source is None:
                self.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)', expected)
                result = 'accepted'
            elif source[:7] == expected[:7] and source[8:] == expected[8:] and source[7] != expected[7]:
                self.db.execute('UPDATE dispatch_source SET kafka=? WHERE id=1', (evidence.kafka,))
                result = 'updated'
            else:
                raise ValueError('gap identity changed or observation already accepted')
            self.db.execute('UPDATE state SET generation=generation+1')
            self.db.commit()
            return result
        except BaseException:
            self.db.rollback()
            raise

    def job_wait_status(self, wiki):
        """Return wait/unknown only for a matching current job and observation."""
        if self.adapter is None:
            return 'unknown'
        evidence = self.adapter.snapshot(wiki)
        if evidence is None:
            return 'unknown'
        _validate_evidence(evidence, wiki, allow_wait=True)
        expected = (evidence.wiki, evidence.source, evidence.epoch, evidence.gap_start, evidence.gap_end,
                    evidence.proof, evidence.cause, evidence.kafka, evidence.retention_start)
        source = self.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                 'FROM dispatch_source WHERE id=1').fetchone()
        job = self.db.execute('SELECT epoch,frontier FROM dispatch_job WHERE id=1').fetchone()
        state = self.db.execute('SELECT wiki,tx FROM state').fetchone()
        if source != expected or job != (evidence.epoch, evidence.gap_start) or state != (wiki, evidence.gap_start):
            raise ValueError('stale source or job')
        if evidence.kafka == 'backlog':
            return 'wait'
        if evidence.kafka == 'unknown':
            return 'unknown'
        return None

    def begin_page(self, wiki, *, now):
        _number(now)
        if self.adapter is None:
            return None
        if self.clock is None:
            raise ValueError('trusted clock unavailable')
        evidence = self.adapter.snapshot(wiki)
        _validate_evidence(evidence, wiki)
        self.db.execute('BEGIN IMMEDIATE')
        try:
            fresh_now = _number(self.clock())
            if fresh_now < now:
                raise ValueError('stale dispatch clock')
            if self.db.execute('SELECT 1 FROM dispatch_flight LIMIT 1').fetchone():
                raise ValueError('flight already reserved')
            if self.db.execute('SELECT 1 FROM dispatch_abandoned WHERE replanned_to IS NULL LIMIT 1').fetchone():
                raise ValueError('abandoned attempt requires reconciliation')
            if (self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone()
                    or self.db.execute('SELECT 1 FROM invalidations LIMIT 1').fetchone()):
                raise ValueError('unresolved state')
            state = self.db.execute('SELECT wiki,tx FROM state').fetchone()
            source = self.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                     'FROM dispatch_source WHERE id=1').fetchone()
            job = self.db.execute('SELECT attempt,epoch,frontier,start,end,cursor,lease_until '
                                  'FROM dispatch_job WHERE id=1').fetchone()
            expected = (evidence.wiki, evidence.source, evidence.epoch,
                        evidence.gap_start, evidence.gap_end, evidence.proof, evidence.cause, evidence.kafka,
                        evidence.retention_start)
            if source != expected or not job or state != (wiki, job[2]):
                raise ValueError('stale source or frontier')
            attempt, epoch, tx, start, end, cursor, lease = job
            for value in (epoch, tx, start, end, lease):
                _number(value)
            if (not isinstance(attempt, str) or not re.fullmatch(r'[0-9a-f]{32}', attempt)
                    or epoch != evidence.epoch or start != tx or start != evidence.gap_start
                    or not start < end <= evidence.gap_end or end - start > 300_000_000
                    or start < evidence.retention_start or end > fresh_now
                    or not isinstance(cursor, str) or len(cursor) > 4096
                    or any(ord(char) < 32 or ord(char) == 127 for char in cursor) or fresh_now >= lease):
                raise ValueError('stale or invalid job')
            token = uuid.uuid4().hex
            self.db.execute('INSERT INTO dispatch_flight VALUES(1,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                            (token, attempt, epoch, tx, start, end, evidence.proof, cursor, lease, fresh_now,
                             evidence.source, evidence.gap_end, evidence.cause, evidence.kafka, evidence.retention_start))
            final_now = _number(self.clock())
            if final_now < fresh_now or final_now >= lease:
                raise ValueError('stale dispatch lease')
            self.db.commit()
            return token
        except BaseException:
            self.db.rollback()
            raise

    def plan_gap(self, wiki, *, now):
        """Reserve the next bounded job from independently supplied source evidence."""
        _number(now)
        if self.adapter is None:
            return None
        if self.clock is None:
            raise ValueError('trusted clock unavailable')
        evidence = self.adapter.snapshot(wiki)
        if evidence is None:
            return None
        _validate_evidence(evidence, wiki, allow_wait=True)
        if evidence.kafka != 'caught_up':
            return 'wait' if evidence.kafka == 'backlog' else 'unknown'
        expected = (evidence.wiki, evidence.source, evidence.epoch, evidence.gap_start, evidence.gap_end,
                    evidence.proof, evidence.cause, evidence.kafka, evidence.retention_start)
        self.db.execute('BEGIN IMMEDIATE')
        try:
            fresh_now = _number(self.clock())
            source = self.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                     'FROM dispatch_source WHERE id=1').fetchone()
            state = self.db.execute('SELECT wiki,tx FROM state').fetchone()
            if (fresh_now < now or source != expected or state != (wiki, evidence.gap_start)
                    or evidence.gap_start < evidence.retention_start or evidence.gap_start >= evidence.gap_end
                    or evidence.gap_end > fresh_now
                    or self.db.execute('SELECT 1 FROM dispatch_job LIMIT 1').fetchone()
                    or self.db.execute('SELECT 1 FROM dispatch_flight LIMIT 1').fetchone()
                    or self.db.execute('SELECT 1 FROM dispatch_abandoned WHERE replanned_to IS NULL LIMIT 1').fetchone()
                    or self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone()
                    or self.db.execute('SELECT 1 FROM invalidations LIMIT 1').fetchone()):
                raise ValueError('stale or unavailable gap')
            attempt = uuid.uuid4().hex
            if any(self.db.execute(f'SELECT 1 FROM {table} WHERE attempt=? LIMIT 1', (attempt,)).fetchone()
                   for table in ('dispatch_abandoned', 'dispatch_pages', 'dispatch_stage', 'dispatch_commits')):
                raise ValueError('job attempt identity collision')
            end = min(evidence.gap_end, evidence.gap_start + 300_000_000)
            lease = _number(fresh_now + 600_000_000)
            self.db.execute('INSERT INTO dispatch_job VALUES(1,?,?,?,?,?,?,?)',
                            (attempt, evidence.epoch, evidence.gap_start, evidence.gap_start, end, '', lease))
            final_now = _number(self.clock())
            if final_now < fresh_now or final_now >= lease:
                raise ValueError('job lease expired')
            self.db.commit()
            return attempt
        except BaseException:
            self.db.rollback()
            raise

    def finish_page(self, wiki, token, rows, *, next_cursor, now):
        """Save one attested page atomically; never advance the canonical frontier."""
        _number(now)
        if (self.adapter is None or self.clock is None or type(wiki) is not str
                or type(token) is not str or not re.fullmatch(r'[0-9a-f]{32}', token)
                or type(rows) is not list or len(rows) > 5000
                or (next_cursor is not None and (type(next_cursor) is not str or not next_cursor
                    or len(next_cursor) > 4096 or any(ord(c) < 32 or ord(c) == 127 for c in next_cursor)))):
            raise ValueError('page evidence unavailable or invalid')
        rows = rows.copy()
        if any(type(row) is not dict for row in rows):
            raise ValueError('invalid page row')
        rows = [row.copy() for row in rows]
        page_ids = self.db.execute('PRAGMA user_version').fetchone()[0] in (13, 14)
        if page_ids:
            for row in rows:
                row.setdefault('page_id', None)
        flight = self.db.execute('SELECT token,attempt,epoch,frontier,start,end,proof,cursor,lease_until,reserved_at, '
                                 'source,gap_end,cause,kafka,retention_start '
                                 'FROM dispatch_flight WHERE id=1').fetchone()
        if not flight or flight[0] != token:
            raise ValueError('stale page token')
        cursor = flight[7]
        if next_cursor == cursor:
            raise ValueError('page cursor did not advance')
        for row in rows:
            if (any(type(key) is not str for key in row)
                    or set(row) != ({'wiki', 'revision_id', 'event_time', 'event_type', 'page_id'}
                                    if page_ids else {'wiki', 'revision_id', 'event_time', 'event_type'})
                    or type(row['wiki']) is not str or row['wiki'] != wiki
                    or type(row['event_type']) is not str or row['event_type'] not in {'edit', 'new'}):
                raise ValueError('invalid page row')
            _number(row['revision_id'], positive=True)
            if page_ids and row['page_id'] is not None:
                _number(row['page_id'], positive=True)
            stamp = _number(row['event_time'])
            if not flight[4] <= stamp < flight[5]:
                raise ValueError('page row outside interval')
        evidence = self.adapter.snapshot(wiki)
        _validate_evidence(evidence, wiki)
        page = self.adapter.verify_page(wiki, token, cursor, next_cursor, [dict(row) for row in rows])
        if (type(page) is not PageEvidence
                or page != PageEvidence(wiki, token, cursor, next_cursor, page_digest(rows))):
            raise ValueError('page evidence unavailable or invalid')
        self.db.execute('BEGIN IMMEDIATE')
        try:
            fresh_now = _number(self.clock())
            current = self.db.execute('SELECT token,attempt,epoch,frontier,start,end,proof,cursor,lease_until,reserved_at, '
                                      'source,gap_end,cause,kafka,retention_start '
                                      'FROM dispatch_flight WHERE id=1').fetchone()
            source = self.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                     'FROM dispatch_source WHERE id=1').fetchone()
            job = self.db.execute('SELECT attempt,epoch,frontier,start,end,cursor,lease_until '
                                  'FROM dispatch_job WHERE id=1').fetchone()
            state = self.db.execute('SELECT wiki,tx FROM state').fetchone()
            expected_source = (evidence.wiki, evidence.source, evidence.epoch, evidence.gap_start,
                               evidence.gap_end, evidence.proof, evidence.cause, evidence.kafka,
                               evidence.retention_start)
            if (current != flight or state != (wiki, flight[3]) or source != expected_source
                    or evidence.wiki != wiki or evidence.epoch != flight[2] or evidence.proof != flight[6]
                    or (evidence.source, evidence.gap_end, evidence.cause, evidence.kafka, evidence.retention_start)
                    != flight[10:]
                    or evidence.cause not in {'sse_gap', 'app_stop'} or evidence.kafka != 'caught_up'
                    or evidence.gap_start != flight[4] or evidence.gap_end < flight[5]
                    or evidence.retention_start > flight[4] or not flight[9] <= now <= fresh_now < flight[8]
                    or job != (flight[1], flight[2], flight[3], flight[4], flight[5], flight[7], flight[8])
                    or self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone()
                    or self.db.execute('SELECT 1 FROM invalidations LIMIT 1').fetchone()):
                raise ValueError('stale page state')
            if next_cursor is not None and self.db.execute(
                    'SELECT 1 FROM dispatch_pages WHERE attempt=? AND input_cursor=?',
                    (flight[1], next_cursor)).fetchone():
                raise ValueError('page cursor cycle')
            if page_ids:
                seen = {}
                for row in rows:
                    rid = row['revision_id']
                    old = seen.get(rid)
                    if old is None:
                        old = self.db.execute('SELECT event_time,event_type,page_id FROM dispatch_stage '
                                              'WHERE attempt=? AND revision_id=?', (flight[1], rid)).fetchone()
                    if old and (old[:2] != (row['event_time'], row['event_type']) or
                                (old[2] is not None and row['page_id'] is not None and old[2] != row['page_id'])):
                        self.db.execute('INSERT INTO conflicts VALUES(?,?,?)', (rid, old[0], row['event_time']))
                        self.db.execute('UPDATE state SET generation=generation+1')
                        self.db.commit()
                        raise Conflict('conflicting page revision')
                    seen[rid] = (row['event_time'], row['event_type'],
                                 row['page_id'] if row['page_id'] is not None else old[2] if old else None)
            for ordinal, row in enumerate(rows):
                if page_ids:
                    old = self.db.execute('SELECT event_time,event_type,page_id FROM dispatch_stage '
                                          'WHERE attempt=? AND revision_id=?', (flight[1], row['revision_id'])).fetchone()
                    if old and (old[:2] != (row['event_time'], row['event_type']) or
                                (old[2] is not None and row['page_id'] is not None and old[2] != row['page_id'])):
                        raise ValueError('conflicting page revision')
                    self.db.execute('INSERT INTO dispatch_stage VALUES(?,?,?,?,?) ON CONFLICT(attempt,revision_id) '
                                    'DO UPDATE SET page_id=coalesce(dispatch_stage.page_id,excluded.page_id)',
                                    (flight[1], row['revision_id'], row['event_time'], row['event_type'], row['page_id']))
                    self.db.execute('INSERT INTO dispatch_page_rows VALUES(?,?,?,?,?,?,?)',
                                    (flight[1], cursor, ordinal, row['revision_id'], row['event_time'],
                                     row['event_type'], row['page_id']))
                    continue
                old = self.db.execute('SELECT event_time,event_type FROM dispatch_stage '
                                      'WHERE attempt=? AND revision_id=?', (flight[1], row['revision_id'])).fetchone()
                if old is not None and old != (row['event_time'], row['event_type']):
                    raise ValueError('conflicting page revision')
                self.db.execute('INSERT OR IGNORE INTO dispatch_stage VALUES(?,?,?,?)',
                                (flight[1], row['revision_id'], row['event_time'], row['event_type']))
                self.db.execute('INSERT INTO dispatch_page_rows VALUES(?,?,?,?,?,?)',
                                (flight[1], cursor, ordinal, row['revision_id'], row['event_time'], row['event_type']))
            self.db.execute('INSERT INTO dispatch_pages VALUES(?,?,?,?)',
                            (flight[1], cursor, next_cursor, page.rows_sha256))
            self.db.execute('UPDATE dispatch_job SET cursor=? WHERE id=1', (next_cursor,))
            self.db.execute('DELETE FROM dispatch_flight WHERE id=1 AND token=?', (token,))
            final_now = _number(self.clock())
            if final_now < fresh_now or final_now >= flight[8]:
                raise ValueError('stale page lease')
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def validate_flight(self, wiki, token):
        """Recheck a reservation immediately before source I/O, without holding a lock during it."""
        if self.adapter is None or self.clock is None or type(token) is not str:
            raise ValueError('dispatch evidence unavailable')
        evidence = self.adapter.snapshot(wiki)
        _validate_evidence(evidence, wiki)
        self.db.execute('BEGIN')
        try:
            now = _number(self.clock())
            flight = self.db.execute('SELECT token,attempt,epoch,frontier,start,end,proof,cursor,lease_until,reserved_at, '
                                     'source,gap_end,cause,kafka,retention_start FROM dispatch_flight WHERE id=1').fetchone()
            source = self.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                     'FROM dispatch_source WHERE id=1').fetchone()
            job = self.db.execute('SELECT attempt,epoch,frontier,start,end,cursor,lease_until '
                                  'FROM dispatch_job WHERE id=1').fetchone()
            state = self.db.execute('SELECT wiki,tx FROM state').fetchone()
            expected = (evidence.wiki, evidence.source, evidence.epoch, evidence.gap_start, evidence.gap_end,
                        evidence.proof, evidence.cause, evidence.kafka, evidence.retention_start)
            if (not flight or flight[0] != token or source != expected or state != (wiki, flight[3])
                    or (evidence.source, evidence.gap_end, evidence.cause, evidence.kafka, evidence.retention_start)
                    != flight[10:] or evidence.epoch != flight[2] or evidence.proof != flight[6]
                    or evidence.gap_start != flight[4] or evidence.retention_start > flight[4]
                    or not flight[9] <= now < flight[8]
                    or job != (flight[1], flight[2], flight[3], flight[4], flight[5], flight[7], flight[8])
                    or self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone()
                    or self.db.execute('SELECT 1 FROM invalidations LIMIT 1').fetchone()):
                raise ValueError('stale dispatch flight')
            final_now = _number(self.clock())
            if final_now < now or final_now >= flight[8]:
                raise ValueError('stale dispatch flight')
            self.db.commit()
            return flight[1], flight[4], flight[5], flight[7]
        except BaseException:
            self.db.rollback()
            raise

    def recover_flight(self, wiki, token):
        """Retire an externally proven stopped request; never retry automatically."""
        if (self.adapter is None or type(wiki) is not str or type(token) is not str
                or not re.fullmatch(r'[0-9a-f]{32}', token)):
            raise ValueError('stopped request evidence unavailable')
        flight = self.db.execute('SELECT token,attempt,epoch,frontier,start,end,proof,cursor,lease_until,reserved_at, '
                                 'source,gap_end,cause,kafka,retention_start FROM dispatch_flight WHERE id=1').fetchone()
        if not flight or flight[0] != token:
            raise ValueError('stale page token')
        digest = hashlib.sha256(json.dumps(flight, separators=(',', ':'), ensure_ascii=True).encode()).hexdigest()
        evidence = self.adapter.snapshot(wiki)
        _validate_evidence(evidence, wiki)
        stopped = self.adapter.verify_stopped(wiki, token, flight[1], flight[2], flight[10], digest)
        if (type(stopped) is not StoppedEvidence or type(stopped.epoch) is not int
                or any(type(value) is not str for value in (stopped.wiki, stopped.token, stopped.attempt,
                                                            stopped.source, stopped.flight_sha256))
                or stopped.wiki != wiki or stopped.token != token
                or stopped.attempt != flight[1] or stopped.epoch != flight[2] or stopped.source != flight[10]
                or stopped.flight_sha256 != digest or type(stopped.stop_sha256) is not str
                or not re.fullmatch(r'[0-9a-f]{64}', stopped.stop_sha256)):
            raise ValueError('stopped request evidence unavailable')
        self.db.execute('BEGIN IMMEDIATE')
        try:
            current = self.db.execute('SELECT token,attempt,epoch,frontier,start,end,proof,cursor,lease_until,reserved_at, '
                                      'source,gap_end,cause,kafka,retention_start FROM dispatch_flight WHERE id=1').fetchone()
            source = self.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                     'FROM dispatch_source WHERE id=1').fetchone()
            state = self.db.execute('SELECT wiki,tx FROM state').fetchone()
            job = self.db.execute('SELECT attempt,epoch,frontier,start,end,cursor,lease_until '
                                  'FROM dispatch_job WHERE id=1').fetchone()
            expected = (evidence.wiki, evidence.source, evidence.epoch, evidence.gap_start, evidence.gap_end,
                        evidence.proof, evidence.cause, evidence.kafka, evidence.retention_start)
            if (current != flight or source != expected or state != (wiki, flight[3])
                    or evidence.source != flight[10] or evidence.epoch < flight[2]
                    or (evidence.epoch == flight[2] and evidence.proof != flight[6])
                    or evidence.gap_end < flight[11] or evidence.cause != flight[12]
                    or evidence.gap_start != flight[4] or evidence.retention_start > flight[4]
                    or job != (flight[1], flight[2], flight[3], flight[4], flight[5], flight[7], flight[8])):
                raise ValueError('stale stopped request evidence')
            self.db.execute('INSERT INTO dispatch_abandoned VALUES(?,?,?,?,?,NULL,?,?,?)',
                            (flight[1], flight[2], token, digest, stopped.stop_sha256,
                             flight[10], flight[4], flight[11]))
            self.db.execute('DELETE FROM dispatch_flight WHERE id=1 AND token=?', (token,))
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def replan_abandoned(self, wiki, attempt, *, now):
        """Retire one abandoned attempt and allocate a distinct fresh attempt."""
        _number(now)
        if (self.adapter is None or self.clock is None or type(wiki) is not str or type(attempt) is not str
                or not re.fullmatch(r'[0-9a-f]{32}', attempt)):
            raise ValueError('replan evidence unavailable')
        evidence = self.adapter.snapshot(wiki)
        _validate_evidence(evidence, wiki)
        self.db.execute('BEGIN')
        try:
            state = self.db.execute('SELECT wiki,tx FROM state').fetchone()
            source = self.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                     'FROM dispatch_source WHERE id=1').fetchone()
            job = self.db.execute('SELECT attempt,epoch,frontier,start,end,cursor,lease_until '
                                  'FROM dispatch_job WHERE id=1').fetchone()
            old = self.db.execute('SELECT attempt,epoch,token,flight_digest,stop_proof,replanned_to,source,gap_start,gap_end '
                                  'FROM dispatch_abandoned WHERE attempt=?', (attempt,)).fetchone()
            flight = self.db.execute('SELECT 1 FROM dispatch_flight LIMIT 1').fetchone()
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        expected_source = (evidence.wiki, evidence.source, evidence.epoch, evidence.gap_start,
                           evidence.gap_end, evidence.proof, evidence.cause, evidence.kafka, evidence.retention_start)
        if (not old or old[5] is not None or flight or not job or job[0] != attempt
                or evidence.epoch < old[1] or old[6] != evidence.source or old[7] != evidence.gap_start
                or evidence.gap_end < old[8] or source != expected_source or state != (wiki, job[2])
                or job[1] != old[1] or job[3] != job[2] or job[3] != evidence.gap_start
                or not job[3] < job[4] <= evidence.gap_end or job[4] - job[3] > 300_000_000
                or job[3] < evidence.retention_start or job[4] > now):
            raise ValueError('stale abandoned attempt')
        proof = self.adapter.verify_replan(wiki, attempt, old[2], old[1], evidence.source,
                                           old[3], old[4], job[2], evidence.gap_end, evidence.epoch)
        expected_proof = ReplanEvidence(wiki, attempt, old[2], old[1], evidence.source,
                                        old[3], old[4], job[2], evidence.gap_end, evidence.epoch)
        if (type(proof) is not ReplanEvidence or type(proof.epoch) is not int
                or type(proof.tx) is not int or type(proof.gap_end) is not int or type(proof.new_epoch) is not int
                or any(type(value) is not str for value in
                       (proof.wiki, proof.attempt, proof.token, proof.source, proof.flight_sha256, proof.stop_sha256))
                or proof != expected_proof):
            raise ValueError('replan evidence unavailable')
        self.db.execute('BEGIN IMMEDIATE')
        try:
            fresh_now = _number(self.clock())
            if fresh_now < now:
                raise ValueError('clock moved backwards')
            if (self.db.execute('SELECT wiki,tx FROM state').fetchone() != state
                    or self.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                       'FROM dispatch_source WHERE id=1').fetchone() != source
                    or self.db.execute('SELECT attempt,epoch,frontier,start,end,cursor,lease_until '
                                       'FROM dispatch_job WHERE id=1').fetchone() != job
                    or self.db.execute('SELECT attempt,epoch,token,flight_digest,stop_proof,replanned_to,source,gap_start,gap_end '
                                       'FROM dispatch_abandoned WHERE attempt=?', (attempt,)).fetchone() != old
                    or self.db.execute('SELECT 1 FROM dispatch_flight LIMIT 1').fetchone()
                    or self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone()
                    or self.db.execute('SELECT 1 FROM invalidations LIMIT 1').fetchone()):
                raise ValueError('stale replan state')
            next_attempt = uuid.uuid4().hex
            if (next_attempt == attempt or any(self.db.execute(f'SELECT 1 FROM {table} WHERE attempt=? LIMIT 1',
                                                               (next_attempt,)).fetchone()
                                               for table in ('dispatch_abandoned', 'dispatch_pages',
                                                             'dispatch_stage', 'dispatch_commits'))):
                raise ValueError('replan attempt identity collision')
            lease = _number(fresh_now + 600_000_000)
            self.db.execute('UPDATE dispatch_job SET attempt=?,epoch=?,cursor=?,lease_until=? WHERE id=1',
                            (next_attempt, evidence.epoch, '', lease))
            self.db.execute('UPDATE dispatch_abandoned SET replanned_to=? WHERE attempt=?', (next_attempt, attempt))
            final_now = _number(self.clock())
            if final_now < fresh_now or final_now >= lease:
                raise ValueError('replan lease expired')
            self.db.commit()
            return next_attempt
        except BaseException:
            self.db.rollback()
            raise

    def _collect_commit(self, wiki, attempt, now, evidence):
        page_ids = self.db.execute('PRAGMA user_version').fetchone()[0] in (13, 14)
        if self.db.execute('SELECT 1 FROM dispatch_flight LIMIT 1').fetchone():
            raise ValueError('page request still in flight')
        if self.db.execute('SELECT 1 FROM dispatch_abandoned WHERE replanned_to IS NULL LIMIT 1').fetchone():
            raise ValueError('abandoned attempt requires reconciliation')
        if (self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone()
                or self.db.execute('SELECT 1 FROM invalidations LIMIT 1').fetchone()):
            raise ValueError('unresolved state')
        state = self.db.execute('SELECT wiki,tx,generation FROM state').fetchone()
        source = self.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                 'FROM dispatch_source WHERE id=1').fetchone()
        job = self.db.execute('SELECT attempt,epoch,frontier,start,end,cursor,lease_until '
                              'FROM dispatch_job WHERE id=1').fetchone()
        expected = (evidence.wiki, evidence.source, evidence.epoch, evidence.gap_start, evidence.gap_end,
                    evidence.proof, evidence.cause, evidence.kafka, evidence.retention_start)
        if not job or source != expected or state[:2] != (wiki, job[2]):
            raise ValueError('stale completion state')
        job_attempt, epoch, tx, start, end, cursor, lease = job
        if (job_attempt != attempt or epoch != evidence.epoch or start != tx or start != evidence.gap_start
                or not start < end <= evidence.gap_end or end - start > 300_000_000
                or cursor is not None or start < evidence.retention_start or end > now or now >= lease):
            raise ValueError('incomplete or stale completion')
        pages = self.db.execute('SELECT input_cursor,next_cursor,digest FROM dispatch_pages '
                                'WHERE attempt=? ORDER BY input_cursor', (attempt,)).fetchall()
        if not pages or len(pages) > 10000:
            raise ValueError('missing or excessive page chain')
        chain, cursor, seen_cursors, combined, total_rows = [], '', set(), {}, 0
        page_by_cursor = {row[0]: row for row in pages}
        while cursor is not None:
            if cursor in seen_cursors or cursor not in page_by_cursor:
                raise ValueError('incomplete or cyclic page chain')
            seen_cursors.add(cursor)
            _, next_cursor, digest = page_by_cursor[cursor]
            page_rows = self.db.execute('SELECT ordinal,revision_id,event_time,event_type'
                                        + (',page_id' if page_ids else '') + ' FROM dispatch_page_rows '
                                        'WHERE attempt=? AND input_cursor=? ORDER BY ordinal', (attempt, cursor)).fetchall()
            total_rows += len(page_rows)
            if (len(page_rows) > 5000 or total_rows > 100000
                    or [row[0] for row in page_rows] != list(range(len(page_rows)))):
                raise ValueError('invalid page rows')
            records = [{'wiki': wiki, 'revision_id': row[1], 'event_time': row[2], 'event_type': row[3],
                        **({'page_id': row[4]} if page_ids else {})} for row in page_rows]
            if page_digest(records) != digest:
                raise ValueError('page digest mismatch')
            for row in records:
                rid, stamp, typ = row['revision_id'], row['event_time'], row['event_type']
                _number(rid, positive=True)
                _number(stamp)
                if not start <= stamp < end or typ not in {'edit', 'new'}:
                    raise ValueError('invalid staged revision')
                page = row.get('page_id') if page_ids else None
                if page is not None:
                    _number(page, positive=True)
                old = combined.get(rid)
                if old and (old[:2] != (stamp, typ) or
                            (page_ids and old[2] is not None and page is not None and old[2] != page)):
                    raise ValueError('conflicting staged revision')
                combined[rid] = (stamp, typ, page if page is not None else old[2] if old else None) if page_ids else (stamp, typ)
            chain.append([cursor, next_cursor, digest])
            cursor = next_cursor
        if len(seen_cursors) != len(pages):
            raise ValueError('unreachable page receipt')
        staged = self.db.execute('SELECT revision_id,event_time,event_type' + (',page_id' if page_ids else '') + ' FROM dispatch_stage '
                                 'WHERE attempt=? ORDER BY revision_id', (attempt,)).fetchall()
        if staged != [(rid, *combined[rid]) for rid in sorted(combined)]:
            raise ValueError('staged revisions differ from receipts')
        ancestry, child = set(), attempt
        while True:
            parent = self.db.execute('SELECT attempt FROM dispatch_abandoned WHERE replanned_to=?', (child,)).fetchall()
            if not parent:
                break
            if len(parent) != 1 or parent[0][0] in ancestry or len(ancestry) >= 1000:
                raise ValueError('invalid replan ancestry')
            child = parent[0][0]
            ancestry.add(child)
            for row in self.db.execute(
                    'SELECT revision_id,event_time,event_type' + (',page_id' if page_ids else '')
                    + ' FROM dispatch_stage WHERE attempt=?', (child,)):
                rid, stamp, typ = row[:3]
                present = combined.get(rid)
                if (present is not None and (present[:2] != (stamp, typ)
                        or (page_ids and row[3] is not None and present[2] is not None
                            and row[3] != present[2]))):
                    raise _AncestryConflict(rid, stamp, present[0])
                if (present is None or present[:2] != (stamp, typ)
                        or (page_ids and row[3] is not None and present[2] != row[3])):
                    raise ValueError('replanned source differs from prior observed page')
        digest = hashlib.sha256(json.dumps(chain, separators=(',', ':'), ensure_ascii=True).encode()).hexdigest()
        return state, source, job, tuple(tuple(row) for row in staged), digest

    def commit_job(self, wiki, attempt, *, now):
        """Commit a verified complete page chain; unavailable without source proof."""
        _number(now)
        if (self.adapter is None or self.clock is None or type(wiki) is not str or type(attempt) is not str
                or not re.fullmatch(r'[0-9a-f]{32}', attempt)):
            raise ValueError('completion evidence unavailable')
        evidence = self.adapter.snapshot(wiki)
        _validate_evidence(evidence, wiki)
        self.db.execute('BEGIN')
        try:
            candidate = self._collect_commit(wiki, attempt, now, evidence)
            self.db.commit()
        except _AncestryConflict as observed:
            self.db.rollback()
            self.db.execute('BEGIN IMMEDIATE')
            try:
                try:
                    self._collect_commit(wiki, attempt, _number(self.clock()), evidence)
                except _AncestryConflict as confirmed:
                    if confirmed.marker != observed.marker:
                        raise ValueError('ancestry conflict changed') from None
                    self.db.execute('INSERT INTO conflicts VALUES(?,?,?)', confirmed.marker)
                    self.db.execute('UPDATE state SET generation=generation+1')
                    self.db.commit()
                    raise Conflict('replanned revision conflicts with ancestry') from None
                raise ValueError('ancestry conflict changed')
            except BaseException:
                self.db.rollback()
                raise
        except BaseException:
            self.db.rollback()
            raise
        proof = self.adapter.verify_completion(wiki, attempt, candidate[4])
        if proof != CompletionEvidence(wiki, attempt, candidate[4]) or type(proof) is not CompletionEvidence:
            raise ValueError('completion evidence unavailable')
        self.db.execute('BEGIN IMMEDIATE')
        conflict = None
        try:
            fresh_now = _number(self.clock())
            if fresh_now < now:
                raise ValueError('clock moved backwards')
            current = self._collect_commit(wiki, attempt, fresh_now, evidence)
            if current != candidate:
                raise ValueError('completion snapshot changed')
            _, source, job, staged, digest = current
            page_ids = self.db.execute('PRAGMA user_version').fetchone()[0] in (13, 14)
            for item in staged:
                rid, stamp, typ = item[:3]
                page = item[3] if page_ids else None
                old = self.db.execute('SELECT event_time,event_type,page_id FROM revisions WHERE revision_id=?', (rid,)).fetchone()
                if old is not None and (old[:2] != (stamp, typ) or
                                        (page_ids and old[2] is not None and page is not None and old[2] != page)):
                    conflict = (rid, old[0], stamp)
                    break
            if conflict:
                self.db.execute('INSERT INTO conflicts VALUES(?,?,?)', conflict)
                self.db.execute('UPDATE state SET generation=generation+1')
            else:
                for item in staged:
                    rid, stamp, typ = item[:3]
                    page = item[3] if page_ids else None
                    inserted = self.db.execute('INSERT OR IGNORE INTO revisions VALUES(?,?,?,?)',
                                               (rid, stamp, page, typ)).rowcount
                    if inserted:
                        self.db.execute('INSERT INTO minutes VALUES(?,1) ON CONFLICT(minute) '
                                        'DO UPDATE SET count=count+1', (stamp // 60_000_000 * 60_000_000,))
                    elif page is not None:
                        enriched = self.db.execute('UPDATE revisions SET page_id=? WHERE revision_id=? AND page_id IS NULL',
                                                   (page, rid)).rowcount
                        if enriched:
                            self.db.execute('INSERT OR IGNORE INTO invalidations VALUES(?,?)', (rid, stamp))
                self.db.execute('INSERT INTO dispatch_commits VALUES(?,?,?,?,?,?)',
                                (attempt, job[1], job[3], job[4], digest, len(staged)))
                self.db.execute('UPDATE state SET tx=?,generation=generation+1', (job[4],))
                if job[4] == source[4]:
                    self.db.execute('DELETE FROM dispatch_source WHERE id=1')
                else:
                    self.db.execute('UPDATE dispatch_source SET gap_start=? WHERE id=1', (job[4],))
                self.db.execute('DELETE FROM dispatch_job WHERE id=1')
            final_now = _number(self.clock())
            if final_now < fresh_now or final_now >= job[6]:
                raise ValueError('completion lease expired')
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        if conflict:
            raise Conflict('revision identity mismatch')
