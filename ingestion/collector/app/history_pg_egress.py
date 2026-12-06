"""Experimental single-process egress guard; not a network client or LIVE service.

Only the registered process holds its random secret. A process loss or an
uncertain request intentionally has no automatic takeover or recovery path.
This prototype does not permit a batch committer to advance T_x.
"""

import hashlib
import secrets
from datetime import datetime, timezone
from uuid import uuid4

from ingestion.collector.app.history_pg_jobs import (
    Coordinator,
    SourceConflict,
    SourceIncomplete,
    StaleLease,
)
from ingestion.collector.app.history_pg_source import RecentChangesPageClient, SourcePageError


class EgressBlocked(ValueError):
    """The source request or protected batch is not safe to proceed."""


class Dispatcher:
    """Guard synthetic fetch callbacks with a durable in-flight marker.

    This is an isolated prototype, not an HTTP dispatcher. Network isolation,
    database role separation, physical process fencing and takeover do not exist.
    """

    def __init__(self, db, *, cooldown_seconds=12):
        if not db.autocommit or type(cooldown_seconds) is not int or cooldown_seconds < 1:
            raise ValueError("invalid dispatcher configuration")
        self.db = db
        self.cooldown_seconds = cooldown_seconds
        self._secret = None

    def initialize(self):
        with self.db.transaction():
            self._validate_schema()
            self.db.execute("""CREATE TABLE IF NOT EXISTS egress_dispatcher (
                singleton BOOLEAN PRIMARY KEY CHECK(singleton), secret_hash TEXT NOT NULL,
                status TEXT NOT NULL, request_id TEXT, wiki TEXT, job_id BIGINT,
                token BIGINT, owner TEXT, coverage_epoch BIGINT, cursor TEXT,
                next_allowed TIMESTAMPTZ NOT NULL DEFAULT '-infinity', batch_id TEXT)""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS egress_batches (
                wiki TEXT NOT NULL, coverage_epoch BIGINT NOT NULL, batch_id TEXT NOT NULL, status TEXT NOT NULL,
                PRIMARY KEY(wiki,coverage_epoch,batch_id))""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS egress_page_receipts (
                sequence BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                request_id TEXT NOT NULL UNIQUE, wiki TEXT NOT NULL, coverage_epoch BIGINT NOT NULL, batch_id TEXT NOT NULL,
                job_id BIGINT NOT NULL REFERENCES backfill_jobs(id), cursor_in TEXT, cursor_out TEXT,
                complete BOOLEAN NOT NULL, source_kind TEXT NOT NULL)""")
            # An older prototype without provenance cannot be silently upgraded.
            self.db.execute("SELECT source_kind FROM egress_page_receipts LIMIT 0")

    def _validate_schema(self):
        identity = self.db.execute("SELECT application,schema_version FROM continuity_schema_meta "
                                   "WHERE singleton=true").fetchone()
        if identity != ("wikipulse-continuity", 2):
            raise ValueError("unsupported continuity schema")

    def _fetch_source(self, client, wiki, start, end, cursor):
        return client.fetch(wiki, start, end, cursor)

    def _save_source_page(self, job, token, owner, request_id, page):
        Coordinator(self.db).save_page(job, token, owner, _request_id=request_id,
                                       _dispatcher_secret=self._secret, **page)

    def _batch_start(self, wiki, state, fence):
        return state[0]

    def register(self, *, secret=None):
        if self._secret is not None:
            raise EgressBlocked("dispatcher already registered")
        if secret is None:
            secret = secrets.token_bytes(32)
        if type(secret) is not bytes or len(secret) != 32:
            raise ValueError('dispatcher requires a 32-byte key')
        with self.db.transaction():
            row = self.db.execute("""INSERT INTO egress_dispatcher(singleton,secret_hash,status)
                VALUES(true,%s,'idle') ON CONFLICT(singleton) DO UPDATE
                SET secret_hash=excluded.secret_hash,status='idle'
                WHERE egress_dispatcher.status='released'
                  AND NOT EXISTS(SELECT 1 FROM egress_batches WHERE status='open')
                RETURNING singleton""",
                                  (hashlib.sha256(secret).hexdigest(),)).fetchone()
            if not row:
                raise EgressBlocked("dispatcher already exists; manual physical fencing required")
        self._secret = secret

    def reattach_idle(self, secret):
        """Resume only a settled dispatcher with the same key."""
        if self._secret is not None or type(secret) is not bytes or len(secret) != 32:
            raise ValueError('invalid dispatcher recovery key')
        gate = self.db.execute('SELECT secret_hash,status FROM egress_dispatcher WHERE singleton').fetchone()
        if (not gate or gate[1] != 'idle'
                or not secrets.compare_digest(gate[0], hashlib.sha256(secret).hexdigest())):
            return False
        self._secret = secret
        return True

    def release(self):
        """Release an idle dispatcher only after every batch is closed."""
        with self.db.transaction():
            gate = self._dispatcher()
            if gate[1] != 'idle' or self.db.execute(
                    "SELECT 1 FROM egress_batches WHERE status='open' LIMIT 1").fetchone():
                raise EgressBlocked('dispatcher has an open batch or request')
            self.db.execute("UPDATE egress_dispatcher SET status='released' WHERE singleton=true")
        self._secret = None

    def _dispatcher(self):
        if self._secret is None:
            raise EgressBlocked("dispatcher is not registered")
        row = self.db.execute("""SELECT secret_hash,status,request_id,wiki,job_id,token,owner,
            coverage_epoch,cursor,next_allowed<=clock_timestamp(),batch_id FROM egress_dispatcher
            WHERE singleton=true FOR UPDATE""").fetchone()
        if not row or row[0] != hashlib.sha256(self._secret).hexdigest():
            raise EgressBlocked("dispatcher identity mismatch")
        return row

    def open_batch(self, wiki):
        with self.db.transaction():
            state = self.db.execute("SELECT coverage_epoch FROM state WHERE wiki=%s FOR UPDATE", (wiki,)).fetchone()
            fence = self.db.execute("SELECT batch_id FROM reconciliation_fences WHERE wiki=%s", (wiki,)).fetchone()
            if not state or not fence or fence[0] is None:
                raise EgressBlocked("missing protected batch")
            jobs = self.db.execute("SELECT id,status,cursor FROM backfill_jobs WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s "
                                   "FOR UPDATE", (wiki, state[0], fence[0])).fetchall()
            if (not jobs or any(status not in {'queued', 'leased'} or cursor is not None
                                for _, status, cursor in jobs)
                    or self.db.execute("SELECT 1 FROM backfill_observations WHERE job_id=ANY(%s) LIMIT 1",
                                       ([job[0] for job in jobs],)).fetchone()):
                raise EgressBlocked("batch has untracked source results")
            self._dispatcher()
            created = self.db.execute("INSERT INTO egress_batches VALUES(%s,%s,%s,'open') "
                                      "ON CONFLICT DO NOTHING RETURNING wiki", (wiki, state[0], fence[0])).fetchone()
            if not created:
                raise EgressBlocked("batch already opened or closed")

    def _begin(self, job, token, owner, *, include_bounds=False):
        request_id = uuid4().hex
        with self.db.transaction():
            row = self.db.execute("SELECT wiki FROM backfill_jobs WHERE id=%s", (job,)).fetchone()
            if not row:
                raise EgressBlocked("unknown job")
            wiki = row[0]
            state = self.db.execute("SELECT coverage_epoch FROM state WHERE wiki=%s FOR UPDATE", (wiki,)).fetchone()
            item = self.db.execute("""SELECT coverage_epoch,status,token,lease_owner,cursor,query_start,end_time,batch_id
                FROM backfill_jobs WHERE id=%s FOR UPDATE""", (job,)).fetchone()
            gate = self._dispatcher()
            batch = self.db.execute("SELECT status FROM egress_batches WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s FOR UPDATE",
                                    (wiki, state[0], item[7])).fetchone() if state and item else None
            fence = (self.db.execute("SELECT 1 FROM reconciliation_fences WHERE wiki=%s AND batch_id=%s",
                                     (wiki, item[7])).fetchone() if item else None)
            valid = self.db.execute("SELECT lease_until>clock_timestamp() FROM backfill_jobs WHERE id=%s",
                                    (job,)).fetchone()
            if (not state or not item or item[:4] != (state[0], "leased", token, owner)
                    or not valid or not valid[0] or not batch or batch[0] != "open" or not fence
                    or gate[1] != "idle" or not gate[9]):
                raise EgressBlocked("request is not safe to start")
            self.db.execute("""UPDATE egress_dispatcher SET status='in_flight',request_id=%s,wiki=%s,
                job_id=%s,token=%s,owner=%s,coverage_epoch=%s,cursor=%s,batch_id=%s WHERE singleton=true""",
                            (request_id, wiki, job, token, owner, state[0], item[4], item[7]))
            if include_bounds:
                return request_id, item[4], wiki, item[5], item[6]
            return request_id, item[4]

    def dispatch_page(self, job, token, owner, fetch):
        """Execute one synthetic callback; its receipt is not real-source proof."""
        request_id, cursor = self._begin(job, token, owner)
        page = fetch(cursor)
        self._settle_page(job, token, owner, request_id, cursor, page, source_kind='fixture')

    def dispatch_recentchanges(self, job, token, owner, client):
        """Fetch using immutable bounds obtained under the job lock, never caller-supplied bounds."""
        if type(client) is not RecentChangesPageClient:
            raise ValueError('an explicit RecentChangesPageClient is required')
        request_id, cursor, wiki, start, end = self._begin(job, token, owner, include_bounds=True)
        try:
            page = self._fetch_source(client, wiki, datetime.fromtimestamp(start, timezone.utc),
                                      datetime.fromtimestamp(end, timezone.utc), cursor)
        except SourcePageError as error:
            if error.not_sent:
                self._settle_retry(job, token, owner, request_id, 0, blocked=True)
            elif error.definitive_retry:
                self._settle_retry(job, token, owner, request_id, max(self.cooldown_seconds, error.retry_after or 0))
            raise
        self._settle_page(job, token, owner, request_id, cursor, page, source_kind='recentchanges')

    def _settle_retry(self, job, token, owner, request_id, delay, *, blocked=False):
        with self.db.transaction():
            row = self.db.execute("SELECT wiki FROM backfill_jobs WHERE id=%s", (job,)).fetchone()
            if not row:
                raise EgressBlocked('missing job for source retry')
            state = self.db.execute("SELECT coverage_epoch FROM state WHERE wiki=%s FOR UPDATE", (row[0],)).fetchone()
            item = self.db.execute("""SELECT coverage_epoch,status,token,lease_owner,batch_id FROM backfill_jobs
                WHERE id=%s FOR UPDATE""", (job,)).fetchone()
            gate = self._dispatcher()
            valid = self.db.execute("SELECT lease_until>clock_timestamp() FROM backfill_jobs WHERE id=%s",
                                    (job,)).fetchone()
            if (not state or not item or item[:4] != (state[0], 'leased', token, owner)
                    or gate[1:8] != ('in_flight', request_id, row[0], job, token, owner, state[0])
                    or gate[10] != item[4] or not self.db.execute('SELECT 1 FROM reconciliation_fences WHERE wiki=%s AND batch_id=%s', (row[0], item[4])).fetchone()
                    or not valid or not valid[0]):
                raise EgressBlocked('source retry has stale request')
            if blocked:
                self.db.execute("UPDATE backfill_jobs SET status='blocked' WHERE id=%s", (job,))
            self.db.execute("""UPDATE egress_dispatcher SET status='idle',request_id=NULL,
                wiki=NULL,job_id=NULL,token=NULL,owner=NULL,coverage_epoch=NULL,cursor=NULL,batch_id=NULL,
                next_allowed=clock_timestamp()+(%s * interval '1 second') WHERE singleton=true""", (delay,))

    def _settle_page(self, job, token, owner, request_id, cursor, page, *, source_kind):
        blocked = False
        try:
            with self.db.transaction():
                next_cursor = page.get('cursor') if isinstance(page, dict) else None
                if isinstance(next_cursor, str) and (
                        next_cursor == cursor or self.db.execute(
                            "SELECT 1 FROM egress_page_receipts WHERE job_id=%s AND cursor_out=%s LIMIT 1",
                            (job, next_cursor)).fetchone()):
                    # Roll back without clearing the durable in-flight marker. No
                    # automatic retry or later fetch can proceed without recovery.
                    raise EgressBlocked("source cursor cycle")
                try:
                    self._save_source_page(job, token, owner, request_id, page)
                except (SourceConflict, SourceIncomplete):
                    blocked = True
                gate = self._dispatcher()
                if gate[1] != "in_flight" or gate[2] != request_id:
                    raise EgressBlocked("request marker mismatch")
                if not blocked:
                    self.db.execute("""INSERT INTO egress_page_receipts
                        (request_id,wiki,coverage_epoch,batch_id,job_id,cursor_in,cursor_out,complete,source_kind)
                        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (request_id, gate[3], gate[7], gate[10], job, cursor, page['cursor'], page.get('complete', False),
                         source_kind))
                self.db.execute("""UPDATE egress_dispatcher SET status='idle', request_id=NULL,
                    wiki=NULL,job_id=NULL,token=NULL,owner=NULL,coverage_epoch=NULL,cursor=NULL,batch_id=NULL,
                    next_allowed=clock_timestamp()+(%s * interval '1 second') WHERE singleton=true""",
                                (self.cooldown_seconds,))
        except StaleLease:
            raise EgressBlocked("request lease or coverage epoch changed") from None
        if blocked:
            raise EgressBlocked("source conflict or missing revision")

    def close_batch(self, wiki, *, allow_fixture=False):
        if type(allow_fixture) is not bool:
            raise ValueError("invalid fixture mode")
        with self.db.transaction():
            state = self.db.execute("SELECT tx,coverage_epoch FROM state WHERE wiki=%s FOR UPDATE", (wiki,)).fetchone()
            if not state:
                raise EgressBlocked("unknown wiki")
            gate = self._dispatcher()
            fence = self.db.execute("SELECT frontier,query_end,batch_id,query_start FROM reconciliation_fences WHERE wiki=%s", (wiki,)).fetchone()
            batch = self.db.execute("SELECT status FROM egress_batches WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s FOR UPDATE",
                                    (wiki, state[1], fence[2])).fetchone() if fence and fence[2] else None
            if gate[1] != "idle" or not batch or batch[0] != "open" or not fence or fence[0] != state[0]:
                raise EgressBlocked("batch has active or unknown source work")
            jobs = self.db.execute("""SELECT id,start_time,end_time,status,cursor FROM backfill_jobs
                WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s ORDER BY start_time,id""", (wiki, state[1], fence[2])).fetchall()
            position = self._batch_start(wiki, state, fence)
            kinds = set()
            for job_id, start, end, status, cursor in jobs:
                if start != position or end <= start or status != "complete" or cursor is not None:
                    raise EgressBlocked("batch is incomplete")
                receipts = self.db.execute("""SELECT cursor_in,cursor_out,complete,source_kind FROM egress_page_receipts
                    WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s AND job_id=%s ORDER BY sequence""",
                    (wiki, state[1], fence[2], job_id)).fetchall()
                expected = None
                seen_cursors = set()
                for index, (cursor_in, cursor_out, complete, source_kind) in enumerate(receipts):
                    kinds.add(source_kind)
                    if (cursor_in != expected or complete != (index == len(receipts)-1)
                            or (not complete and cursor_out is None)
                            or (cursor_out is not None and cursor_out in seen_cursors)):
                        raise EgressBlocked("page provenance is incomplete")
                    if cursor_out is not None:
                        seen_cursors.add(cursor_out)
                    expected = cursor_out
                if not receipts or expected is not None:
                    raise EgressBlocked("page provenance is incomplete")
                position = end
            if not jobs or position != fence[1]:
                raise EgressBlocked("batch does not match fence")
            if kinds not in ({'fixture'}, {'recentchanges'}) or (kinds == {'fixture'} and not allow_fixture):
                raise EgressBlocked("fixture or mixed source pages are not production evidence")
            status = 'closed_fixture' if kinds == {'fixture'} else 'closed'
            self.db.execute("UPDATE egress_batches SET status=%s WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s",
                            (status, wiki, state[1], fence[2]))


class Policy2Dispatcher(Dispatcher):
    """Isolated policy-2 dispatcher; publication and process takeover remain disabled."""

    def _validate_schema(self):
        from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator
        MonotonicCoordinator(self.db).initialize()

    def _begin(self, job, token, owner, *, include_bounds=False):
        with self.db.transaction():
            self._validate_schema()
            valid = self.db.execute('''SELECT 1 FROM backfill_jobs j
                JOIN state s ON s.wiki=j.wiki AND s.coverage_epoch=j.coverage_epoch
                JOIN reconciliation_fences f ON f.wiki=j.wiki AND f.batch_id=j.batch_id
                WHERE j.id=%s AND f.frontier=s.tx AND f.query_start>=s.tx
                  AND j.query_start=j.start_time AND j.start_time>=f.query_start
                  AND j.end_time<=f.query_end AND j.start_time<j.end_time
                  AND EXISTS (SELECT 1 FROM policy2_observed_gaps g WHERE g.wiki=j.wiki
                              AND g.start_time<=j.start_time AND g.end_time>=j.end_time)
                FOR UPDATE OF s,j,f''', (job,)).fetchone()
            if not valid:
                raise EgressBlocked('job is outside a recorded gap or current fence')
            return super()._begin(job, token, owner, include_bounds=include_bounds)

    def _fetch_source(self, client, wiki, start, end, cursor):
        return client.fetch_with_page_ids(wiki, start, end, cursor)

    def _batch_start(self, wiki, state, fence):
        start = fence[3]
        if start < state[0] or start >= fence[1] or not self.db.execute(
                '''SELECT 1 FROM policy2_observed_gaps
                   WHERE wiki=%s AND start_time<=%s AND end_time>=%s''',
                (wiki, start, fence[1])).fetchone():
            raise EgressBlocked('batch is outside a recorded gap')
        return start

    def _save_source_page(self, job, token, owner, request_id, page):
        from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator
        MonotonicCoordinator(self.db).save_page_with_ids(
            job, token, owner, _request_id=request_id, _dispatcher_secret=self._secret, **page)
