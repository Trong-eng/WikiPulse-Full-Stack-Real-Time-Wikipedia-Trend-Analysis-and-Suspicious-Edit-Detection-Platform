"""Durable PostgreSQL backfill coordination; never advances canonical T_x.

Callers must use a dedicated autocommit connection. No network requests happen here.
This module is not connected to the LIVE pipeline or an automatic committer.
"""

import hashlib
import math
from dataclasses import dataclass
from uuid import uuid4

TABLES = ("state", "revisions", "minutes", "conflicts", "corrections", "offsets", "snapshots",
          "reconciliation_fences", "backfill_jobs", "backfill_observations", "backfill_conflicts")


class StaleLease(ValueError):
    """The job lease or coverage epoch is no longer current."""


class SourceConflict(ValueError):
    """A staged revision disagrees with another observation in this job."""


class SourceIncomplete(ValueError):
    """A source page was missing at least one required revision ID."""


@dataclass(frozen=True)
class Lease:
    id: int
    token: int
    cursor: str | None


class Coordinator:
    def __init__(self, db):
        if not db.autocommit:
            raise ValueError("coordinator requires an autocommit connection")
        self.db = db

    def _require_legacy_schema(self):
        identity = self.db.execute(
            'SELECT application,schema_version FROM continuity_schema_meta WHERE singleton=true'
        ).fetchone()
        if identity != ('wikipulse-continuity', 2):
            raise ValueError('legacy coordinator requires schema version 2')

    def initialize(self):
        """Create the v2 schema in the caller-selected isolated namespace."""
        with self.db.transaction():
            self.db.execute("SELECT pg_advisory_xact_lock(1464875860)")
            meta_exists = self.db.execute("SELECT to_regclass('continuity_schema_meta') IS NOT NULL").fetchone()[0]
            if meta_exists:
                identity = self.db.execute("SELECT application,schema_version FROM continuity_schema_meta "
                                           "WHERE singleton=true").fetchone()
                if identity != ("wikipulse-continuity", 2):
                    raise ValueError("unsupported continuity schema")
                present = {row[0] for row in self.db.execute("""SELECT c.relname FROM pg_class c
                    JOIN pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname=current_schema() AND c.relname=ANY(%s)""", (list(TABLES),))}
                if present != set(TABLES):
                    raise ValueError("incomplete continuity schema")
            else:
                existing = self.db.execute("""SELECT EXISTS(SELECT 1 FROM pg_class c
                    JOIN pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname=current_schema() AND c.relname=ANY(%s))""",
                    (list(TABLES),)).fetchone()[0]
                if existing:
                    raise ValueError("unidentified continuity schema")
                self.db.execute("""CREATE TABLE continuity_schema_meta (
                    singleton BOOLEAN PRIMARY KEY CHECK(singleton),
                    application TEXT NOT NULL, schema_version INTEGER NOT NULL)""")
                self.db.execute("INSERT INTO continuity_schema_meta VALUES(true,'wikipulse-continuity',2)")
            self.db.execute("""CREATE TABLE IF NOT EXISTS state (
                wiki TEXT PRIMARY KEY, scope_start DOUBLE PRECISION NOT NULL,
                tx DOUBLE PRECISION NOT NULL, generation BIGINT NOT NULL DEFAULT 1,
                coverage_epoch BIGINT NOT NULL DEFAULT 0)""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS revisions (
                wiki TEXT NOT NULL, revision_id BIGINT NOT NULL, event_time DOUBLE PRECISION NOT NULL,
                page_id BIGINT, sources INTEGER NOT NULL, PRIMARY KEY(wiki, revision_id))""")
            self.db.execute("CREATE INDEX IF NOT EXISTS revision_time ON revisions(wiki,event_time)")
            self.db.execute("""CREATE TABLE IF NOT EXISTS minutes (
                wiki TEXT NOT NULL, minute BIGINT NOT NULL, count BIGINT NOT NULL,
                PRIMARY KEY(wiki,minute))""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS conflicts (
                wiki TEXT NOT NULL, revision_id BIGINT NOT NULL, event_time DOUBLE PRECISION NOT NULL,
                incoming_time DOUBLE PRECISION NOT NULL, PRIMARY KEY(wiki,revision_id))""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS corrections (
                wiki TEXT NOT NULL, revision_id BIGINT NOT NULL, event_time DOUBLE PRECISION NOT NULL,
                PRIMARY KEY(wiki,revision_id))""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS offsets (
                wiki TEXT NOT NULL, cluster_id TEXT NOT NULL, topic TEXT NOT NULL,
                partition INTEGER NOT NULL, next_offset BIGINT NOT NULL,
                PRIMARY KEY(wiki,cluster_id,topic,partition))""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS snapshots (
                wiki TEXT NOT NULL, path TEXT NOT NULL, metadata TEXT NOT NULL,
                PRIMARY KEY(wiki,path))""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS reconciliation_fences (
                wiki TEXT PRIMARY KEY, frontier DOUBLE PRECISION NOT NULL,
                query_start DOUBLE PRECISION NOT NULL, query_end DOUBLE PRECISION NOT NULL, batch_id TEXT)""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS backfill_jobs (
                id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                wiki TEXT NOT NULL REFERENCES state(wiki), start_time DOUBLE PRECISION NOT NULL,
                end_time DOUBLE PRECISION NOT NULL, query_start DOUBLE PRECISION NOT NULL,
                coverage_epoch BIGINT NOT NULL, batch_id TEXT NOT NULL, status TEXT NOT NULL,
                token BIGINT NOT NULL DEFAULT 0, lease_owner TEXT, lease_until TIMESTAMPTZ,
                cursor TEXT, UNIQUE(wiki,start_time,end_time,coverage_epoch))""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS backfill_observations (
                job_id BIGINT NOT NULL REFERENCES backfill_jobs(id), revision_id BIGINT NOT NULL,
                event_time DOUBLE PRECISION NOT NULL, event_type TEXT NOT NULL,
                PRIMARY KEY(job_id,revision_id))""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS backfill_conflicts (
                job_id BIGINT NOT NULL REFERENCES backfill_jobs(id), revision_id BIGINT NOT NULL,
                event_time DOUBLE PRECISION NOT NULL, incoming_time DOUBLE PRECISION NOT NULL,
                event_type TEXT NOT NULL, incoming_type TEXT NOT NULL,
                PRIMARY KEY(job_id,revision_id))""")

    def create_batch(self, wiki, ends, *, overlap_seconds):
        if (wiki not in {"enwiki", "viwiki"} or not 1 <= len(ends) <= 3
                or type(overlap_seconds) is not int or overlap_seconds < 1
                or any(not math.isfinite(value) for value in ends)):
            raise ValueError("invalid batch")
        with self.db.transaction():
            self._require_legacy_schema()
            row = self.db.execute("SELECT scope_start,tx,coverage_epoch FROM state WHERE wiki=%s FOR UPDATE",
                                  (wiki,)).fetchone()
            if row is None:
                raise ValueError("wiki not bootstrapped")
            scope, tx, epoch = row
            starts = [tx, *ends[:-1]]
            if any(start >= end for start, end in zip(starts, ends, strict=True)):
                raise ValueError("batch must be contiguous and increasing")
            if self.db.execute("SELECT 1 FROM reconciliation_fences WHERE wiki=%s", (wiki,)).fetchone():
                raise ValueError("wiki already fenced")
            query_start = max(scope, tx - overlap_seconds)
            batch_id = uuid4().hex
            self.db.execute("INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end,batch_id) VALUES(%s,%s,%s,%s,%s)",
                            (wiki, tx, query_start, ends[-1], batch_id))
            self.db.execute("UPDATE state SET generation=generation+1 WHERE wiki=%s", (wiki,))
            ids = []
            for start, end in zip(starts, ends, strict=True):
                item = self.db.execute("""INSERT INTO backfill_jobs
                    (wiki,start_time,end_time,query_start,coverage_epoch,batch_id,status)
                    VALUES(%s,%s,%s,%s,%s,%s,'queued') RETURNING id""",
                    (wiki, start, end, max(scope, start-overlap_seconds), epoch, batch_id)).fetchone()
                ids.append(item[0])
            return ids

    def claim(self, owner, *, lease_seconds):
        if not owner or type(lease_seconds) is not int or lease_seconds < 1:
            raise ValueError("invalid lease")
        with self.db.transaction():
            self._require_legacy_schema()
            row = self.db.execute("""SELECT j.id FROM backfill_jobs j
                JOIN state s ON s.wiki=j.wiki AND s.coverage_epoch=j.coverage_epoch
                JOIN reconciliation_fences f ON f.wiki=j.wiki AND f.batch_id=j.batch_id
                WHERE j.status='queued' OR (j.status='leased' AND j.lease_until <= clock_timestamp())
                ORDER BY j.start_time,j.id FOR UPDATE OF j SKIP LOCKED LIMIT 1""").fetchone()
            if row is None:
                return None
            result = self.db.execute("""UPDATE backfill_jobs SET status='leased', token=token+1,
                lease_owner=%s, lease_until=clock_timestamp()+(%s * interval '1 second')
                WHERE id=%s RETURNING id,token,cursor""", (owner, lease_seconds, row[0])).fetchone()
            return Lease(*result)

    def save_page(self, job, token, owner, *, cursor, observations=(), complete=False, missing=None,
                  _request_id=None, _dispatcher_secret=None):
        if not owner or type(token) is not int or token < 1:
            raise ValueError("invalid page lease")
        if cursor is not None and not isinstance(cursor, str):
            raise ValueError("invalid cursor")
        if (type(complete) is not bool or type(missing) is not int or missing < 0
                or (complete and cursor is not None)):
            raise ValueError("invalid page completion")
        conflict = False
        with self.db.transaction():
            self._require_legacy_schema()
            identity = self.db.execute("SELECT wiki FROM backfill_jobs WHERE id=%s", (job,)).fetchone()
            if not identity:
                raise StaleLease("stale or expired job lease")
            state = self.db.execute("SELECT coverage_epoch FROM state WHERE wiki=%s FOR UPDATE",
                                    (identity[0],)).fetchone()
            item = self.db.execute("""SELECT wiki,query_start,end_time,coverage_epoch,status,token,lease_owner,batch_id
                FROM backfill_jobs WHERE id=%s FOR UPDATE""", (job,)).fetchone()
            valid_lease = self.db.execute("SELECT lease_until>clock_timestamp() FROM backfill_jobs WHERE id=%s",
                                          (job,)).fetchone()
            if (not state or not item or item[3] != state[0] or item[4] != "leased" or item[5] != token
                    or item[6] != owner or not valid_lease or not valid_lease[0]
                    or not self.db.execute("SELECT 1 FROM reconciliation_fences WHERE wiki=%s AND batch_id=%s", (identity[0], item[7])).fetchone()):
                raise StaleLease("stale or expired job lease")
            egress_exists = self.db.execute("SELECT to_regclass('egress_batches') IS NOT NULL").fetchone()[0]
            batch = (self.db.execute("SELECT status FROM egress_batches WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s",
                                     (identity[0], state[0], item[7])).fetchone() if egress_exists else None)
            if egress_exists and not batch:
                raise ValueError("page requires dispatcher provenance and an open batch")
            if batch:
                if not isinstance(_dispatcher_secret, bytes) or not isinstance(_request_id, str):
                    raise ValueError("page requires dispatcher provenance")
                gate = self.db.execute("""SELECT secret_hash,status,request_id,wiki,job_id,token,owner,coverage_epoch,batch_id
                    FROM egress_dispatcher WHERE singleton=true FOR UPDATE""").fetchone()
                if (batch[0] != "open" or not gate or gate != (
                        hashlib.sha256(_dispatcher_secret).hexdigest(), "in_flight", _request_id,
                        identity[0], job, token, owner, state[0], item[7])):
                    raise ValueError("invalid dispatcher provenance")
                valid_lease = self.db.execute("SELECT lease_until>clock_timestamp() FROM backfill_jobs WHERE id=%s",
                                              (job,)).fetchone()
                if not valid_lease or not valid_lease[0]:
                    raise StaleLease("stale or expired job lease")
            for revision, stamp, event_type in observations:
                if (type(revision) is not int or revision <= 0 or not math.isfinite(stamp)
                        or not item[1] <= stamp < item[2] or event_type not in {"edit", "new"}):
                    raise ValueError("invalid staged revision")
                old = self.db.execute("SELECT event_time,event_type FROM backfill_observations WHERE job_id=%s AND revision_id=%s",
                                      (job, revision)).fetchone()
                if old is not None and old != (stamp, event_type):
                    self.db.execute("INSERT INTO backfill_conflicts VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                                    (job, revision, old[0], stamp, old[1], event_type))
                    conflict = True
                    break
                if old is None:
                    self.db.execute("INSERT INTO backfill_observations VALUES(%s,%s,%s,%s)", (job, revision, stamp, event_type))
            status = "blocked" if conflict or missing else "complete" if complete else "leased"
            self.db.execute("UPDATE backfill_jobs SET cursor=%s,status=%s WHERE id=%s", (cursor, status, job))
        if conflict:
            raise SourceConflict("conflicting source observations; reconciliation required")
        if missing:
            raise SourceIncomplete("source page missing revision IDs; reconciliation required")

    def invalidate_after_rewind(self, wiki, tx):
        if type(tx) not in (int, float) or not math.isfinite(tx):
            raise ValueError("invalid frontier")
        with self.db.transaction():
            self._require_legacy_schema()
            row = self.db.execute("SELECT scope_start,tx FROM state WHERE wiki=%s FOR UPDATE", (wiki,)).fetchone()
            if not row or not row[0] <= tx < row[1]:
                raise ValueError("invalid rewind")
            tx = max(row[0], math.floor(tx / 60) * 60)
            self.db.execute("UPDATE state SET tx=%s,coverage_epoch=coverage_epoch+1,generation=generation+1 WHERE wiki=%s",
                            (tx, wiki))
            self.db.execute("UPDATE backfill_jobs SET status='invalid' WHERE wiki=%s AND status IN ('queued','leased','complete')",
                            (wiki,))
            self.db.execute("""INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end) VALUES(%s,%s,%s,%s)
                ON CONFLICT(wiki) DO UPDATE SET frontier=excluded.frontier,batch_id=NULL,
                query_start=LEAST(reconciliation_fences.query_start,excluded.query_start),
                query_end=GREATEST(reconciliation_fences.query_end,excluded.query_end)""",
                (wiki, tx, row[0], row[1]))
