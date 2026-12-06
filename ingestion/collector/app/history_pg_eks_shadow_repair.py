"""Advance and repair a disposable PostgreSQL shadow from committed collector evidence."""
import json
import os
import time
from contextlib import ExitStack

import psycopg
import requests
from psycopg import sql

from ingestion.collector.app.history_pg_egress import Policy2Dispatcher
from ingestion.collector.app.history_pg_gap_commit import commit_recentchanges, install_gap_committer
from ingestion.collector.app.history_pg_kafka_shadow_smoke import validate_shadow_dsn
from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator
from ingestion.collector.app.history_pg_shadow_advance import (
    RUNTIME_SHADOW_SCHEMAS,
    install_shadow_advancer,
    upgrade_runtime_shadow_advancer,
)
from ingestion.collector.app.history_pg_shadow_gap import _barrier, commit_shadow_gap
from ingestion.collector.app.history_pg_source import RecentChangesPageClient, SourcePageError

COOLDOWN_SECONDS = 12
WIKIS = ('viwiki', 'enwiki')
OWNER = 'eks-shadow-repair'


def settled_gap(db, wiki, frontier):
    """Return a single eligible recorded interval beginning at the current frontier."""
    rows = db.execute('''SELECT start_time,end_time FROM policy2_observed_gaps
        WHERE wiki=%s AND start_time<=%s AND end_time>%s
        AND end_time<=extract(epoch FROM clock_timestamp())-120
        ORDER BY start_time LIMIT 2''', (wiki, frontier, frontier)).fetchall()
    if len(rows) != 1:
        return None
    start, end = rows[0]
    if start < frontier:
        previous = db.execute('''SELECT end_time,resolved_until FROM policy2_shadow_gap_resolutions
            WHERE wiki=%s AND start_time=%s''', (wiki, start)).fetchone()
        if previous != (end, frontier):
            return None
    return start, min(end, frontier + 300)


def checkpoint_reaches_barrier(db, wiki, vector):
    checkpoints = dict(db.execute('SELECT partition,next_offset FROM policy2_kafka_checkpoints WHERE wiki=%s',
                                  (wiki,)).fetchall())
    return set(checkpoints) == {int(part) for part in vector} and all(
        checkpoints[int(part)] >= offset for part, offset in vector.items())


class Repair:
    """A single dispatcher owns one bounded batch. An interrupted request stays fenced."""

    def __init__(self, db, wiki, *, commit_gap=None, dispatcher_key=None, auto_recovery=False):
        self.db = db
        self.wiki = wiki
        self.commit_gap = commit_gap or (commit_recentchanges if auto_recovery else commit_shadow_gap)
        self.auto_recovery = auto_recovery
        self.dispatcher_key = dispatcher_key
        self.dispatcher = None
        self.job = None

    def reattach(self):
        """Restore only a settled one-job batch after the previous worker releases its lock."""
        if self.dispatcher_key is None:
            return False
        db, wiki = self.db, self.wiki
        if db.execute("SELECT to_regclass('egress_dispatcher')").fetchone() == (None,):
            return False
        jobs = db.execute('''SELECT j.id FROM reconciliation_fences f
            JOIN backfill_jobs j ON j.wiki=f.wiki AND j.batch_id=f.batch_id
            JOIN egress_batches b ON (b.wiki,b.coverage_epoch,b.batch_id)=(j.wiki,j.coverage_epoch,j.batch_id)
            WHERE f.wiki=%s AND f.query_start=f.frontier AND j.query_start=f.query_start
              AND j.end_time=f.query_end AND b.status='open' ''', (wiki,)).fetchall()
        dispatcher = Policy2Dispatcher(db, cooldown_seconds=COOLDOWN_SECONDS)
        if len(jobs) != 1 or not dispatcher.reattach_idle(self.dispatcher_key):
            return False
        self.dispatcher, self.job = dispatcher, jobs[0][0]
        return True

    def tick(self, client, *, may_request):
        db, wiki = self.db, self.wiki
        if not db.execute("SELECT to_regclass('policy2_collector_ack')").fetchone()[0]:
            return 'waiting_for_ledger', False
        tx, = db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone()
        if any(db.execute(f'SELECT 1 FROM {table} WHERE wiki=%s LIMIT 1', (wiki,)).fetchone()
               for table in ('policy2_issues', 'policy2_legacy_evidence', 'conflicts')):
            return 'fenced', False
        if self.dispatcher is None:
            if db.execute('SELECT 1 FROM reconciliation_fences WHERE wiki=%s', (wiki,)).fetchone():
                if not self.reattach():
                    return 'fenced', False
            else:
                gap = settled_gap(db, wiki, tx)
                if gap is None:
                    return self.advance(), False
                dispatcher = Policy2Dispatcher(db, cooldown_seconds=COOLDOWN_SECONDS)
                try:
                    with db.transaction():
                        if self.auto_recovery:
                            status, = db.execute("SELECT policy2_commit_recovery_gap(%s,'sse')", (wiki,)).fetchone()
                            if status != 'needs_recentchanges':
                                return status, False
                        job, = MonotonicCoordinator(db).prepare_observed_gap(wiki, gap[0], [gap[1]])
                        _barrier(db, wiki)
                        dispatcher.initialize()
                        dispatcher.register(secret=self.dispatcher_key)
                        dispatcher.open_batch(wiki)
                except ValueError:
                    return 'waiting_for_gap_ack', False
                self.dispatcher, self.job = dispatcher, job
        vector = _barrier(db, wiki)
        if not checkpoint_reaches_barrier(db, wiki, vector):
            return 'backlog', False
        status = db.execute('SELECT status FROM backfill_jobs WHERE id=%s', (self.job,)).fetchone()[0]
        if status == 'complete':
            with db.transaction():
                self.dispatcher.close_batch(wiki)
                self.commit_gap(db, wiki)
                self.dispatcher.release()
            self.dispatcher, self.job = None, None
            return 'gap_committed', False
        if status == 'blocked':
            return 'fenced', False
        gate = db.execute('SELECT status,next_allowed<=clock_timestamp() FROM egress_dispatcher').fetchone()
        if not may_request or gate != ('idle', True):
            return 'waiting_for_dispatcher', False
        lease = db.execute('SELECT token FROM backfill_jobs WHERE id=%s AND lease_owner=%s '
                           'AND lease_until>clock_timestamp()', (self.job, OWNER)).fetchone()
        if lease is None:
            claimed = MonotonicCoordinator(db).claim(OWNER, lease_seconds=180)
            if not claimed or claimed.id != self.job:
                return 'waiting_for_lease', False
            token = claimed.token
        else:
            token = lease[0]
        try:
            self.dispatcher.dispatch_recentchanges(self.job, token, OWNER, client)
        except SourcePageError:
            return 'source_error', True
        return 'gap_page', True

    def advance(self):
        db, wiki = self.db, self.wiki
        source = db.execute('SELECT identity FROM policy2_collector_source WHERE wiki=%s', (wiki,)).fetchone()
        stream = db.execute('SELECT instance_id,cluster_id,topic_id,topic_name FROM policy2_kafka_streams '
                            'WHERE wiki=%s', (wiki,)).fetchone()
        if not source or not stream:
            return 'waiting_for_ledger'
        status, _ = db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)',
                               (wiki, source[0], *stream)).fetchone()
        return status


def run(dsn):
    validate_shadow_dsn(dsn)
    from ingestion.collector.app.history_pg_eks_shadow import gap_recovery_since

    enabled = {wiki for wiki in WIKIS if gap_recovery_since(wiki) is not None}
    dispatcher_key = bytes.fromhex(os.environ['HISTORY_GAP_DISPATCHER_KEY']) if enabled else None
    if enabled and len(dispatcher_key) != 32:
        raise ValueError('HISTORY_GAP_DISPATCHER_KEY must contain 32 hex-encoded bytes')
    with ExitStack() as resources:
        session = resources.enter_context(requests.Session())
        client = RecentChangesPageClient(session)
        databases = {wiki: resources.enter_context(psycopg.connect(dsn, hostaddr='127.0.0.1', autocommit=True)) for wiki in WIKIS}
        for wiki, db in databases.items():
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(RUNTIME_SHADOW_SCHEMAS[wiki])))
            if wiki in enabled and not db.execute('SELECT pg_try_advisory_lock(hashtextextended(%s,0))',
                                                 ('gap-repair:' + RUNTIME_SHADOW_SCHEMAS[wiki],)).fetchone()[0]:
                raise ValueError('automatic repair already running for this wiki')
        workers, statuses = {}, {}
        next_request = time.monotonic() + COOLDOWN_SECONDS
        while True:
            for wiki, db in databases.items():
                if wiki not in workers:
                    if not db.execute("SELECT to_regclass('policy2_collector_ack')").fetchone()[0]:
                        continue
                    if not db.execute("SELECT to_regclass('policy2_shadow_advancer')").fetchone()[0]:
                        from uuid import uuid4
                        install_shadow_advancer(db, 'wp_tx_' + uuid4().hex)
                    else:
                        upgrade_runtime_shadow_advancer(db)
                    if wiki in enabled:
                        install_gap_committer(db)
                    workers[wiki] = Repair(db, wiki, dispatcher_key=dispatcher_key if wiki in enabled else None,
                                           auto_recovery=wiki in enabled)
                status, requested = workers[wiki].tick(client, may_request=time.monotonic() >= next_request)
                if requested:
                    next_request = time.monotonic() + COOLDOWN_SECONDS
                if statuses.get(wiki) != status:
                    tx, = db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone()
                    print(json.dumps({'wiki': wiki, 'repair': status, 'tx': tx}), flush=True)
                    statuses[wiki] = status
            time.sleep(2)


if __name__ == '__main__':
    run(os.environ['HISTORY_PG_DSN'])
