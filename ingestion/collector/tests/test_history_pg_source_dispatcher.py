"""Integration of a mocked source page with the isolated PostgreSQL dispatcher."""

import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from ingestion.collector.app.history_pg_egress import Dispatcher
from ingestion.collector.app.history_pg_jobs import Coordinator
from ingestion.collector.app.history_pg_source import RecentChangesPageClient

psycopg = pytest.importorskip('psycopg')
DSN = os.environ.get('WIKIPULSE_TEST_PG_DSN')
pytestmark = pytest.mark.skipif(not DSN, reason='isolated PostgreSQL DSN not configured')


def test_validated_page_is_staged_only_after_dispatcher_marker():
    from psycopg import sql

    now = datetime(2026, 11, 29, tzinfo=timezone.utc)
    start = now - timedelta(days=1)
    end = start + timedelta(minutes=15)
    schema = 'wp_source_' + uuid4().hex
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            coordinator = Coordinator(db)
            coordinator.initialize()
            db.execute('INSERT INTO state(wiki,scope_start,tx) VALUES(%s,%s,%s)',
                       ('enwiki', (start - timedelta(days=1)).timestamp(), start.timestamp()))
            job, = coordinator.create_batch('enwiki', [end.timestamp()], overlap_seconds=300)
            lease = coordinator.claim('synthetic', lease_seconds=60)
            dispatcher = Dispatcher(db, cooldown_seconds=1)
            dispatcher.initialize()
            dispatcher.register()
            dispatcher.open_batch('enwiki')

            class Response:
                def raise_for_status(self):
                    pass

                def json(self):
                    return {'query': {'recentchanges': [
                        {'type': 'edit', 'revid': 5, 'timestamp': '2026-11-28T00:01:00Z'}]}}

            class Session:
                def get(self, url, **kwargs):
                    assert db.execute('SELECT status FROM egress_dispatcher').fetchone() == ('in_flight',)
                    return Response()

            source = RecentChangesPageClient(Session(), clock=lambda: now)
            query_start = start - timedelta(minutes=5)
            dispatcher.dispatch_page(job, lease.token, 'synthetic',
                                     lambda cursor: source.fetch('enwiki', query_start, end, cursor))
            assert db.execute('SELECT status FROM backfill_jobs WHERE id=%s', (job,)).fetchone() == ('complete',)
            assert db.execute('SELECT count(*) FROM egress_page_receipts').fetchone() == (1,)
            dispatcher.close_batch('enwiki', allow_fixture=True)
            assert db.execute('SELECT tx FROM state WHERE wiki=%s', ('enwiki',)).fetchone() == (start.timestamp(),)
            assert db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
        finally:
            db.execute('SET search_path TO public')
            db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))
