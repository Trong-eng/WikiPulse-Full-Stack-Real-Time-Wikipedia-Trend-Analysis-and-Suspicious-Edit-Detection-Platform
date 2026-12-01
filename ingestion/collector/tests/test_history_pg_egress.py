"""Isolated PostgreSQL tests for a single fail-closed source dispatcher."""

import os
import threading
import time
from uuid import uuid4

import pytest

from ingestion.collector.app.history_pg_egress import Dispatcher, EgressBlocked
from ingestion.collector.app.history_pg_jobs import Coordinator

psycopg = pytest.importorskip("psycopg")
DSN = os.environ.get("WIKIPULSE_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="isolated PostgreSQL DSN not configured")


@pytest.fixture
def context():
    from psycopg import sql

    schema = "wp_egress_" + uuid4().hex
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            c = Coordinator(db)
            c.initialize()
            db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('enwiki',1000,2000)")
            job, = c.create_batch("enwiki", [2150.0], overlap_seconds=300)
            lease = c.claim("worker", lease_seconds=60)
            d = Dispatcher(db, cooldown_seconds=1)
            d.initialize()
            d.register()
            d.open_batch("enwiki")
            yield db, c, d, job, lease, schema
        finally:
            db.execute("SET search_path TO public")
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_page_commit_and_batch_close_preserve_fence(context):
    db, _, dispatcher, job, lease, _ = context
    dispatcher.dispatch_page(job, lease.token, "worker", lambda cursor: {
        "cursor": None, "complete": True, "missing": 0,
        "observations": [(1, 2001.0, "edit")],
    })
    assert db.execute("SELECT status,cursor FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("complete", None)
    assert db.execute("SELECT count(*) FROM backfill_observations WHERE job_id=%s", (job,)).fetchone() == (1,)
    assert db.execute("SELECT source_kind FROM egress_page_receipts").fetchone() == ("fixture",)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    with pytest.raises(EgressBlocked, match="fixture"):
        dispatcher.close_batch("enwiki")
    dispatcher.close_batch("enwiki", allow_fixture=True)
    assert db.execute("SELECT status FROM egress_batches").fetchone() == ("closed_fixture",)
    assert db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
    with pytest.raises(EgressBlocked):
        dispatcher.dispatch_page(job, lease.token, "worker", lambda cursor: {})


def test_graceful_release_allows_restart_without_resetting_cooldown(context):
    db, _, dispatcher, job, lease, _ = context
    dispatcher.dispatch_page(job, lease.token, 'worker', lambda cursor: {
        'cursor': None, 'complete': True, 'missing': 0, 'observations': [],
    })
    dispatcher.close_batch('enwiki', allow_fixture=True)
    db.execute("UPDATE egress_dispatcher SET next_allowed=clock_timestamp()+interval '30 seconds'")
    dispatcher.release()
    replacement = Dispatcher(db, cooldown_seconds=1)
    replacement.register()
    assert db.execute('SELECT status,next_allowed>clock_timestamp() FROM egress_dispatcher').fetchone() == ('idle', True)
    with pytest.raises(EgressBlocked):
        dispatcher.open_batch('enwiki')


def test_graceful_release_refuses_open_batch(context):
    db, _, dispatcher, _, _, _ = context
    with pytest.raises(EgressBlocked, match='open'):
        dispatcher.release()
    assert db.execute('SELECT status FROM egress_dispatcher').fetchone() == ('idle',)


def test_next_fixture_batch_does_not_reuse_previous_batch_receipts(context):
    db, coordinator, dispatcher, job, lease, _ = context
    dispatcher.dispatch_page(job, lease.token, "worker", lambda cursor: {
        "cursor": None, "complete": True, "missing": 0, "observations": [],
    })
    dispatcher.close_batch("enwiki", allow_fixture=True)
    # Synthetic simulation only: the production committer must remain fail-closed.
    db.execute("UPDATE state SET tx=2150 WHERE wiki='enwiki'")
    db.execute("DELETE FROM reconciliation_fences WHERE wiki='enwiki'")
    next_job, = coordinator.create_batch("enwiki", [2300.0], overlap_seconds=300)
    next_lease = coordinator.claim("worker", lease_seconds=60)
    assert next_lease.id == next_job
    dispatcher.open_batch("enwiki")
    db.execute("UPDATE egress_dispatcher SET next_allowed=clock_timestamp()-interval '1 second'")
    dispatcher.dispatch_page(next_job, next_lease.token, "worker", lambda cursor: {
        "cursor": None, "complete": True, "missing": 0, "observations": [],
    })
    dispatcher.close_batch("enwiki", allow_fixture=True)
    assert db.execute("SELECT count(*) FROM egress_batches WHERE status='closed_fixture'").fetchone() == (2,)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2150.0,)


def test_direct_page_save_cannot_bypass_registered_dispatcher(context):
    db, coordinator, dispatcher, job, lease, _ = context
    with pytest.raises(ValueError):
        coordinator.save_page(job, lease.token, "worker", cursor=None, complete=True, missing=0)
    assert db.execute("SELECT status FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("leased",)
    with pytest.raises(EgressBlocked):
        dispatcher.close_batch("enwiki")


def test_direct_page_save_cannot_bypass_unopened_batch(context):
    db, coordinator, dispatcher, _, _, _ = context
    db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('viwiki',1000,2000)")
    job, = coordinator.create_batch("viwiki", [2150.0], overlap_seconds=300)
    lease = coordinator.claim("other", lease_seconds=60)
    assert lease.id == job
    with pytest.raises(ValueError, match="dispatcher provenance"):
        coordinator.save_page(job, lease.token, "other", cursor=None, complete=True, missing=0,
                              observations=[(99, 2001.0, "edit")])
    assert db.execute("SELECT status FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("leased",)
    assert db.execute("SELECT count(*) FROM backfill_observations WHERE job_id=%s", (job,)).fetchone() == (0,)
    assert db.execute("SELECT count(*) FROM reconciliation_fences WHERE wiki='viwiki'").fetchone() == (1,)
    dispatcher.open_batch("viwiki")


@pytest.mark.parametrize("cursors", [("A", "B", "A"), ("A", "A")])
def test_cursor_cycle_blocks_settlement_and_future_fetch(context, cursors):
    db, _, dispatcher, job, lease, _ = context
    for cursor in cursors[:-1]:
        db.execute("UPDATE egress_dispatcher SET next_allowed=clock_timestamp()-interval '1 second'")
        dispatcher.dispatch_page(job, lease.token, "worker", lambda previous, out=cursor: {
            "cursor": out, "complete": out is None, "missing": 0, "observations": [],
        })
    db.execute("UPDATE egress_dispatcher SET next_allowed=clock_timestamp()-interval '1 second'")
    with pytest.raises(EgressBlocked, match="cursor"):
        dispatcher.dispatch_page(job, lease.token, "worker", lambda previous: {
            "cursor": cursors[-1], "complete": False, "missing": 0,
            "observations": [(99, 2001.0, "edit")],
        })
    assert db.execute("SELECT status,cursor FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("leased", cursors[-2])
    assert db.execute("SELECT count(*) FROM backfill_observations WHERE job_id=%s", (job,)).fetchone() == (0,)
    assert db.execute("SELECT count(*) FROM egress_page_receipts WHERE job_id=%s", (job,)).fetchone() == (len(cursors)-1,)
    assert db.execute("SELECT status FROM egress_dispatcher").fetchone() == ("in_flight",)
    with pytest.raises(EgressBlocked):
        dispatcher.dispatch_page(job, lease.token, "worker", lambda previous: pytest.fail("unexpected fetch"))
    with pytest.raises(EgressBlocked):
        dispatcher.close_batch("enwiki", allow_fixture=True)
    assert db.execute("SELECT status FROM egress_batches WHERE wiki='enwiki'").fetchone() == ("open",)
    assert db.execute("SELECT count(*) FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (1,)


def test_close_rejects_legacy_cursor_cycle(context):
    db, _, dispatcher, job, lease, _ = context
    for cursor in ("A", "B", None):
        db.execute("UPDATE egress_dispatcher SET next_allowed=clock_timestamp()-interval '1 second'")
        dispatcher.dispatch_page(job, lease.token, "worker", lambda previous, out=cursor: {
            "cursor": out, "complete": out is None, "missing": 0, "observations": [],
        })
    # Mimic a stored chain from a prior version that allowed repeated cursors.
    db.execute("UPDATE egress_page_receipts SET cursor_out='A', complete=false WHERE cursor_in='B'")
    db.execute("INSERT INTO egress_page_receipts(request_id,wiki,coverage_epoch,batch_id,job_id,cursor_in,cursor_out,complete,source_kind) "
               "SELECT 'legacy-terminal',wiki,coverage_epoch,batch_id,job_id,'A',NULL,true,'fixture' FROM egress_page_receipts LIMIT 1")
    with pytest.raises(EgressBlocked, match="provenance"):
        dispatcher.close_batch("enwiki", allow_fixture=True)


def test_close_accepts_distinct_cursor_chain(context):
    db, _, dispatcher, job, lease, _ = context
    for cursor in ("A", "B", None):
        db.execute("UPDATE egress_dispatcher SET next_allowed=clock_timestamp()-interval '1 second'")
        dispatcher.dispatch_page(job, lease.token, "worker", lambda previous, out=cursor: {
            "cursor": out, "complete": out is None, "missing": 0, "observations": [],
        })
    dispatcher.close_batch("enwiki", allow_fixture=True)
    assert db.execute("SELECT status FROM egress_batches WHERE wiki='enwiki'").fetchone() == ("closed_fixture",)


def test_equal_cursors_in_different_jobs_are_independent(context):
    db, coordinator, dispatcher, en_job, en_lease, _ = context
    db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('viwiki',1000,2000)")
    vi_job, = coordinator.create_batch("viwiki", [2150.0], overlap_seconds=300)
    vi_lease = coordinator.claim("other", lease_seconds=60)
    assert vi_lease.id == vi_job
    dispatcher.open_batch("viwiki")
    for job, lease, owner in ((en_job, en_lease, "worker"), (vi_job, vi_lease, "other")):
        for cursor in ("same-cursor", None):
            db.execute("UPDATE egress_dispatcher SET next_allowed=clock_timestamp()-interval '1 second'")
            dispatcher.dispatch_page(job, lease.token, owner, lambda previous, out=cursor: {
                "cursor": out, "complete": out is None, "missing": 0, "observations": [],
            })
    dispatcher.close_batch("enwiki", allow_fixture=True)
    dispatcher.close_batch("viwiki", allow_fixture=True)
    assert db.execute("SELECT count(*) FROM egress_batches WHERE status='closed_fixture'").fetchone() == (2,)
    assert db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (2,)


def test_real_source_uses_job_bound_wiki_and_full_overlap(context):
    from datetime import datetime, timezone

    from ingestion.collector.app.history_pg_source import RecentChangesPageClient

    class Response:
        headers = {}
        def raise_for_status(self):
            pass
        def json(self):
            return {"query": {"recentchanges": []}}

    class Session:
        def __init__(self):
            self.calls = []
        def get(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return Response()

    db, _, dispatcher, job, lease, _ = context
    session = Session()
    client = RecentChangesPageClient(session, clock=lambda: datetime.fromtimestamp(2500, timezone.utc))
    dispatcher.dispatch_recentchanges(job, lease.token, "worker", client)
    url, request = session.calls[0]
    assert url == "https://en.wikipedia.org/w/api.php"
    assert request["params"]["rcstart"] == datetime.fromtimestamp(1700, timezone.utc).isoformat().replace("+00:00", "Z")
    assert request["params"]["rcend"] == datetime.fromtimestamp(2150, timezone.utc).isoformat().replace("+00:00", "Z")
    assert db.execute("SELECT source_kind FROM egress_page_receipts").fetchone() == ("recentchanges",)


def test_definitive_429_releases_marker_but_persists_global_cooldown(context):
    from datetime import datetime, timezone

    import requests

    from ingestion.collector.app.history_pg_source import RecentChangesPageClient, SourcePageError

    class Response:
        status_code = 429
        headers = {"Retry-After": "45"}
        def raise_for_status(self):
            raise requests.HTTPError("private", response=self)

    class Session:
        def get(self, *args, **kwargs):
            return Response()

    db, _, dispatcher, job, lease, _ = context
    client = RecentChangesPageClient(Session(), clock=lambda: datetime.fromtimestamp(2500, timezone.utc))
    with pytest.raises(SourcePageError):
        dispatcher.dispatch_recentchanges(job, lease.token, "worker", client)
    status, wait = db.execute("SELECT status,extract(epoch FROM next_allowed-clock_timestamp()) "
                              "FROM egress_dispatcher").fetchone()
    assert status == "idle" and 40 <= wait <= 45
    assert db.execute("SELECT cursor,status FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == (None, "leased")
    assert db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


def test_timeout_keeps_inflight_marker(context):
    from datetime import datetime, timezone

    import requests

    from ingestion.collector.app.history_pg_source import RecentChangesPageClient, SourcePageError

    class Session:
        def get(self, *args, **kwargs):
            raise requests.Timeout("private")

    db, _, dispatcher, job, lease, _ = context
    client = RecentChangesPageClient(Session(), clock=lambda: datetime.fromtimestamp(2500, timezone.utc))
    with pytest.raises(SourcePageError):
        dispatcher.dispatch_recentchanges(job, lease.token, "worker", client)
    assert db.execute("SELECT status FROM egress_dispatcher").fetchone() == ("in_flight",)


def test_rejected_bounds_do_not_leave_a_phantom_inflight_request(context):
    from datetime import datetime, timezone

    from ingestion.collector.app.history_pg_source import RecentChangesPageClient, SourcePageError

    class Session:
        def get(self, *args, **kwargs):
            raise AssertionError("preflight must reject before network")

    db, _, dispatcher, job, lease, _ = context
    client = RecentChangesPageClient(Session(), clock=lambda: datetime.fromtimestamp(2150, timezone.utc))
    with pytest.raises(SourcePageError):
        dispatcher.dispatch_recentchanges(job, lease.token, "worker", client)
    assert db.execute("SELECT status FROM egress_dispatcher").fetchone() == ("idle",)
    assert db.execute("SELECT status FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("blocked",)
    assert db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


def test_definitive_maxlag_releases_marker_and_persists_cooldown(context):
    from datetime import datetime, timezone

    from ingestion.collector.app.history_pg_source import RecentChangesPageClient, SourcePageError

    class Response:
        headers = {"Retry-After": "47"}
        def raise_for_status(self):
            pass
        def json(self):
            return {"error": {"code": "maxlag", "info": "private"}}

    class Session:
        def get(self, *args, **kwargs):
            return Response()

    db, _, dispatcher, job, lease, _ = context
    client = RecentChangesPageClient(Session(), clock=lambda: datetime.fromtimestamp(2500, timezone.utc))
    with pytest.raises(SourcePageError) as caught:
        dispatcher.dispatch_recentchanges(job, lease.token, "worker", client)
    status, wait = db.execute("SELECT status,extract(epoch FROM next_allowed-clock_timestamp()) "
                              "FROM egress_dispatcher").fetchone()
    assert status == "idle" and 42 <= wait <= 47
    assert "private" not in str(caught.value)


def test_closed_batch_requires_durable_receipt_for_each_completed_job(context):
    db, _, dispatcher, job, _, _ = context
    db.execute("UPDATE backfill_jobs SET status='complete',cursor=NULL WHERE id=%s", (job,))
    with pytest.raises(EgressBlocked):
        dispatcher.close_batch("enwiki")
    assert db.execute("SELECT status FROM egress_batches").fetchone() == ("open",)


def test_multi_page_receipt_chain_must_be_contiguous(context):
    db, _, dispatcher, job, lease, _ = context
    dispatcher.dispatch_page(job, lease.token, "worker", lambda cursor: {
        "cursor": "next", "complete": False, "missing": 0, "observations": [],
    })
    db.execute("UPDATE egress_dispatcher SET next_allowed=clock_timestamp()-interval '1 second'")
    dispatcher.dispatch_page(job, lease.token, "worker", lambda cursor: {
        "cursor": None, "complete": True, "missing": 0, "observations": [],
    })
    db.execute("UPDATE egress_page_receipts SET cursor_in='wrong' WHERE complete=true")
    with pytest.raises(EgressBlocked, match="provenance"):
        dispatcher.close_batch("enwiki")
    assert db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


def test_dispatcher_cannot_open_a_batch_previously_filled_without_provenance(context):
    db, coordinator, dispatcher, _, _, _ = context
    db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('viwiki',1000,2000)")
    job, = coordinator.create_batch("viwiki", [2150.0], overlap_seconds=300)
    lease = coordinator.claim("other", lease_seconds=60)
    assert lease.id == job
    # Simulate legacy staged data from before dispatcher enforcement existed.
    db.execute("UPDATE backfill_jobs SET status='complete' WHERE id=%s", (job,))
    with pytest.raises(EgressBlocked):
        dispatcher.open_batch("viwiki")


def test_crash_after_marker_blocks_restart_and_close(context):
    db, _, dispatcher, job, lease, _ = context
    def interrupted(cursor):
        raise RuntimeError("synthetic request failure")

    with pytest.raises(RuntimeError):
        dispatcher.dispatch_page(job, lease.token, "worker", interrupted)
    assert db.execute("SELECT status FROM egress_dispatcher").fetchone() == ("in_flight",)
    with pytest.raises(EgressBlocked):
        Dispatcher(db).register()
    with pytest.raises(EgressBlocked):
        dispatcher.close_batch("enwiki")
    assert db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


def test_source_missing_blocks_and_retains_fence(context):
    db, _, dispatcher, job, lease, _ = context
    with pytest.raises(EgressBlocked):
        dispatcher.dispatch_page(job, lease.token, "worker", lambda cursor: {
            "cursor": None, "complete": True, "missing": 1, "observations": [],
        })
    assert db.execute("SELECT status FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("blocked",)
    assert db.execute("SELECT status FROM egress_dispatcher").fetchone() == ("idle",)
    with pytest.raises(EgressBlocked):
        dispatcher.close_batch("enwiki")
    assert db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


def test_rewind_during_request_rejects_settlement_and_keeps_marker(context):
    db, coordinator, dispatcher, job, lease, _ = context
    def late(cursor):
        coordinator.invalidate_after_rewind("enwiki", 1900.0)
        return {"cursor": None, "complete": True, "missing": 0, "observations": []}

    with pytest.raises(EgressBlocked):
        dispatcher.dispatch_page(job, lease.token, "worker", late)
    assert db.execute("SELECT status FROM egress_dispatcher").fetchone() == ("in_flight",)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (1860.0,)
    with pytest.raises(EgressBlocked):
        dispatcher.close_batch("enwiki")


def test_active_request_rejects_concurrent_duplicate_and_batch_close(context):
    from psycopg import sql

    db, _, dispatcher, job, lease, schema = context
    entered, release = threading.Event(), threading.Event()
    failure = []

    def fetch(cursor):
        entered.set()
        assert release.wait(5)
        return {"cursor": None, "complete": True, "missing": 0, "observations": []}

    def request():
        with psycopg.connect(DSN, autocommit=True) as other:
            other.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            copy = Dispatcher(other, cooldown_seconds=1)
            copy._secret = dispatcher._secret
            try:
                copy.dispatch_page(job, lease.token, "worker", fetch)
            except Exception as error:
                failure.append(error)

    thread = threading.Thread(target=request)
    thread.start()
    try:
        assert entered.wait(5)
        with pytest.raises(EgressBlocked):
            dispatcher.dispatch_page(job, lease.token, "worker", lambda cursor: {})
        with pytest.raises(EgressBlocked):
            dispatcher.close_batch("enwiki")
        assert db.execute("SELECT status FROM egress_dispatcher").fetchone() == ("in_flight",)
    finally:
        release.set()
        thread.join(5)
    assert not thread.is_alive() and not failure
    dispatcher.close_batch("enwiki", allow_fixture=True)


def test_expired_lease_after_dispatcher_lock_wait_cannot_start_request(context):
    from psycopg import sql

    db, _, dispatcher, job, lease, schema = context
    db.execute("UPDATE backfill_jobs SET lease_until=clock_timestamp()+interval '1 second' WHERE id=%s", (job,))
    started, called, failures = threading.Event(), [], []

    def request():
        with psycopg.connect(DSN, autocommit=True) as other:
            other.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            copy = Dispatcher(other, cooldown_seconds=1)
            copy._secret = dispatcher._secret
            started.set()
            try:
                copy.dispatch_page(job, lease.token, "worker", lambda cursor: called.append(True))
            except Exception as error:
                failures.append(error)

    with db.transaction():
        db.execute("SELECT singleton FROM egress_dispatcher FOR UPDATE")
        thread = threading.Thread(target=request)
        thread.start()
        assert started.wait(5)
        time.sleep(1.5)
    thread.join(5)
    assert not thread.is_alive() and not called
    assert len(failures) == 1 and isinstance(failures[0], EgressBlocked)
    assert db.execute("SELECT status FROM egress_dispatcher").fetchone() == ("idle",)


def test_page_settlement_rechecks_lease_after_dispatcher_lock_wait(context):
    from psycopg import sql

    db, _, dispatcher, job, lease, schema = context
    db.execute("UPDATE backfill_jobs SET lease_until=clock_timestamp()+interval '1 second' WHERE id=%s", (job,))
    request_id, _ = dispatcher._begin(job, lease.token, "worker")
    started, failures = threading.Event(), []

    def settle():
        with psycopg.connect(DSN, autocommit=True) as other:
            other.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            started.set()
            try:
                Coordinator(other).save_page(job, lease.token, "worker", cursor=None, complete=True,
                                             missing=0, _request_id=request_id,
                                             _dispatcher_secret=dispatcher._secret)
            except Exception as error:
                failures.append(error)

    with db.transaction():
        db.execute("SELECT singleton FROM egress_dispatcher FOR UPDATE")
        thread = threading.Thread(target=settle)
        thread.start()
        assert started.wait(5)
        time.sleep(1.5)
    thread.join(5)
    assert not thread.is_alive()
    assert len(failures) == 1 and isinstance(failures[0], ValueError)
    assert db.execute("SELECT status FROM egress_dispatcher").fetchone() == ("in_flight",)
    assert db.execute("SELECT status FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("leased",)


def test_one_dispatcher_and_cooldown_are_durable(context):
    db, _, dispatcher, job, lease, _ = context
    with pytest.raises(EgressBlocked):
        Dispatcher(db).register()
    dispatcher.dispatch_page(job, lease.token, "worker", lambda cursor: {
        "cursor": "next", "complete": False, "missing": 0, "observations": [],
    })
    with pytest.raises(EgressBlocked):
        dispatcher.dispatch_page(job, lease.token, "worker", lambda cursor: {})
    assert db.execute("SELECT cursor FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("next",)
    assert db.execute("SELECT status FROM egress_dispatcher").fetchone() == ("idle",)


def test_replaced_fence_rejects_old_inflight_page(context):
    db, _, dispatcher, job, lease, _ = context
    request_id, cursor = dispatcher._begin(job, lease.token, "worker")
    db.execute("UPDATE reconciliation_fences SET batch_id=%s WHERE wiki='enwiki'", (uuid4().hex,))
    with pytest.raises(ValueError):
        dispatcher._settle_page(job, lease.token, "worker", request_id, cursor, {
            "cursor": None, "complete": True, "missing": 0, "observations": [],
        }, source_kind="fixture")
    assert db.execute("SELECT status FROM egress_dispatcher").fetchone() == ("in_flight",)
    assert db.execute("SELECT count(*) FROM egress_page_receipts").fetchone() == (0,)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_missing_batch_identity_cannot_open(context):
    db, coordinator, dispatcher, job, lease, _ = context
    db.execute("UPDATE reconciliation_fences SET batch_id=NULL WHERE wiki='enwiki'")
    with pytest.raises(EgressBlocked):
        dispatcher.open_batch("enwiki")
    assert coordinator.claim("other", lease_seconds=60) is None
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
