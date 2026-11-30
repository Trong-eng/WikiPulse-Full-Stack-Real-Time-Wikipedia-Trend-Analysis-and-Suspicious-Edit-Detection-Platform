"""Ensure batch validation never advances the canonical frontier prematurely."""

import os
from uuid import uuid4

import pytest

from ingestion.collector.app.history_pg_batch_commit import BatchCommitter, UnsafeBatch
from ingestion.collector.app.history_pg_jobs import Coordinator
from ingestion.collector.app.history_pg_egress import Dispatcher

psycopg = pytest.importorskip("psycopg")
DSN = os.environ.get("WIKIPULSE_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="isolated PostgreSQL DSN not configured")


@pytest.fixture
def store():
    from psycopg import sql

    schema = "wp_batch_" + uuid4().hex
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    try:
        with psycopg.connect(DSN, autocommit=True) as db:
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            coord = Coordinator(db)
            coord.initialize()
            db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('enwiki',1000,2000)")
            yield coord
    finally:
        with psycopg.connect(DSN, autocommit=True) as db:
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_complete_batch_still_cannot_publish_without_dispatcher_quiescence(store):
    job, = store.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = store.claim("worker", lease_seconds=60)
    store.save_page(job, lease.token, "worker", cursor=None, observations=[(1, 2010.0, "edit")],
                    complete=True, missing=0)
    committer = BatchCommitter(store.db)
    inspection = committer.inspect("enwiki")
    assert not inspection.ready and inspection.reason == "missing_egress"
    with pytest.raises(UnsafeBatch, match="quiescence"):
        committer.commit("enwiki")
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


def _completed_batch_with_receipts(store):
    job, = store.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = store.claim("worker", lease_seconds=60)
    store.save_page(job, lease.token, "worker", cursor=None, complete=True, missing=0)
    Dispatcher(store.db).initialize()
    epoch, batch = store.db.execute("SELECT coverage_epoch,batch_id FROM backfill_jobs WHERE id=%s", (job,)).fetchone()
    store.db.execute("INSERT INTO egress_batches VALUES('enwiki',%s,%s,'closed')", (epoch, batch))
    for request, cursor_in, cursor_out, complete in (("first", None, "A", False), ("last", "A", None, True)):
        store.db.execute("INSERT INTO egress_page_receipts(request_id,wiki,coverage_epoch,batch_id,job_id,cursor_in,cursor_out,complete,source_kind) "
                         "VALUES(%s,'enwiki',%s,%s,%s,%s,%s,%s,'recentchanges')",
                         (request, epoch, batch, job, cursor_in, cursor_out, complete))
    return job


def test_preflight_correct_receipt_shape_still_cannot_publish(store):
    _completed_batch_with_receipts(store)
    inspection = BatchCommitter(store.db).inspect("enwiki")
    assert inspection.reason == "awaiting_quiescence" and not inspection.ready
    with pytest.raises(UnsafeBatch):
        BatchCommitter(store.db).commit("enwiki")
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


@pytest.mark.parametrize("sources", [4, 5, 6, 7])
@pytest.mark.parametrize("event_type", ["edit", "new"])
def test_matching_sse_revision_without_event_type_remains_unverified(store, sources, event_type):
    job = _completed_batch_with_receipts(store)
    store.db.execute("INSERT INTO revisions VALUES('enwiki',42,2100.0,NULL,%s)", (sources,))
    store.db.execute("INSERT INTO backfill_observations VALUES(%s,42,2100.0,%s)", (job, event_type))
    before = store.db.execute("SELECT tx,generation FROM state WHERE wiki='enwiki'").fetchone()
    result = BatchCommitter(store.db).inspect("enwiki")
    assert not result.ready and result.reason == "event_type_unverified"
    with pytest.raises(UnsafeBatch):
        BatchCommitter(store.db).commit("enwiki")
    assert store.db.execute("SELECT tx,generation FROM state WHERE wiki='enwiki'").fetchone() == before
    assert store.db.execute("SELECT count(*) FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (1,)


@pytest.mark.parametrize("sources", [1, 2, 3])
def test_non_sse_matching_revision_does_not_trigger_sse_diagnostic(store, sources):
    job = _completed_batch_with_receipts(store)
    store.db.execute("INSERT INTO revisions VALUES('enwiki',42,2100.0,NULL,%s)", (sources,))
    store.db.execute("INSERT INTO backfill_observations VALUES(%s,42,2100.0,'edit')", (job,))
    assert BatchCommitter(store.db).inspect("enwiki").reason == "awaiting_quiescence"


def test_conflicting_timestamp_takes_priority_over_missing_sse_type(store):
    job = _completed_batch_with_receipts(store)
    store.db.execute("INSERT INTO revisions VALUES('enwiki',42,2100.0,NULL,4)")
    store.db.execute("INSERT INTO backfill_observations VALUES(%s,42,2101.0,'edit')", (job,))
    assert BatchCommitter(store.db).inspect("enwiki").reason == "canonical_conflict"


@pytest.mark.parametrize("start,end", [(1900.0, 1950.0), (2150.0, 2200.0), (1950.0, 2050.0)])
def test_preflight_rejects_extra_job_outside_batch_fence(store, start, end):
    job = _completed_batch_with_receipts(store)
    store.db.execute("""INSERT INTO backfill_jobs
        (wiki,start_time,end_time,query_start,coverage_epoch,batch_id,status)
        SELECT wiki,%s,%s,query_start,coverage_epoch,batch_id,'complete'
        FROM backfill_jobs WHERE id=%s""", (start, end, job))
    result = BatchCommitter(store.db).inspect("enwiki")
    assert not result.ready and result.reason == "invalid_jobs"
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


def test_preflight_accepts_two_contiguous_jobs_with_independent_receipts(store):
    jobs = store.create_batch("enwiki", [2150.0, 2300.0], overlap_seconds=300)
    for _ in jobs:
        lease = store.claim("worker", lease_seconds=60)
        store.save_page(lease.id, lease.token, "worker", cursor=None, complete=True, missing=0)
    Dispatcher(store.db).initialize()
    epoch, batch = store.db.execute("SELECT coverage_epoch,batch_id FROM backfill_jobs WHERE id=%s", (jobs[0],)).fetchone()
    store.db.execute("INSERT INTO egress_batches VALUES('enwiki',%s,%s,'closed')", (epoch, batch))
    for index, job in enumerate(jobs):
        for suffix, cursor_in, cursor_out, complete in (("first", None, "A", False), ("last", "A", None, True)):
            store.db.execute("INSERT INTO egress_page_receipts(request_id,wiki,coverage_epoch,batch_id,job_id,cursor_in,cursor_out,complete,source_kind) "
                             "VALUES(%s,'enwiki',%s,%s,%s,%s,%s,%s,'recentchanges')",
                             (f"{index}-{suffix}", epoch, batch, job, cursor_in, cursor_out, complete))
    result = BatchCommitter(store.db).inspect("enwiki")
    assert not result.ready and result.reason == "awaiting_quiescence"
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


@pytest.mark.parametrize("mutation", [
    "DELETE FROM egress_batches",
    "UPDATE egress_batches SET status='closed_fixture'",
    "DELETE FROM egress_page_receipts WHERE request_id='last'",
    "UPDATE egress_page_receipts SET source_kind='fixture' WHERE request_id='first'",
    "UPDATE egress_page_receipts SET wiki='viwiki' WHERE request_id='first'",
    "UPDATE egress_page_receipts SET coverage_epoch=coverage_epoch+1 WHERE request_id='first'",
    "UPDATE egress_page_receipts SET batch_id='wrong' WHERE request_id='first'",
    "UPDATE egress_page_receipts SET cursor_in='wrong' WHERE request_id='last'",
    "UPDATE egress_page_receipts SET cursor_out='A', complete=false WHERE request_id='last'",
])
def test_preflight_rejects_incomplete_or_untrusted_receipt_shape(store, mutation):
    _completed_batch_with_receipts(store)
    store.db.execute(mutation)
    result = BatchCommitter(store.db).inspect("enwiki")
    assert not result.ready and result.reason in {"missing_egress", "invalid_egress"}
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


def test_preflight_rejects_cursor_cycle_even_with_valid_terminal(store):
    _completed_batch_with_receipts(store)
    store.db.execute("UPDATE egress_page_receipts SET cursor_out='B',complete=false WHERE request_id='last'")
    store.db.execute("INSERT INTO egress_page_receipts(request_id,wiki,coverage_epoch,batch_id,job_id,cursor_in,cursor_out,complete,source_kind) "
                     "SELECT 'loop',wiki,coverage_epoch,batch_id,job_id,'B','A',false,'recentchanges' FROM egress_page_receipts LIMIT 1")
    store.db.execute("INSERT INTO egress_page_receipts(request_id,wiki,coverage_epoch,batch_id,job_id,cursor_in,cursor_out,complete,source_kind) "
                     "SELECT 'terminal',wiki,coverage_epoch,batch_id,job_id,'A',NULL,true,'recentchanges' FROM egress_page_receipts LIMIT 1")
    assert BatchCommitter(store.db).inspect("enwiki").reason == "invalid_egress"


def test_missing_or_out_of_order_job_is_not_ready(store):
    store.create_batch("enwiki", [2150.0, 2300.0], overlap_seconds=300)
    lease = store.claim("worker", lease_seconds=60)
    store.save_page(lease.id, lease.token, "worker", cursor=None, complete=True, missing=0)
    result = BatchCommitter(store.db).inspect("enwiki")
    assert not result.ready and result.reason == "incomplete_jobs"


def test_preflight_rejects_insufficient_overlap(store):
    job, = store.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = store.claim("worker", lease_seconds=60)
    store.save_page(job, lease.token, "worker", cursor=None, complete=True, missing=0)
    store.db.execute("UPDATE backfill_jobs SET query_start=start_time WHERE id=%s", (job,))
    result = BatchCommitter(store.db).inspect("enwiki")
    assert not result.ready and result.reason == "invalid_jobs"


def test_cross_job_source_conflict_is_not_ready(store):
    store.create_batch("enwiki", [2150.0, 2300.0], overlap_seconds=300)
    first = store.claim("one", lease_seconds=60)
    store.save_page(first.id, first.token, "one", cursor=None, observations=[(42, 2100.0, "edit")],
                    complete=True, missing=0)
    second = store.claim("two", lease_seconds=60)
    store.save_page(second.id, second.token, "two", cursor=None, observations=[(42, 2101.0, "edit")],
                    complete=True, missing=0)
    result = BatchCommitter(store.db).inspect("enwiki")
    assert not result.ready and result.reason == "source_conflict"


def test_conflict_with_canonical_is_not_ready(store):
    store.db.execute("INSERT INTO revisions VALUES('enwiki',42,2100.0,NULL,1)")
    store.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = store.claim("worker", lease_seconds=60)
    store.save_page(lease.id, lease.token, "worker", cursor=None, observations=[(42, 2101.0, "edit")],
                    complete=True, missing=0)
    result = BatchCommitter(store.db).inspect("enwiki")
    assert not result.ready and result.reason == "canonical_conflict"


def test_new_revision_before_tx_requires_rewind(store):
    store.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = store.claim("worker", lease_seconds=60)
    store.save_page(lease.id, lease.token, "worker", cursor=None,
                    observations=[(43, 1900.0, "new")], complete=True, missing=0)
    result = BatchCommitter(store.db).inspect("enwiki")
    assert not result.ready and result.reason == "requires_rewind"


def test_rewind_keeps_publication_disabled(store):
    store.create_batch("enwiki", [2150.0], overlap_seconds=300)
    store.invalidate_after_rewind("enwiki", 1900.0)
    committer = BatchCommitter(store.db)
    assert not committer.inspect("enwiki").ready
    with pytest.raises(UnsafeBatch):
        committer.commit("enwiki")
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (1860.0,)
    assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
