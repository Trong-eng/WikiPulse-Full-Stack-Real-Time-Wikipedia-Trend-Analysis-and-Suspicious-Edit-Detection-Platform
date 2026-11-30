"""PostgreSQL coordinator integration tests; uses a dedicated test database."""

import os
import threading
import time
from uuid import uuid4

import pytest

from ingestion.collector.app.history_pg_jobs import (
    Coordinator,
    SourceConflict,
    SourceIncomplete,
    StaleLease,
)

psycopg = pytest.importorskip("psycopg")
DSN = os.environ.get("WIKIPULSE_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="isolated PostgreSQL DSN not configured")


@pytest.fixture
def coordinator():
    schema = "wp_test_" + uuid4().hex
    from psycopg import sql

    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        store = Coordinator(db)
        store.initialize()
        db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('enwiki',1000,2000)")
        yield store
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_batch_fences_before_jobs_and_cannot_publish(coordinator):
    ids = coordinator.create_batch("enwiki", [2150.0, 2300.0, 2450.0], overlap_seconds=300)
    assert len(ids) == 3
    state = coordinator.db.execute("SELECT tx,coverage_epoch FROM state WHERE wiki='enwiki'").fetchone()
    fence = coordinator.db.execute("SELECT frontier,query_start,query_end FROM reconciliation_fences").fetchone()
    assert state == (2000.0, 0)
    assert fence == (2000.0, 1700.0, 2450.0)
    assert coordinator.db.execute("SELECT status FROM backfill_jobs ORDER BY start_time").fetchall() == [
        ("queued",), ("queued",), ("queued",)]
    assert not hasattr(coordinator, "advance_tx")


def test_coordinator_has_no_unverified_bootstrap_entrypoint(coordinator):
    assert not hasattr(coordinator, "bootstrap")


def test_initialize_rejects_unknown_existing_tables_and_wrong_version():
    from psycopg import sql

    schema = "wp_test_" + uuid4().hex
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            db.execute("CREATE TABLE state (unrelated TEXT)")
            with pytest.raises(ValueError, match="unidentified"):
                Coordinator(db).initialize()
            assert db.execute("SELECT to_regclass('continuity_schema_meta')").fetchone() == (None,)
            db.execute("DROP TABLE state")
            Coordinator(db).initialize()
            db.execute("UPDATE continuity_schema_meta SET schema_version=1")
            with pytest.raises(ValueError, match="unsupported"):
                Coordinator(db).initialize()
            db.execute("UPDATE continuity_schema_meta SET schema_version=2")
            db.execute("DROP TABLE revisions")
            with pytest.raises(ValueError, match="incomplete"):
                Coordinator(db).initialize()
        finally:
            db.execute("SET search_path TO public")
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_retry_invalidates_stale_lease_and_persists_page_cursor(coordinator):
    job, = coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    first = coordinator.claim("one", lease_seconds=10)
    coordinator.save_page(job, first.token, "one", cursor="cursor-1", missing=0)
    coordinator.db.execute("UPDATE backfill_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=%s", (job,))
    second = coordinator.claim("two", lease_seconds=10)
    assert second.id == job and second.token > first.token and second.cursor == "cursor-1"
    with pytest.raises(StaleLease):
        coordinator.save_page(job, first.token, "one", cursor="bad", missing=0)
    assert coordinator.db.execute("SELECT cursor FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("cursor-1",)


def test_rewind_invalidates_inflight_lease_without_clearing_fence(coordinator):
    job, = coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = coordinator.claim("one", lease_seconds=30)
    coordinator.invalidate_after_rewind("enwiki", 1900.0)
    with pytest.raises(StaleLease):
        coordinator.save_page(job, lease.token, "one", cursor="no", missing=0)
    assert coordinator.db.execute("SELECT tx,coverage_epoch FROM state WHERE wiki='enwiki'").fetchone() == (1860.0, 1)
    assert coordinator.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


@pytest.mark.parametrize("event_time,expected", [(1901.5, 1860.0), (1920.0, 1920.0), (1005.0, 1000.0)])
def test_rewind_floors_event_to_minute_without_crossing_scope(coordinator, event_time, expected):
    job, = coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = coordinator.claim("one", lease_seconds=30)
    epoch, generation = coordinator.db.execute("SELECT coverage_epoch,generation FROM state WHERE wiki='enwiki'").fetchone()
    coordinator.invalidate_after_rewind("enwiki", event_time)
    assert coordinator.db.execute("SELECT tx,coverage_epoch,generation FROM state WHERE wiki='enwiki'").fetchone() == (expected, epoch + 1, generation + 1)
    assert coordinator.db.execute("SELECT frontier FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (expected,)
    assert coordinator.db.execute("SELECT status FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("invalid",)
    with pytest.raises(StaleLease):
        coordinator.save_page(job, lease.token, "one", cursor="stale", missing=0)


@pytest.mark.parametrize("wiki,event_time", [("enwiki", float('nan')), ("enwiki", float('inf')),
    ("enwiki", 999.0), ("enwiki", 2000.0), ("enwiki", 2001.0), ("unknown", 1900.0),
    ("enwiki", True), ("enwiki", "1900")])
def test_rewind_invalid_inputs_leave_state_jobs_and_fence_unchanged(coordinator, wiki, event_time):
    coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    before = [coordinator.db.execute("SELECT * FROM " + table).fetchall()
              for table in ("state", "backfill_jobs", "reconciliation_fences")]
    with pytest.raises((ValueError, TypeError)):
        coordinator.invalidate_after_rewind(wiki, event_time)
    assert before == [coordinator.db.execute("SELECT * FROM " + table).fetchall()
                      for table in ("state", "backfill_jobs", "reconciliation_fences")]


def test_rewind_fence_failure_rolls_back_state_and_jobs(coordinator):
    coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    before = [coordinator.db.execute("SELECT * FROM " + table).fetchall()
              for table in ("state", "backfill_jobs", "reconciliation_fences")]
    coordinator.db.execute("""CREATE FUNCTION reject_fence_update() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'synthetic fence failure'; END $$""")
    coordinator.db.execute("CREATE TRIGGER reject_fence BEFORE INSERT OR UPDATE ON reconciliation_fences "
                           "FOR EACH ROW EXECUTE FUNCTION reject_fence_update()")
    with pytest.raises(psycopg.Error):
        coordinator.invalidate_after_rewind("enwiki", 1900.0)
    assert before == [coordinator.db.execute("SELECT * FROM " + table).fetchall()
                      for table in ("state", "backfill_jobs", "reconciliation_fences")]


def test_rewind_preserves_other_wiki_and_expands_existing_fence(coordinator):
    db = coordinator.db
    db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('viwiki',1000,2000)")
    coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    coordinator.create_batch("viwiki", [2150.0], overlap_seconds=300)
    db.execute("UPDATE reconciliation_fences SET query_start=900,query_end=2500 WHERE wiki='enwiki'")
    old_fence = db.execute("SELECT query_start,query_end,batch_id FROM reconciliation_fences WHERE wiki='enwiki'").fetchone()
    assert old_fence[2] is not None
    other_before = [db.execute("SELECT * FROM " + table + " WHERE wiki='viwiki'").fetchall()
                    for table in ("state", "backfill_jobs", "reconciliation_fences")]
    coordinator.invalidate_after_rewind("enwiki", 1920.0)
    assert db.execute("SELECT frontier,query_start,query_end,batch_id FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (1920.0, 900.0, 2500.0, None)
    assert other_before == [db.execute("SELECT * FROM " + table + " WHERE wiki='viwiki'").fetchall()
                            for table in ("state", "backfill_jobs", "reconciliation_fences")]


def test_batch_input_must_be_contiguous_and_cannot_override_active_fence(coordinator):
    with pytest.raises(ValueError):
        coordinator.create_batch("enwiki", [2150.0, 2100.0], overlap_seconds=300)
    coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    with pytest.raises(ValueError):
        coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)


def test_page_and_cursor_commit_together_and_validation_rolls_back(coordinator):
    job, = coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = coordinator.claim("one", lease_seconds=30)
    coordinator.save_page(job, lease.token, "one", cursor="page-1", observations=[(1, 2001.0, "edit")], missing=0)
    with pytest.raises(ValueError):
        coordinator.save_page(job, lease.token, "one", cursor="page-2",
                              observations=[(2, 2010.0, "edit"), (3, 2150.0, "new")], missing=0)
    assert coordinator.db.execute("SELECT cursor FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("page-1",)
    assert coordinator.db.execute("SELECT revision_id FROM backfill_observations WHERE job_id=%s", (job,)).fetchall() == [(1,)]


def test_source_conflict_is_durable_and_fence_remains(coordinator):
    job, = coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = coordinator.claim("one", lease_seconds=30)
    coordinator.save_page(job, lease.token, "one", cursor="page-1", observations=[(1, 2001.0, "edit")], missing=0)
    with pytest.raises(SourceConflict):
        coordinator.save_page(job, lease.token, "one", cursor=None, observations=[(1, 2002.0, "edit")], complete=True, missing=0)
    assert coordinator.db.execute("SELECT status FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("blocked",)
    assert coordinator.db.execute("SELECT count(*) FROM backfill_conflicts WHERE job_id=%s", (job,)).fetchone() == (1,)
    assert coordinator.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
    assert coordinator.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_same_revision_different_type_is_conflict(coordinator):
    job, = coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = coordinator.claim("one", lease_seconds=30)
    coordinator.save_page(job, lease.token, "one", cursor="page-1", observations=[(1, 2001.0, "edit")], missing=0)
    with pytest.raises(SourceConflict):
        coordinator.save_page(job, lease.token, "one", cursor=None, observations=[(1, 2001.0, "new")], complete=True, missing=0)


def test_expired_lease_cannot_save_even_before_another_claim(coordinator):
    job, = coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = coordinator.claim("one", lease_seconds=30)
    coordinator.db.execute("UPDATE backfill_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=%s", (job,))
    with pytest.raises(StaleLease):
        coordinator.save_page(job, lease.token, "one", cursor="late", missing=0)


def test_lease_expiring_while_waiting_for_state_lock_is_rejected(coordinator):
    from psycopg import sql

    job, = coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = coordinator.claim("one", lease_seconds=1)
    schema = coordinator.db.execute("SELECT current_schema()").fetchone()[0]
    result = []
    started = threading.Event()

    def save():
        with psycopg.connect(DSN, autocommit=True) as db:
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            started.set()
            try:
                Coordinator(db).save_page(job, lease.token, "one", cursor="late", missing=0)
            except Exception as exc:
                result.append(exc)

    with coordinator.db.transaction():
        coordinator.db.execute("SELECT wiki FROM state WHERE wiki='enwiki' FOR UPDATE")
        thread = threading.Thread(target=save)
        thread.start()
        assert started.wait(5)
        time.sleep(1.5)
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert len(result) == 1 and isinstance(result[0], StaleLease)
    assert coordinator.db.execute("SELECT cursor FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == (None,)


def test_complete_page_rejects_missing_or_unknown_revision_count(coordinator):
    job, = coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = coordinator.claim("one", lease_seconds=30)
    for missing in (None, False):
        with pytest.raises(ValueError):
            coordinator.save_page(job, lease.token, "one", cursor=None, complete=True, missing=missing)
    coordinator.save_page(job, lease.token, "one", cursor=None, complete=True, missing=0)
    assert coordinator.db.execute("SELECT status FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("complete",)


def test_missing_revision_on_intermediate_page_blocks_and_persists_fence(coordinator):
    job, = coordinator.create_batch("enwiki", [2150.0], overlap_seconds=300)
    lease = coordinator.claim("one", lease_seconds=30)
    with pytest.raises(SourceIncomplete):
        coordinator.save_page(job, lease.token, "one", cursor="more", missing=1)
    assert coordinator.db.execute("SELECT status FROM backfill_jobs WHERE id=%s", (job,)).fetchone() == ("blocked",)
    assert coordinator.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
