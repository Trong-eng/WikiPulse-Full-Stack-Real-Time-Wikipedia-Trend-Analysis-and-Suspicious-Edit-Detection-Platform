"""Offline migration integration tests against isolated PostgreSQL."""

import os
import threading
import time
from contextlib import contextmanager
from uuid import uuid4

import pytest

from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_pg_jobs import Coordinator
from ingestion.collector.app.history_pg_migration import TABLES, migrate_sqlite

psycopg = pytest.importorskip("psycopg")
DSN = os.environ.get("WIKIPULSE_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="isolated PostgreSQL DSN not configured")


@pytest.fixture
def db():
    from psycopg import sql

    schema = "wp_test_" + uuid4().hex
    with psycopg.connect(DSN, autocommit=True) as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        Coordinator(connection).initialize()
        yield connection
        connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def make_source(path):
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", "2026-11-01T00:00:00Z", "2026-11-01T01:00:00.123456Z", [
            {"revision_id": 1, "event_time": "2026-11-01T00:30:00.123456Z", "page_id": 7}])
        store.observe("enwiki", [{"revision_id": 2, "event_time": "2026-11-01T01:01:00Z"}], "sse")
        store.db.execute("INSERT INTO offsets VALUES('raw',0,15)")
        store.db.commit()


def test_migration_preserves_canonical_and_forces_fence(db, tmp_path):
    source = tmp_path / "source.sqlite"
    make_source(source)
    result = migrate_sqlite(source, db, wiki="enwiki", source_cluster="local-test")
    assert result["revisions"]["count"] == 2
    assert all(len(value["sha256"]) == 64 for value in result.values())
    assert db.execute("SELECT revision_id,page_id,sources FROM revisions ORDER BY revision_id").fetchall() == [
        (1, 7, 1), (2, None, 4)]
    assert db.execute("SELECT wiki,cluster_id,topic,partition,next_offset FROM offsets").fetchone() == (
        "enwiki", "local-test", "raw", 0, 15)
    assert db.execute("SELECT COUNT(*) FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (1,)
    with ContinuityStore(source, readonly=True) as original:
        assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone()[0] == original.frontier("enwiki")[1].timestamp()


def test_wrong_wiki_and_existing_destination_fail_without_mutation(db, tmp_path):
    source = tmp_path / "source.sqlite"
    make_source(source)
    with pytest.raises(ValueError):
        migrate_sqlite(source, db, wiki="viwiki", source_cluster="local-test")
    assert db.execute("SELECT COUNT(*) FROM state").fetchone() == (0,)
    migrate_sqlite(source, db, wiki="enwiki", source_cluster="local-test")
    with pytest.raises(ValueError):
        migrate_sqlite(source, db, wiki="enwiki", source_cluster="local-test")


def test_existing_fence_is_preserved(db, tmp_path):
    source = tmp_path / "source.sqlite"
    make_source(source)
    with ContinuityStore(source) as store:
        store.begin_reconciliation("enwiki", frontier="2026-11-01T01:00:00.123456Z",
                                   query_start="2026-11-01T00:55:00Z", query_end="2026-11-01T01:05:00Z")
        expected = store.db.execute("SELECT * FROM reconciliation_fences").fetchone()
    migrate_sqlite(source, db, wiki="enwiki", source_cluster="local-test")
    assert db.execute("SELECT wiki,frontier,query_start,query_end FROM reconciliation_fences").fetchone() == expected


def test_active_wal_is_included_in_consistent_backup(db, tmp_path):
    source = tmp_path / "source.sqlite"
    make_source(source)
    with ContinuityStore(source) as writer:
        writer.observe("enwiki", [{"revision_id": 99, "event_time": "2026-11-01T01:02:00Z"}], "sse")
        migrate_sqlite(source, db, wiki="enwiki", source_cluster="local-test")
        assert db.execute("SELECT revision_id FROM revisions WHERE revision_id=99").fetchone() == (99,)


def test_verification_failure_rolls_back_entire_import(db, tmp_path):
    source = tmp_path / "source.sqlite"
    make_source(source)
    db.execute("""CREATE FUNCTION distort_revision() RETURNS trigger LANGUAGE plpgsql AS $$
               BEGIN NEW.page_id=999; RETURN NEW; END $$""")
    db.execute("CREATE TRIGGER distort BEFORE INSERT ON revisions FOR EACH ROW EXECUTE FUNCTION distort_revision()")
    with pytest.raises(ValueError, match="verification"):
        migrate_sqlite(source, db, wiki="enwiki", source_cluster="local-test")
    assert db.execute("SELECT COUNT(*) FROM state").fetchone() == (0,)
    assert db.execute("SELECT COUNT(*) FROM revisions").fetchone() == (0,)
    assert db.execute("SELECT COUNT(*) FROM reconciliation_fences").fetchone() == (0,)


def test_invalid_destination_identity_cannot_import_or_recreate_it(db, tmp_path):
    source = tmp_path / "source.sqlite"
    make_source(source)
    db.execute("UPDATE continuity_schema_meta SET schema_version=99")
    with pytest.raises(ValueError, match="identity"):
        migrate_sqlite(source, db, wiki="enwiki", source_cluster="local-test")
    assert db.execute("SELECT COUNT(*) FROM state").fetchone() == (0,)
    assert db.execute("SELECT schema_version FROM continuity_schema_meta").fetchone() == (99,)


def test_killed_copy_rolls_back_and_can_retry(db, tmp_path):
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict

    # Termination must never target a non-disposable or remote database.
    params = conninfo_to_dict(DSN)
    assert (params.get("host"), params.get("port"), params.get("dbname")) == (
        "127.0.0.1", "25433", "wikipulse_test")
    source = tmp_path / "source.sqlite"
    make_source(source)
    schema = db.execute("SELECT current_schema()").fetchone()[0]
    assert schema.startswith("wp_test_")
    lock_key = int(uuid4().hex[:7], 16) + 1000000000
    worker_name = "wp_migration_fault_" + uuid4().hex
    db.execute(sql.SQL("""CREATE FUNCTION delay_copy() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock({}); RETURN NEW; END $$""").format(sql.Literal(lock_key)))
    db.execute("CREATE TRIGGER delay BEFORE INSERT ON revisions FOR EACH ROW EXECUTE FUNCTION delay_copy()")
    db.execute("SELECT pg_advisory_lock(%s)", (lock_key,))
    worker_pid = []
    failures = []
    started = threading.Event()

    def run_import():
        try:
            with psycopg.connect(DSN, autocommit=True, application_name=worker_name) as worker:
                worker.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
                worker_pid.append(worker.execute("SELECT pg_backend_pid()").fetchone()[0])
                started.set()
                migrate_sqlite(source, worker, wiki="enwiki", source_cluster="local-test")
        except Exception as exc:
            failures.append(exc)

    thread = threading.Thread(target=run_import)
    thread.start()
    try:
        assert started.wait(10)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            state = db.execute("""SELECT wait_event FROM pg_stat_activity
                WHERE pid=%s AND application_name=%s AND datname=current_database()
                AND usename=current_user AND backend_type='client backend'""",
                               (worker_pid[0], worker_name)).fetchone()
            if state == ("advisory",):
                break
            if not thread.is_alive():
                pytest.fail(f"worker exited before fault point: {failures!r}")
            time.sleep(0.05)
        else:
            pytest.fail("worker did not reach advisory-lock fault point")
        # The worker has copied state in its uncommitted transaction; no other
        # connection may observe it before the transaction finishes.
        assert db.execute("SELECT count(*) FROM state").fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM revisions").fetchone() == (0,)
        terminated = db.execute("""SELECT pg_terminate_backend(pid) FROM pg_stat_activity
            WHERE pid=%s AND application_name=%s AND datname=current_database()
            AND usename=current_user AND backend_type='client backend' AND wait_event='advisory'""",
                                (worker_pid[0], worker_name)).fetchone()
        assert terminated == (True,)
        thread.join(10)
        assert not thread.is_alive() and len(failures) == 1
        assert isinstance(failures[0], psycopg.Error)
    finally:
        db.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
        thread.join(10)
    for table in TABLES:
        assert db.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))).fetchone() == (0,)
    db.execute("DROP TRIGGER delay ON revisions")
    migrate_sqlite(source, db, wiki="enwiki", source_cluster="local-test")
    assert db.execute("SELECT count(*) FROM revisions").fetchone() == (2,)
    assert db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
    with ContinuityStore(source, readonly=True) as original:
        assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone()[0] == original.frontier("enwiki")[1].timestamp()


def test_simulated_disk_full_rolls_back_and_retry_succeeds(db, tmp_path):
    source = tmp_path / "source.sqlite"
    make_source(source)
    db.execute("""CREATE FUNCTION disk_full() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION USING ERRCODE='53100', MESSAGE='synthetic disk full'; END $$""")
    db.execute("CREATE TRIGGER disk_full BEFORE INSERT ON revisions FOR EACH ROW EXECUTE FUNCTION disk_full()")
    with pytest.raises(psycopg.errors.DiskFull):
        migrate_sqlite(source, db, wiki="enwiki", source_cluster="local-test")
    for table in TABLES:
        assert db.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)
    db.execute("DROP TRIGGER disk_full ON revisions")
    migrate_sqlite(source, db, wiki="enwiki", source_cluster="local-test")
    assert db.execute("SELECT count(*) FROM revisions").fetchone() == (2,)
    assert db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
    with ContinuityStore(source, readonly=True) as original:
        assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone()[0] == original.frontier("enwiki")[1].timestamp()


def test_lost_response_after_commit_does_not_duplicate_on_retry(db, tmp_path):
    source = tmp_path / "source.sqlite"
    make_source(source)

    class LostReply:
        def __getattr__(self, name):
            return getattr(db, name)

        @contextmanager
        def transaction(self):
            with db.transaction():
                yield
            raise ConnectionError("synthetic lost reply after commit")

    with pytest.raises(ConnectionError, match="after commit"):
        migrate_sqlite(source, LostReply(), wiki="enwiki", source_cluster="local-test")
    before = db.execute("SELECT tx,generation FROM state WHERE wiki='enwiki'").fetchone()
    with ContinuityStore(source, readonly=True) as original:
        assert before[0] == original.frontier("enwiki")[1].timestamp()
    with pytest.raises(ValueError, match="not empty"):
        migrate_sqlite(source, db, wiki="enwiki", source_cluster="local-test")
    assert db.execute("SELECT tx,generation FROM state WHERE wiki='enwiki'").fetchone() == before
    assert db.execute("SELECT count(*) FROM revisions").fetchone() == (2,)
    assert db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
