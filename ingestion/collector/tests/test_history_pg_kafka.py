"""No Kafka offset or canonical writes without source-record completeness proof."""

import os
from uuid import uuid4

import pytest

from ingestion.collector.app import history_pg_kafka
from ingestion.collector.app.history_pg_jobs import Coordinator
from ingestion.collector.app.history_pg_kafka import KafkaWriter, UnsafeKafkaBatch

psycopg = pytest.importorskip("psycopg")
DSN = os.environ.get("WIKIPULSE_TEST_PG_DSN")


@pytest.fixture
def db_context():
    from psycopg import sql

    if not DSN:
        pytest.skip("isolated PostgreSQL DSN not configured")
    schema = "wp_kafka_" + uuid4().hex
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            Coordinator(db).initialize()
            db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('enwiki',1000,2000),('viwiki',1000,2000)")
            yield db
        finally:
            db.execute("SET search_path TO public")
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def row(revision, stamp, page=None):
    return {"wiki": "enwiki", "revision_id": revision, "event_time": stamp, "page_id": page}


@pytest.mark.parametrize("rows,end", [
    ([row(1, 2100.0)], 3),  # Three offsets are not proof all three records were observed.
    ([], 3),                 # A filtered empty result is not a completeness proof either.
    ([], 0),
    ([row(1, 2100.0), row(2, 2101.0), row(3, 2102.0)], 3),
    ([{"untrusted": "invalid"}], 1),
])
def test_public_writer_never_changes_any_canonical_state_without_record_proof(db_context, rows, end):
    db = db_context
    db.execute("INSERT INTO offsets VALUES('enwiki','aws','raw',0,0)")
    db.execute("INSERT INTO revisions VALUES('enwiki',99,1800.0,NULL,1)")
    db.execute("INSERT INTO minutes VALUES('enwiki',1800,1)")
    db.execute("INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end,batch_id) "
               "VALUES('enwiki',2000,1700,2150,'existing')")
    tables = ("state", "offsets", "revisions", "minutes", "conflicts", "corrections",
              "reconciliation_fences", "backfill_jobs", "backfill_observations", "backfill_conflicts")
    before = {table: db.execute(f"SELECT * FROM {table}").fetchall() for table in tables}
    with pytest.raises(UnsafeKafkaBatch, match="record proof"):
        KafkaWriter(db).apply("enwiki", rows, cluster_id="aws", topic="raw",
                              partition=0, start_offset=0, end_offset=end)
    assert {table: db.execute(f"SELECT * FROM {table}").fetchall() for table in tables} == before


def test_public_writer_fails_before_reading_database_or_iterating_input():
    class NoDb:
        def __getattribute__(self, name): pytest.fail("database access")

    class NoRows:
        def __iter__(self): pytest.fail("untrusted input iteration")

    with pytest.raises(UnsafeKafkaBatch, match="record proof"):
        KafkaWriter(NoDb()).apply("enwiki", NoRows(), cluster_id="aws", topic="raw",
                                  partition=0, start_offset=0, end_offset=3)


def test_legacy_unsafe_mutation_path_is_not_callable():
    assert not hasattr(KafkaWriter, "_rewind_and_fence")
    assert not hasattr(history_pg_kafka, "_stamp")
