"""Synthetic-only identity/quarantine prototype; no active checkpoints."""
import base64
import os
import threading
from uuid import uuid4

import pytest

from ingestion.collector.app.history_pg_kafka_identity_lab import (
    KafkaIdentityLab,
    LabError,
    LegacyOffset,
    legacy_rows_digest,
)

psycopg = pytest.importorskip("psycopg")
DSN = os.environ.get("WIKIPULSE_TEST_PG_DSN")


def kafka_id(byte):
    return base64.urlsafe_b64encode(bytes([byte]) * 16).rstrip(b"=").decode()


@pytest.fixture
def lab():
    from psycopg import sql
    if not DSN:
        pytest.skip("isolated PostgreSQL DSN not configured")
    schema = "wp_kafka_lab_" + uuid4().hex
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            store = KafkaIdentityLab(db)
            store.initialize()
            yield store, schema
        finally:
            db.execute("SET search_path TO public")
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def rows():
    return [LegacyOffset("enwiki", None, "raw", 0, 10),
            LegacyOffset("enwiki", "legacy-claimed-id", "raw", 1, 20)]


def test_quarantine_copies_exact_rows_and_never_seeds_checkpoint(lab):
    store, _ = lab
    records = rows()
    batch_id = str(uuid4())
    result = store.quarantine_legacy(batch_id, "enwiki", records,
                                     expected_count=2, expected_sha256=legacy_rows_digest(records))
    assert result.count == 2 and result.identity_status == "unknown"
    assert not result.seed_allowed and not result.cutover_allowed
    assert store.db.execute("SELECT wiki,legacy_cluster_id,topic,partition,next_offset,identity_status "
                            "FROM lab_quarantine_offsets ORDER BY partition").fetchall() == [
        ("enwiki", None, "raw", 0, 10, "unknown"),
        ("enwiki", "legacy-claimed-id", "raw", 1, 20, "unknown")]
    assert store.db.execute("SELECT to_regclass('offsets')").fetchone() == (None,)
    assert not hasattr(store, "seed") and not hasattr(store, "activate")


@pytest.mark.parametrize("bad", ["hash", "count", "duplicate", "bad_offset", "wrong_wiki"])
def test_quarantine_failure_is_atomic_and_does_not_create_active_checkpoint(lab, bad):
    store, _ = lab
    records = rows()
    expected_count, digest = len(records), legacy_rows_digest(records)
    if bad == "hash":
        digest = "0" * 64
    elif bad == "count":
        expected_count += 1
    elif bad == "duplicate":
        records.append(records[0])
    elif bad == "bad_offset":
        records[0] = LegacyOffset("enwiki", None, "raw", 0, -1)
    else:
        records[0] = LegacyOffset("viwiki", None, "raw", 0, 10)
    with pytest.raises(LabError):
        store.quarantine_legacy(str(uuid4()), "enwiki", records, expected_count=expected_count,
                                expected_sha256=digest)
    assert store.db.execute("SELECT count(*) FROM lab_quarantines").fetchone() == (0,)
    assert store.db.execute("SELECT count(*) FROM lab_quarantine_offsets").fetchone() == (0,)
    assert store.db.execute("SELECT to_regclass('offsets')").fetchone() == (None,)


def test_tampered_copy_hash_rolls_back_quarantine_transaction(lab):
    store, _ = lab
    store.db.execute("""CREATE FUNCTION distort_quarantine() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN NEW.next_offset=NEW.next_offset+1; RETURN NEW; END $$""")
    store.db.execute("CREATE TRIGGER distort BEFORE INSERT ON lab_quarantine_offsets "
                     "FOR EACH ROW EXECUTE FUNCTION distort_quarantine()")
    records = rows()
    with pytest.raises(LabError, match="verification"):
        store.quarantine_legacy(str(uuid4()), "enwiki", records, expected_count=2,
                                expected_sha256=legacy_rows_digest(records))
    assert store.db.execute("SELECT count(*) FROM lab_quarantines").fetchone() == (0,)
    assert store.db.execute("SELECT count(*) FROM lab_quarantine_offsets").fetchone() == (0,)


def test_pin_is_separate_and_never_infers_a_checkpoint(lab):
    store, _ = lab
    records = rows()
    store.quarantine_legacy(str(uuid4()), "enwiki", records, expected_count=2,
                            expected_sha256=legacy_rows_digest(records))
    env = str(uuid4())
    result = store.pin_identity("enwiki", env, kafka_id(1), kafka_id(2), "raw", (0, 1, 2))
    assert not result.broker_identity_verified and not result.seed_allowed and not result.cutover_allowed
    store.pin_identity("viwiki", env, kafka_id(1), kafka_id(2), "raw", (0, 1, 2))
    store.pin_identity("enwiki", env, kafka_id(1), kafka_id(2), "raw", (0, 1, 2))
    assert store.db.execute("SELECT count(*) FROM lab_wiki_pins").fetchone() == (2,)
    assert store.db.execute("SELECT count(*) FROM lab_topic_partitions").fetchone() == (3,)
    assert store.db.execute("SELECT legacy_cluster_id,identity_status FROM lab_quarantine_offsets ORDER BY partition").fetchall() == [
        (None, "unknown"), ("legacy-claimed-id", "unknown")]
    assert store.db.execute("SELECT to_regclass('offsets')").fetchone() == (None,)


def test_duplicate_cluster_id_across_distinct_environments_is_blocked(lab):
    store, _ = lab
    store.pin_identity("enwiki", str(uuid4()), kafka_id(1), kafka_id(2), "raw", (0, 1, 2))
    with pytest.raises(LabError, match="duplicate cluster"):
        store.pin_identity("viwiki", str(uuid4()), kafka_id(1), kafka_id(3), "raw", (0, 1, 2))
    assert store.db.execute("SELECT count(*) FROM lab_environments").fetchone() == (1,)
    assert store.db.execute("SELECT count(*) FROM lab_wiki_pins").fetchone() == (1,)


def test_duplicate_topic_id_across_distinct_environments_rolls_back(lab):
    store, _ = lab
    store.pin_identity("enwiki", str(uuid4()), kafka_id(1), kafka_id(2), "raw", (0,))
    with pytest.raises(LabError, match="topic identity mismatch"):
        store.pin_identity("viwiki", str(uuid4()), kafka_id(3), kafka_id(2), "raw", (0,))
    assert store.db.execute("SELECT count(*) FROM lab_environments").fetchone() == (1,)
    assert store.db.execute("SELECT count(*) FROM lab_topics").fetchone() == (1,)
    assert store.db.execute("SELECT count(*) FROM lab_wiki_pins").fetchone() == (1,)


@pytest.mark.parametrize("hostaddr", ["192.0.2.1", "", None])
def test_lab_rejects_mismatched_or_missing_hostaddr_before_query(hostaddr):
    from types import SimpleNamespace
    class NoDb:
        autocommit = True
        info = SimpleNamespace(host="127.0.0.1", hostaddr=hostaddr, port=25433, dbname="wikipulse_test")
        def execute(self, *args, **kwargs): pytest.fail("unexpected database query")
    with pytest.raises(LabError, match="isolated local"):
        KafkaIdentityLab(NoDb()).initialize()


def test_lab_rejects_nonlocal_endpoint_before_any_database_query():
    from types import SimpleNamespace
    class NoDb:
        autocommit = True
        info = SimpleNamespace(host="remote.example", port=25433, dbname="wikipulse_test")
        def execute(self, *args, **kwargs): pytest.fail("unexpected database query")
    with pytest.raises(LabError, match="isolated local"):
        KafkaIdentityLab(NoDb()).initialize()


@pytest.mark.parametrize("changed", ["cluster", "topic_id", "topic_name", "partitions"])
def test_pin_identity_change_is_rejected_without_mutation(lab, changed):
    store, _ = lab
    env = str(uuid4())
    store.pin_identity("enwiki", env, kafka_id(1), kafka_id(2), "raw", (0, 1, 2))
    args = {"cluster_id": kafka_id(1), "topic_id": kafka_id(2), "topic_name": "raw", "partitions": (0, 1, 2)}
    args[changed] = {"cluster": kafka_id(3), "topic_id": kafka_id(3), "topic_name": "other",
                     "partitions": (0, 1)}[changed]
    if changed == "cluster":
        args["cluster_id"] = args.pop("cluster")
    before = store.db.execute("SELECT * FROM lab_wiki_pins").fetchall()
    with pytest.raises(LabError):
        store.pin_identity("enwiki", env, **args)
    assert store.db.execute("SELECT * FROM lab_wiki_pins").fetchall() == before
    assert store.db.execute("SELECT count(*) FROM lab_topic_partitions").fetchone() == (3,)


@pytest.mark.parametrize("field,value", [
    ("environment_id", "00000000-0000-0000-0000-000000000000"),
    ("environment_id", "not-a-uuid"),
    ("cluster_id", "A" * 21 + "B"),
    ("topic_id", "A" * 22),
    ("topic_name", ""),
    ("partitions", (0, 1, 1)),
    ("partitions", (0, True, 2)),
    ("partitions", ()),
])
def test_invalid_pin_metadata_is_rejected(lab, field, value):
    store, _ = lab
    args = {"environment_id": str(uuid4()), "cluster_id": kafka_id(1), "topic_id": kafka_id(2),
            "topic_name": "raw", "partitions": (0, 1, 2)}
    args[field] = value
    with pytest.raises(LabError):
        store.pin_identity("enwiki", **args)
    assert store.db.execute("SELECT count(*) FROM lab_environments").fetchone() == (0,)


def test_concurrent_topic_recreation_cannot_both_pin(lab):
    from psycopg import sql
    store, schema = lab
    env, barrier, outcomes = str(uuid4()), threading.Barrier(2), []

    def pin(topic_id):
        with psycopg.connect(DSN, autocommit=True) as db:
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            barrier.wait(timeout=5)
            try:
                KafkaIdentityLab(db).pin_identity("enwiki", env, kafka_id(1), topic_id, "raw", (0, 1, 2))
                outcomes.append("ok")
            except LabError:
                outcomes.append("blocked")

    threads = [threading.Thread(target=pin, args=(kafka_id(i),)) for i in (2, 3)]
    for thread in threads: thread.start()
    for thread in threads: thread.join(timeout=10)
    assert all(not thread.is_alive() for thread in threads)
    assert sorted(outcomes) == ["blocked", "ok"]
    assert store.db.execute("SELECT count(*) FROM lab_topics").fetchone() == (1,)


def test_concurrent_duplicate_cluster_ids_cannot_both_pin(lab):
    from psycopg import sql
    store, schema = lab
    barrier, outcomes = threading.Barrier(2), []

    def pin(topic_id):
        with psycopg.connect(DSN, autocommit=True) as db:
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            barrier.wait(timeout=5)
            try:
                KafkaIdentityLab(db).pin_identity("enwiki", str(uuid4()), kafka_id(1), topic_id, "raw", (0,))
                outcomes.append("ok")
            except LabError:
                outcomes.append("blocked")

    threads = [threading.Thread(target=pin, args=(kafka_id(i),)) for i in (2, 3)]
    for thread in threads: thread.start()
    for thread in threads: thread.join(timeout=10)
    assert all(not thread.is_alive() for thread in threads)
    assert sorted(outcomes) == ["blocked", "ok"]
    assert store.db.execute("SELECT count(*) FROM lab_environments").fetchone() == (1,)


def test_concurrent_duplicate_topic_id_across_environments_rolls_back_loser(lab):
    from psycopg import sql
    store, schema = lab
    barrier, outcomes = threading.Barrier(2), []
    environments = [str(uuid4()), str(uuid4())]

    def pin(index):
        with psycopg.connect(DSN, autocommit=True) as db:
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            barrier.wait(timeout=5)
            try:
                KafkaIdentityLab(db).pin_identity("enwiki", environments[index], kafka_id(index + 1),
                                                 kafka_id(8), "raw", (0, 1))
                outcomes.append((index, "ok"))
            except LabError as exc:
                outcomes.append((index, str(exc)))

    threads = [threading.Thread(target=pin, args=(i,)) for i in range(2)]
    for thread in threads: thread.start()
    for thread in threads: thread.join(timeout=10)
    assert all(not thread.is_alive() for thread in threads)
    assert sorted(status for _, status in outcomes) == ["ok", "topic identity mismatch"]
    winner = environments[next(index for index, status in outcomes if status == "ok")]
    for table, expected in (("lab_environments", 1), ("lab_topics", 1),
                            ("lab_topic_partitions", 2), ("lab_wiki_pins", 1)):
        query = sql.SQL("SELECT environment_id::text FROM {} ").format(sql.Identifier(table))
        assert store.db.execute(query).fetchall() == [(winner,)] * expected
