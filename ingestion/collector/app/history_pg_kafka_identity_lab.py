"""Disposable PostgreSQL experiment for quarantine and caller-supplied identity.

This module is restricted to a named local test database and fresh lab schemas.
It has no Kafka access, no active checkpoint, no seed path and no cutover path.
Caller metadata and hashes are not broker identity or source provenance proof.
"""

from dataclasses import dataclass, field
import hashlib
import re
from uuid import UUID

from ingestion.collector.app.history_handover_guard import _kafka_id, _partition_ids, _topic_name
from ingestion.collector.app.history_pg_migration import _add

MAX_LEGACY_ROWS = 10000


class LabError(ValueError):
    """Synthetic experiment failed closed."""


@dataclass(frozen=True)
class LegacyOffset:
    wiki: str
    legacy_cluster_id: str | None
    topic: str
    partition: int
    next_offset: int


@dataclass(frozen=True)
class QuarantineResult:
    count: int
    sha256: str
    identity_status: str = field(default="unknown", init=False)
    seed_allowed: bool = field(default=False, init=False)
    cutover_allowed: bool = field(default=False, init=False)


@dataclass(frozen=True)
class PinResult:
    partition_count: int
    broker_identity_verified: bool = field(default=False, init=False)
    seed_allowed: bool = field(default=False, init=False)
    cutover_allowed: bool = field(default=False, init=False)


def _uuid(value):
    if type(value) is not str:
        raise LabError("invalid UUID")
    try:
        parsed = UUID(value)
    except (ValueError, AttributeError):
        raise LabError("invalid UUID") from None
    if parsed.int == 0 or str(parsed) != value:
        raise LabError("invalid UUID")
    return value


def _validated_rows(wiki, rows):
    if type(wiki) is not str or wiki not in {"enwiki", "viwiki"} or type(rows) not in (tuple, list) or len(rows) > MAX_LEGACY_ROWS:
        raise LabError("invalid quarantine input")
    captured, seen = [], set()
    for item in rows:
        if (not isinstance(item, LegacyOffset) or item.wiki != wiki
                or (item.legacy_cluster_id is not None
                    and (not isinstance(item.legacy_cluster_id, str)
                         or not re.fullmatch(r"[\x21-\x7e]{1,128}", item.legacy_cluster_id)))
                or not _topic_name(item.topic) or type(item.partition) is not int
                or not 0 <= item.partition < 2**31 or type(item.next_offset) is not int
                or not 0 <= item.next_offset < 2**63):
            raise LabError("invalid legacy offset")
        record = (item.wiki, item.legacy_cluster_id, item.topic, item.partition, item.next_offset)
        key = record[:-1]
        if key in seen:
            raise LabError("duplicate legacy offset")
        seen.add(key)
        captured.append(record)
    return sorted(captured, key=lambda r: (r[0], r[1] is not None, r[1] or "", r[2], r[3]))


def _digest(rows):
    digest = hashlib.sha256()
    for row in rows:
        _add(digest, row)
    return digest.hexdigest()


def legacy_rows_digest(rows):
    """Hash synthetic rows in canonical order; this does not authenticate source."""
    if type(rows) not in (tuple, list):
        raise LabError("invalid quarantine input")
    if not rows:
        return _digest(())
    if not isinstance(rows[0], LegacyOffset):
        raise LabError("invalid legacy offset")
    return _digest(_validated_rows(rows[0].wiki, rows))


class KafkaIdentityLab:
    """Never use outside a dedicated disposable local PostgreSQL experiment."""

    def __init__(self, db):
        self.db = db

    def _guard(self, *, initialized=True):
        if (not self.db.autocommit or self.db.info.host != "127.0.0.1"
                or getattr(self.db.info, "hostaddr", None) != "127.0.0.1" or self.db.info.port != 25433
                or self.db.info.dbname != "wikipulse_test"):
            raise LabError("requires isolated local test database")
        database, schema = self.db.execute("SELECT current_database(),current_schema()").fetchone()
        if database != "wikipulse_test" or not isinstance(schema, str) or not re.fullmatch(r"wp_kafka_lab_[0-9a-f]{32}", schema):
            raise LabError("requires isolated lab schema")
        if initialized and self.db.execute("SELECT application,schema_version FROM lab_meta").fetchall() != [
                ("wikipulse-kafka-lab", 1)]:
            raise LabError("unsupported lab schema")

    def initialize(self):
        self._guard(initialized=False)
        with self.db.transaction():
            existing = self.db.execute("""SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=current_schema() AND c.relkind IN ('r','p','v','m','S')""").fetchone()[0]
            if existing:
                raise LabError("lab schema must be empty")
            self.db.execute("CREATE TABLE lab_meta(application TEXT NOT NULL,schema_version INTEGER NOT NULL)")
            self.db.execute("INSERT INTO lab_meta VALUES('wikipulse-kafka-lab',1)")
            self.db.execute("""CREATE TABLE lab_quarantines (
                batch_id UUID PRIMARY KEY,wiki TEXT NOT NULL,source_count INTEGER NOT NULL,source_sha256 TEXT NOT NULL,
                identity_status TEXT NOT NULL CHECK(identity_status='unknown'))""")
            self.db.execute("""CREATE TABLE lab_quarantine_offsets (
                batch_id UUID NOT NULL REFERENCES lab_quarantines(batch_id),
                wiki TEXT NOT NULL,legacy_cluster_id TEXT,topic TEXT NOT NULL,partition INTEGER NOT NULL,
                next_offset BIGINT NOT NULL,identity_status TEXT NOT NULL CHECK(identity_status='unknown'),
                UNIQUE NULLS NOT DISTINCT(batch_id,wiki,legacy_cluster_id,topic,partition))""")
            self.db.execute("CREATE TABLE lab_environments(environment_id UUID PRIMARY KEY,cluster_id TEXT NOT NULL UNIQUE)")
            self.db.execute("""CREATE TABLE lab_topics(environment_id UUID NOT NULL REFERENCES lab_environments(environment_id),
                topic_name TEXT NOT NULL,topic_id TEXT NOT NULL,PRIMARY KEY(environment_id,topic_name),
                UNIQUE(topic_id))""")
            self.db.execute("""CREATE TABLE lab_topic_partitions(environment_id UUID NOT NULL,topic_name TEXT NOT NULL,
                partition INTEGER NOT NULL,PRIMARY KEY(environment_id,topic_name,partition),
                FOREIGN KEY(environment_id,topic_name) REFERENCES lab_topics(environment_id,topic_name))""")
            self.db.execute("""CREATE TABLE lab_wiki_pins(wiki TEXT NOT NULL,environment_id UUID NOT NULL,topic_name TEXT NOT NULL,
                PRIMARY KEY(wiki,environment_id),
                FOREIGN KEY(environment_id,topic_name) REFERENCES lab_topics(environment_id,topic_name))""")

    def quarantine_legacy(self, batch_id, wiki, rows, *, expected_count, expected_sha256):
        self._guard()
        batch_id = _uuid(batch_id)
        captured = _validated_rows(wiki, rows)
        if (type(expected_count) is not int or expected_count != len(captured)
                or not isinstance(expected_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", expected_sha256)
                or _digest(captured) != expected_sha256):
            raise LabError("quarantine source verification failed")
        with self.db.transaction():
            self.db.execute("SET LOCAL lock_timeout = '5s'")
            self.db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", ("lab-quarantine:" + batch_id,))
            if self.db.execute("SELECT 1 FROM lab_quarantines WHERE batch_id=%s", (batch_id,)).fetchone():
                raise LabError("quarantine batch already exists")
            self.db.execute("INSERT INTO lab_quarantines VALUES(%s,%s,%s,%s,'unknown')",
                            (batch_id, wiki, expected_count, expected_sha256))
            with self.db.cursor().copy("""COPY lab_quarantine_offsets
                (batch_id,wiki,legacy_cluster_id,topic,partition,next_offset,identity_status) FROM STDIN""") as copy:
                for row in captured:
                    copy.write_row((batch_id, *row, "unknown"))
            loaded = self.db.execute("""SELECT wiki,legacy_cluster_id,topic,partition,next_offset
                FROM lab_quarantine_offsets WHERE batch_id=%s
                ORDER BY wiki COLLATE "C",legacy_cluster_id COLLATE "C" NULLS FIRST,topic COLLATE "C",partition""",
                                     (batch_id,)).fetchall()
            if len(loaded) != expected_count or _digest(loaded) != expected_sha256:
                raise LabError("quarantine verification failed")
        return QuarantineResult(expected_count, expected_sha256)

    def pin_identity(self, wiki, environment_id, cluster_id, topic_id, topic_name, partitions):
        self._guard()
        environment_id = _uuid(environment_id)
        partition_set = _partition_ids(partitions)
        if (type(wiki) is not str or wiki not in {"enwiki", "viwiki"} or not _kafka_id(cluster_id) or not _kafka_id(topic_id)
                or not _topic_name(topic_name) or partition_set is None):
            raise LabError("invalid identity metadata")
        with self.db.transaction():
            self.db.execute("SET LOCAL lock_timeout = '5s'")
            self.db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", ("lab-pin-global",))
            if self.db.execute("SELECT 1 FROM lab_environments WHERE cluster_id=%s AND environment_id<>%s",
                               (cluster_id, environment_id)).fetchone():
                raise LabError("duplicate cluster identifier")
            self.db.execute("INSERT INTO lab_environments VALUES(%s,%s) ON CONFLICT DO NOTHING",
                            (environment_id, cluster_id))
            environment = self.db.execute("SELECT cluster_id FROM lab_environments WHERE environment_id=%s FOR UPDATE",
                                          (environment_id,)).fetchone()
            if not environment or environment[0] != cluster_id:
                raise LabError("environment identity mismatch")
            wiki_pin = self.db.execute("SELECT topic_name FROM lab_wiki_pins WHERE wiki=%s AND environment_id=%s",
                                       (wiki, environment_id)).fetchone()
            if wiki_pin and wiki_pin[0] != topic_name:
                raise LabError("wiki topic mismatch")
            existing = self.db.execute("SELECT topic_id FROM lab_topics WHERE environment_id=%s AND topic_name=%s",
                                       (environment_id, topic_name)).fetchone()
            if existing:
                if existing[0] != topic_id:
                    raise LabError("topic identity mismatch")
                stored = self.db.execute("SELECT partition FROM lab_topic_partitions "
                                         "WHERE environment_id=%s AND topic_name=%s",
                                         (environment_id, topic_name)).fetchall()
                if frozenset(row[0] for row in stored) != partition_set:
                    raise LabError("topic partition mismatch")
            else:
                if self.db.execute("SELECT 1 FROM lab_topics WHERE topic_id=%s", (topic_id,)).fetchone():
                    raise LabError("topic identity mismatch")
                self.db.execute("INSERT INTO lab_topics VALUES(%s,%s,%s)", (environment_id, topic_name, topic_id))
                for partition in sorted(partition_set):
                    self.db.execute("INSERT INTO lab_topic_partitions VALUES(%s,%s,%s)",
                                    (environment_id, topic_name, partition))
            self.db.execute("INSERT INTO lab_wiki_pins VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",
                            (wiki, environment_id, topic_name))
        return PinResult(len(partition_set))
