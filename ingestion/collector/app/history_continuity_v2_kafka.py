"""Policy-2 Kafka prototype; no real identity verifier or LIVE wiring."""
import json
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass

from ingestion.collector.app.history_continuity_kafka import (
    KafkaContinuityConsumer,
    KafkaContinuityError,
    parse_revision,
)
from ingestion.collector.app.history_continuity_v2_store import (
    Conflict,
    Policy2Store,
    _number,
    _timestamp,
    _verify_database,
)


@dataclass(frozen=True)
class KafkaIdentity:
    cluster_fingerprint: str
    topic_fingerprint: str
    topic: str
    partitions: tuple[int, ...]


class IdentityAdapter(ABC):
    """No source-backed identity adapter is implemented."""

    @abstractmethod
    def snapshot(self):
        """Return verified cluster/topic identity or raise when unavailable."""


def _identity(adapter):
    if not isinstance(adapter, IdentityAdapter):
        raise ValueError('Kafka identity evidence unavailable')
    identity = adapter.snapshot()
    if (type(identity) is not KafkaIdentity
            or any(type(value) is not str or not re.fullmatch(r'[0-9a-f]{64}', value)
                   for value in (identity.cluster_fingerprint, identity.topic_fingerprint))
            or type(identity.topic) is not str or not re.fullmatch(r'[A-Za-z0-9._-]{1,249}', identity.topic)
            or type(identity.partitions) is not tuple or not identity.partitions
            or any(type(value) is not int or value < 0 for value in identity.partitions)
            or tuple(sorted(set(identity.partitions))) != identity.partitions):
        raise ValueError('invalid Kafka identity evidence')
    return identity


class Policy2KafkaWriter:
    def __init__(self, store, identity_adapter):
        if type(store) is not Policy2Store or store.db.execute('PRAGMA user_version').fetchone()[0] not in (12, 14):
            raise ValueError('Kafka policy-2 schema unavailable')
        self.store, self.db, self.identity_adapter = store, store.db, identity_adapter

    @classmethod
    def install(cls, store, *, identity_adapter=None):
        if type(store) is not Policy2Store:
            raise ValueError('policy-2 store required')
        identity = _identity(identity_adapter)
        db = store.db
        db.execute('BEGIN IMMEDIATE')
        try:
            _verify_database(db)
            offsets = db.execute('SELECT topic,partition FROM offsets ORDER BY topic,partition').fetchall()
            version = db.execute('PRAGMA user_version').fetchone()[0]
            if (version not in (11, 13)
                    or offsets != [(identity.topic, value) for value in identity.partitions]):
                raise ValueError('seeded Kafka offsets or schema mismatch')
            db.execute('CREATE TABLE kafka_binding (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'cluster_fingerprint TEXT NOT NULL,topic_fingerprint TEXT NOT NULL, '
                       'topic TEXT NOT NULL,partitions TEXT NOT NULL)')
            db.execute('INSERT INTO kafka_binding VALUES(1,?,?,?,?)',
                       (identity.cluster_fingerprint, identity.topic_fingerprint, identity.topic,
                        json.dumps(identity.partitions, separators=(',', ':'))))
            db.execute('PRAGMA user_version=' + ('14' if version == 13 else '12'))
            db.commit()
        except BaseException:
            db.rollback()
            raise
        return cls(store, identity_adapter)

    def _check_identity(self, topic):
        identity = _identity(self.identity_adapter)
        row = self.db.execute('SELECT cluster_fingerprint,topic_fingerprint,topic,partitions '
                              'FROM kafka_binding WHERE id=1').fetchone()
        expected = (identity.cluster_fingerprint, identity.topic_fingerprint, identity.topic,
                    json.dumps(identity.partitions, separators=(',', ':')))
        if row != expected or topic != identity.topic:
            raise ValueError('Kafka identity mismatch')
        return identity

    def kafka_offsets(self, topic):
        self._check_identity(topic)
        return dict(self.db.execute('SELECT partition,next_offset FROM offsets WHERE topic=?', (topic,)))

    def kafka_offset(self, topic, partition):
        self._check_identity(topic)
        row = self.db.execute('SELECT next_offset FROM offsets WHERE topic=? AND partition=?', (topic, partition)).fetchone()
        return row[0] if row else None

    def initialize_kafka_offsets(self, topic, checkpoints):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            identity = self._check_identity(topic)
            if set(checkpoints) != set(identity.partitions):
                raise ValueError('Kafka partition mismatch')
            for partition, (old, new) in checkpoints.items():
                if old is None or new != old or self.kafka_offset(topic, partition) != old:
                    raise ValueError('unproven Kafka checkpoint')
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def apply_kafka(self, rows, *, topic, partition, start_offset, end_offset):
        if type(rows) is not list:
            raise ValueError('invalid Kafka batch')
        # Freeze the container before checking its length, then copy plain rows.
        rows = rows.copy()
        if any(type(row) is not dict for row in rows):
            raise ValueError('invalid Kafka row')
        rows = [row.copy() for row in rows]
        if (len(rows) > 5000 or _number(partition) != partition
                or _number(start_offset) != start_offset or _number(end_offset) != end_offset
                or end_offset < start_offset or len(rows) > end_offset - start_offset):
            raise ValueError('invalid Kafka batch')
        self.db.execute('BEGIN IMMEDIATE')
        conflict = None
        try:
            identity = self._check_identity(topic)
            if partition not in identity.partitions or self.kafka_offset(topic, partition) != start_offset:
                raise ValueError('Kafka checkpoint mismatch')
            if self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone():
                raise Conflict('unresolved revision conflict')
            wiki, scope, tx = self.db.execute('SELECT wiki,scope,tx FROM state').fetchone()
            pending = any(self.db.execute(f'SELECT 1 FROM {table} LIMIT 1').fetchone()
                          for table in ('dispatch_source', 'dispatch_job', 'dispatch_flight'))
            seen = {}
            for row in rows:
                if row.get('wiki') != wiki or row.get('event_type') not in {'edit', 'new'}:
                    raise ValueError('invalid Kafka identity or type')
                rid, stamp = _number(row['revision_id'], positive=True), _timestamp(row['event_time'])
                page = row.get('page_id')
                if page is not None:
                    _number(page, positive=True)
                if stamp < scope:
                    raise ValueError('revision before scope')
                old = seen.get(rid)
                if old is None:
                    old = self.db.execute('SELECT event_time,page_id,event_type FROM revisions '
                                          'WHERE revision_id=?', (rid,)).fetchone()
                typ = row['event_type']
                if old and (old[0] != stamp or old[2] != typ or
                            (old[1] is not None and page is not None and old[1] != page)):
                    conflict = (rid, old[0], stamp)
                    break
                seen[rid] = (stamp, page if page is not None else old[1] if old else None, typ)
            if conflict:
                self.db.execute('INSERT INTO conflicts VALUES(?,?,?)', conflict)
                self.db.execute('UPDATE state SET generation=generation+1')
            else:
                for rid, (stamp, page, typ) in seen.items():
                    old = self.db.execute('SELECT page_id FROM revisions WHERE revision_id=?', (rid,)).fetchone()
                    changed = old is None or (old[0] is None and page is not None)
                    if old is None:
                        self.db.execute('INSERT INTO revisions VALUES(?,?,?,?)', (rid, stamp, page, typ))
                        self.db.execute('INSERT INTO minutes VALUES(?,1) ON CONFLICT(minute) '
                                        'DO UPDATE SET count=count+1', (stamp // 60_000_000 * 60_000_000,))
                    elif changed:
                        self.db.execute('UPDATE revisions SET page_id=? WHERE revision_id=?', (page, rid))
                    if changed and (stamp < tx or pending):
                        self.db.execute('INSERT OR IGNORE INTO invalidations VALUES(?,?)', (rid, stamp))
                self.db.execute('UPDATE offsets SET next_offset=? WHERE topic=? AND partition=?',
                                (end_offset, topic, partition))
                if end_offset > start_offset:
                    # Processing an offset does not prove the remaining broker backlog is empty.
                    self.db.execute("UPDATE dispatch_source SET kafka='unknown' WHERE id=1")
                self.db.execute('UPDATE state SET generation=generation+1')
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        if conflict:
            raise Conflict('revision identity mismatch')


class Policy2KafkaConsumer(KafkaContinuityConsumer):
    """Separate parser preserves event_type; offsets stay in policy-2 SQLite."""

    def initialize(self):
        self.partitions = []
        try:
            super().initialize()
        except BaseException:
            self.partitions = []
            raise

    def poll_once(self, timeout_ms=1000, max_records=500):
        if not self.partitions:
            raise KafkaContinuityError('consumer is not initialized')
        try:
            current = self.consumer.partitions_for_topic(self.topic)
            if not current or set(current) != {tp.partition for tp in self.partitions}:
                raise KafkaContinuityError('Kafka partition identity changed')
            batches = self.consumer.poll(timeout_ms=timeout_ms, max_records=max_records)
            count = 0
            for tp, records in batches.items():
                if tp not in self.partitions:
                    raise KafkaContinuityError('unexpected Kafka partition')
                start = self.store.kafka_offset(self.topic, tp.partition)
                if start is None:
                    raise KafkaContinuityError('missing durable Kafka offset')
                revisions = []
                for index, record in enumerate(records):
                    if record.offset != start + index:
                        raise KafkaContinuityError('Kafka offset gap; recovery required')
                    revision = parse_revision(record.value, self.wiki)
                    if revision is not None:
                        revision['event_type'] = json.loads(record.value)['type']
                        revisions.append(revision)
                if records:
                    self.store.apply_kafka(revisions, topic=self.topic, partition=tp.partition,
                                           start_offset=start, end_offset=start + len(records))
                    count += len(records)
            return count
        except BaseException:
            # Poll may advance positions even when identity or seek fails. Require
            # full reinitialization from durable offsets; retain the original error.
            self.partitions = []
            raise
