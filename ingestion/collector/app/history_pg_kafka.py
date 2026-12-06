"""Isolated Kafka record processing; production and T_x advancement remain disabled.

The legacy public writer fails closed. Policy-2 classes use caller-supplied
identity and retention, which do not prove broker provenance or permit cutover.
"""


class KafkaConflict(ValueError):
    """A revision conflict prevents checkpoint advancement."""


class UnsafeKafkaBatch(ValueError):
    """Kafka ingestion lacks proof of complete source-record processing."""


class KafkaCheckpointSafetyError(ValueError):
    """A safe diagnostic for a topic identity or checkpoint bounds failure."""


class KafkaWriter:
    """Disabled public writer; it performs no database operations."""

    def __init__(self, db):
        self.db = db

    def apply(self, wiki, rows, *, cluster_id, topic, partition, start_offset, end_offset):
        raise UnsafeKafkaBatch("Kafka record proof is unavailable; publication is disabled")


class Policy2KafkaStore:
    """Isolated raw-record writer. Caller-supplied identity is not broker proof."""

    def __init__(self, db, wiki, identity, *, quarantine_invalid=False):
        from ingestion.collector.app.history_handover_guard import _kafka_id, _topic_name

        if (not db.autocommit or wiki not in {'enwiki', 'viwiki'}
                or not isinstance(identity, tuple) or len(identity) != 4
                or not isinstance(identity[0], str) or not identity[0].strip()
                or not _kafka_id(identity[1]) or not _kafka_id(identity[2])
                or not _topic_name(identity[3])):
            raise ValueError('invalid Kafka identity')
        self.db, self.wiki, self.identity = db, wiki, identity
        self.quarantine_invalid = quarantine_invalid

    def initialize(self, checkpoints):
        """Explicit bootstrap; these supplied offsets are not source evidence."""
        from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

        if (not isinstance(checkpoints, dict) or not checkpoints
                or any(type(p) is not int or not 0 <= p < 2**31
                       or type(o) is not int or not 0 <= o < 2**63 for p, o in checkpoints.items())):
            raise ValueError('invalid Kafka checkpoints')
        with self.db.transaction():
            MonotonicCoordinator(self.db).initialize()
            self.db.execute("SELECT pg_advisory_xact_lock(hashtextextended('wikipulse-policy2-kafka-init',0))")
            if not self.db.execute('SELECT 1 FROM state WHERE wiki=%s FOR UPDATE', (self.wiki,)).fetchone():
                raise ValueError('wiki not bootstrapped')
            self.db.execute('''CREATE TABLE IF NOT EXISTS policy2_kafka_streams (
                wiki TEXT PRIMARY KEY REFERENCES state(wiki), instance_id TEXT NOT NULL,
                cluster_id TEXT NOT NULL, topic_id TEXT NOT NULL, topic_name TEXT NOT NULL)''')
            self.db.execute('''CREATE TABLE IF NOT EXISTS policy2_kafka_checkpoints (
                wiki TEXT NOT NULL REFERENCES policy2_kafka_streams(wiki), partition INTEGER NOT NULL,
                next_offset BIGINT NOT NULL, PRIMARY KEY(wiki,partition))''')
            self.db.execute('''CREATE TABLE IF NOT EXISTS policy2_kafka_types (
                wiki TEXT NOT NULL, revision_id BIGINT NOT NULL, event_type TEXT NOT NULL,
                PRIMARY KEY(wiki,revision_id))''')
            self.db.execute('''CREATE TABLE IF NOT EXISTS policy2_kafka_conflicts (
                wiki TEXT NOT NULL, revision_id BIGINT NOT NULL, old_time DOUBLE PRECISION NOT NULL,
                incoming_time DOUBLE PRECISION NOT NULL, old_page BIGINT, incoming_page BIGINT,
                old_type TEXT, incoming_type TEXT NOT NULL)''')
            current = self.db.execute('''SELECT instance_id,cluster_id,topic_id,topic_name
                FROM policy2_kafka_streams WHERE wiki=%s''', (self.wiki,)).fetchone()
            if current is None:
                self.db.execute('INSERT INTO policy2_kafka_streams VALUES(%s,%s,%s,%s,%s)',
                                (self.wiki, *self.identity))
                for part, offset in checkpoints.items():
                    self.db.execute('INSERT INTO policy2_kafka_checkpoints VALUES(%s,%s,%s)',
                                    (self.wiki, part, offset))
            elif current != self.identity or self.checkpoints() != checkpoints:
                raise ValueError('Kafka identity or checkpoint mismatch')

    def checkpoints(self):
        current = self.db.execute('''SELECT instance_id,cluster_id,topic_id,topic_name
            FROM policy2_kafka_streams WHERE wiki=%s''', (self.wiki,)).fetchone()
        if current != self.identity:
            raise ValueError('Kafka identity mismatch')
        return dict(self.db.execute('SELECT partition,next_offset FROM policy2_kafka_checkpoints WHERE wiki=%s',
                                    (self.wiki,)).fetchall())

    def apply_records(self, partition, records, *, low, high):
        """Classify every contiguous record, atomically merge and checkpoint."""
        import json
        import math

        from ingestion.collector.app.history_continuity_kafka import (
            KafkaContinuityError,
            parse_revision,
        )
        from ingestion.collector.app.history_pg_invalid import invalid_record_evidence, quarantine_record
        from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

        if (type(partition) is not int or not 0 <= partition < 2**31
                or type(low) is not int or type(high) is not int or not 0 <= low <= high < 2**63
                or not isinstance(records, list) or not records):
            raise ValueError('invalid Kafka batch')
        seen = {}
        invalid = {}
        batch_conflict = None
        start = None
        for index, item in enumerate(records):
            if (not isinstance(item, (tuple, list)) or len(item) != 2
                    or type(item[0]) is not int or not 0 <= item[0] < 2**63
                    or not isinstance(item[1], (bytes, str))):
                raise ValueError('invalid Kafka record')
            offset, payload = item
            if index == 0:
                start = offset
            if offset != start + index:
                raise ValueError('Kafka offsets not contiguous')
            try:
                event = json.loads(payload)
            except (json.JSONDecodeError, UnicodeDecodeError) as error:
                if not self.quarantine_invalid:
                    raise ValueError('invalid Kafka record') from None
                invalid[offset] = invalid_record_evidence(payload, error)
                continue
            try:
                revision = parse_revision(payload, self.wiki)
            except KafkaContinuityError:
                raise ValueError('invalid Kafka record') from None
            if revision is None:
                continue
            page = event.get('page_id')
            if page is not None and (type(page) is not int or not 0 < page < 2**63):
                raise ValueError('invalid page id')
            rid, stamp, kind = revision['revision_id'], revision['event_time'].timestamp(), event['type']
            if rid >= 2**63:
                raise ValueError('invalid revision id')
            prior = seen.get(rid)
            if prior is not None and (prior[0] != stamp or prior[2] != kind
                                      or prior[1] is not None and page is not None and prior[1] != page):
                if batch_conflict is None:
                    batch_conflict = (rid, (prior[0], prior[1]), prior[2], stamp, page, kind)
                continue
            seen[rid] = (stamp, page if page is not None else prior[1] if prior else None, kind)
        end = start + len(records)
        if not low <= start < end <= high:
            raise ValueError('Kafka retention or end offset mismatch')
        conflict = batch_conflict
        with self.db.transaction():
            coordinator = MonotonicCoordinator(self.db)
            coordinator.initialize()
            state = self.db.execute('SELECT scope_start,tx FROM state WHERE wiki=%s FOR UPDATE',
                                    (self.wiki,)).fetchone()
            identity = self.db.execute('''SELECT instance_id,cluster_id,topic_id,topic_name
                FROM policy2_kafka_streams WHERE wiki=%s''', (self.wiki,)).fetchone()
            checkpoint = self.db.execute('''SELECT next_offset FROM policy2_kafka_checkpoints
                WHERE wiki=%s AND partition=%s FOR UPDATE''', (self.wiki, partition)).fetchone()
            if not state or identity != self.identity or checkpoint != (start,):
                raise ValueError('Kafka identity or checkpoint mismatch')
            if self.db.execute('SELECT 1 FROM conflicts WHERE wiki=%s LIMIT 1', (self.wiki,)).fetchone():
                raise ValueError('unresolved Kafka conflict')
            if conflict and conflict[3] < state[0]:
                raise ValueError('Kafka revision before scope')
            for rid, (stamp, page, kind) in seen.items():
                if stamp < state[0]:
                    raise ValueError('Kafka revision before scope')
                if conflict:
                    continue
                old = self.db.execute('SELECT event_time,page_id FROM revisions WHERE wiki=%s AND revision_id=%s',
                                      (self.wiki, rid)).fetchone()
                old_kind = self.db.execute('SELECT event_type FROM policy2_kafka_types WHERE wiki=%s AND revision_id=%s',
                                           (self.wiki, rid)).fetchone()
                if ((old and (old[0] != stamp or old[1] is not None and page is not None and old[1] != page))
                        or (old_kind and old_kind[0] != kind)):
                    conflict = (rid, old, old_kind[0] if old_kind else None, stamp, page, kind)
                    break
            if conflict:
                rid, old, old_kind, stamp, page, kind = conflict
                old_time, old_page = old if old else (stamp, None)
                self.db.execute('INSERT INTO policy2_kafka_conflicts VALUES(%s,%s,%s,%s,%s,%s,%s,%s)',
                                (self.wiki, rid, old_time, stamp, old_page, page, old_kind, kind))
                self.db.execute('INSERT INTO conflicts VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                                (self.wiki, rid, old_time, stamp))
                issue_time = min(old_time, stamp)
                if state[0] <= issue_time < state[1]:
                    coordinator.record_pre_frontier_issue(self.wiki, issue_time, kind='revision_conflict',
                                                          revision_id=rid, source='kafka')
                self.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=%s', (self.wiki,))
            else:
                for offset, evidence in invalid.items():
                    quarantine_record(self.db, self.wiki, self.identity[2], partition, offset, evidence)
                for rid, (stamp, page, kind) in seen.items():
                    old = self.db.execute('SELECT page_id FROM revisions WHERE wiki=%s AND revision_id=%s',
                                          (self.wiki, rid)).fetchone()
                    if old is None:
                        self.db.execute('INSERT INTO revisions VALUES(%s,%s,%s,%s,4)', (self.wiki, rid, stamp, page))
                        minute = math.floor(stamp / 60) * 60
                        self.db.execute('''INSERT INTO minutes VALUES(%s,%s,1)
                            ON CONFLICT(wiki,minute) DO UPDATE SET count=minutes.count+1''', (self.wiki, minute))
                    else:
                        self.db.execute('''UPDATE revisions SET sources=sources|4,page_id=coalesce(page_id,%s)
                            WHERE wiki=%s AND revision_id=%s''', (page, self.wiki, rid))
                    self.db.execute('INSERT INTO policy2_kafka_types VALUES(%s,%s,%s) ON CONFLICT DO NOTHING',
                                    (self.wiki, rid, kind))
                    if stamp < state[1] and (old is None or old[0] is None and page is not None):
                        self.db.execute('INSERT INTO corrections VALUES(%s,%s,%s) ON CONFLICT DO NOTHING',
                                        (self.wiki, rid, stamp))
                        coordinator.record_pre_frontier_issue(self.wiki, stamp, kind='late_revision',
                                                              revision_id=rid, source='kafka')
                self.db.execute('UPDATE policy2_kafka_checkpoints SET next_offset=%s WHERE wiki=%s AND partition=%s',
                                (end, self.wiki, partition))
                self.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=%s', (self.wiki,))
        if conflict:
            raise KafkaConflict('Kafka revision conflict; checkpoint preserved')


class KafkaPartitionStalls:
    """Detect stalled checkpoints independently on one consumer connection."""

    def __init__(self):
        self.waiting = {}

    def observe(self, progress, *, now):
        stalled = {}
        for partition, (checkpoint, end_offset) in progress.items():
            if checkpoint == end_offset:
                self.waiting.pop(partition, None)
                continue
            previous, since, samples = self.waiting.get(partition, (checkpoint, now, 0))
            if checkpoint != previous:
                since, samples = now, 0
            samples += 1
            self.waiting[partition] = (checkpoint, since, samples)
            if samples >= 3 and now - since >= 30:
                stalled[partition] = {'checkpoint': checkpoint, 'end_offset': end_offset,
                                      'backlog': end_offset - checkpoint}
        return stalled


class Policy2KafkaConsumer:
    """Explicitly assigned raw Kafka consumer for an isolated policy-2 store.

    The probe is caller supplied: this does not certify Kafka identity or enable LIVE.
    """

    def __init__(self, consumer, store, identity_probe):
        if not isinstance(store, Policy2KafkaStore) or not callable(identity_probe):
            raise ValueError('invalid Kafka consumer configuration')
        self.consumer, self.store, self.identity_probe = consumer, store, identity_probe
        self.parts = []
        self._last_bounds = None

    def _check_identity(self):
        try:
            identity = self.identity_probe()
        except ValueError:
            raise KafkaCheckpointSafetyError('Kafka identity unavailable or mismatch') from None
        if identity != self.store.identity:
            raise KafkaCheckpointSafetyError('Kafka identity mismatch')

    def _bounds(self):
        low = self.consumer.beginning_offsets(self.parts)
        high = self.consumer.end_offsets(self.parts)
        if set(low) != set(self.parts) or set(high) != set(self.parts):
            raise KafkaCheckpointSafetyError('Kafka retention bounds unavailable')
        return low, high

    def partition_progress(self):
        """Return committed checkpoints alongside the last observed broker offsets."""
        if self._last_bounds is None:
            raise KafkaCheckpointSafetyError('Kafka retention bounds unavailable')
        low, high = self._last_bounds
        checkpoints = self.store.checkpoints()
        if checkpoints.keys() != {part.partition for part in self.parts}:
            raise KafkaCheckpointSafetyError('Kafka partition mismatch')
        for part in self.parts:
            if not low[part] <= checkpoints[part.partition] <= high[part]:
                raise KafkaCheckpointSafetyError('Kafka checkpoint outside retention')
        return {part.partition: (checkpoints[part.partition], high[part]) for part in self.parts}

    def initialize(self):
        from kafka import TopicPartition

        self._check_identity()
        checkpoints = self.store.checkpoints()
        partitions = self.consumer.partitions_for_topic(self.store.identity[3])
        if not partitions or set(partitions) != set(checkpoints):
            raise KafkaCheckpointSafetyError('Kafka partition mismatch')
        self.parts = [TopicPartition(self.store.identity[3], part) for part in sorted(partitions)]
        low, high = self._bounds()
        self._last_bounds = (low, high)
        for part in self.parts:
            if not low[part] <= checkpoints[part.partition] <= high[part]:
                raise KafkaCheckpointSafetyError('Kafka checkpoint outside retention')
        self._check_identity()
        self.consumer.assign(self.parts)
        for part in self.parts:
            self.consumer.seek(part, checkpoints[part.partition])

    def poll_once(self, timeout_ms=1000, max_records=500):
        if not self.parts:
            raise ValueError('Kafka consumer is not initialized')
        try:
            self._check_identity()
            if set(self.consumer.partitions_for_topic(self.store.identity[3]) or ()) != {p.partition for p in self.parts}:
                raise KafkaCheckpointSafetyError('Kafka partition mismatch')
            batches = self.consumer.poll(timeout_ms=timeout_ms, max_records=max_records)
            self._check_identity()
            low, high = self._bounds()
            processed = 0
            for part, records in batches.items():
                if part not in self.parts:
                    raise ValueError('unexpected Kafka partition')
                if records:
                    self._check_identity()
                    self.store.apply_records(part.partition, [(record.offset, record.value) for record in records],
                                             low=low[part], high=high[part])
                    processed += len(records)
            self._last_bounds = (low, high)
            if not processed:
                self.partition_progress()
            return processed
        except BaseException:
            checkpoints = self.store.checkpoints()
            for part in self.parts:
                if part.partition in checkpoints:
                    self.consumer.seek(part, checkpoints[part.partition])
            raise
