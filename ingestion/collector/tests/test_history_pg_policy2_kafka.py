"""Kafka record and checkpoint tests on an isolated policy-2 schema."""

import json
import os
from uuid import uuid4

import pytest

psycopg = pytest.importorskip('psycopg')
DSN = os.environ.get('WIKIPULSE_TEST_PG_DSN')
pytestmark = pytest.mark.skipif(not DSN, reason='isolated PostgreSQL DSN not configured')


@pytest.fixture
def empty_store():
    from psycopg import sql

    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

    schema = 'wp_kafka_policy2_' + uuid4().hex
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            coordinator = MonotonicCoordinator(db)
            coordinator.initialize()
            yield coordinator
        finally:
            db.execute('SET search_path TO public')
            db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))


@pytest.fixture
def store(empty_store):
    empty_store.db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('enwiki',1000,2000)")
    return empty_store

IDENTITY = ('demo-instance', 'AQIDBAUGBwgJCgsMDQ4PEA', 'ERITFBUWFxgZGhscHR4fIA', 'raw')


def event(wiki='enwiki', revision=7, timestamp=2050, page=42):
    return json.dumps({'wiki': wiki, 'type': 'edit', 'revision': {'new': revision},
                       'timestamp': timestamp, 'page_id': page, 'collector_version': 'live-1'}).encode()


def test_raw_records_and_checkpoint_commit_together_without_advancing_tx(store):
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore

    worker = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    worker.initialize({0: 5})
    worker.apply_records(0, [(5, event()), (6, event('viwiki')), (7, event())], low=0, high=8)
    assert worker.checkpoints() == {0: 8}
    assert store.db.execute('SELECT revision_id,page_id,sources FROM revisions').fetchall() == [(7, 42, 4)]
    assert store.db.execute('SELECT count FROM minutes').fetchall() == [(1,)]
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


@pytest.mark.parametrize('records,low,high', [
    ([(5, event()), (7, event(revision=8))], 0, 8),
    ([(5, b'not json')], 0, 6),
    ([(5, event())], 6, 7),
    ([(5, event())], 0, 5),
])
def test_invalid_records_or_retention_never_move_checkpoint(store, records, low, high):
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore

    worker = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    worker.initialize({0: 5})
    with pytest.raises(ValueError):
        worker.apply_records(0, records, low=low, high=high)
    assert worker.checkpoints() == {0: 5}
    assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (0,)


def test_conflict_does_not_publish_partial_batch_or_advance_checkpoint(store):
    from ingestion.collector.app.history_pg_kafka import KafkaConflict, Policy2KafkaStore

    worker = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    worker.initialize({0: 5})
    store.db.execute("INSERT INTO revisions VALUES('enwiki',7,2050,42,2)")
    with pytest.raises(KafkaConflict):
        worker.apply_records(0, [(5, event(revision=8)), (6, event(page=43))], low=0, high=7)
    assert worker.checkpoints() == {0: 5}
    assert store.db.execute('SELECT revision_id,page_id FROM revisions').fetchall() == [(7, 42)]
    assert store.db.execute('SELECT revision_id FROM conflicts').fetchall() == [(7,)]
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_conflicting_records_in_one_batch_leave_durable_evidence(store):
    from ingestion.collector.app.history_pg_kafka import KafkaConflict, Policy2KafkaStore

    worker = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    worker.initialize({0: 5})
    with pytest.raises(KafkaConflict):
        worker.apply_records(0, [(5, event(page=42)), (6, event(page=43))], low=0, high=7)
    assert worker.checkpoints() == {0: 5}
    assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (0,)
    assert store.db.execute('SELECT old_page,incoming_page FROM policy2_kafka_conflicts').fetchone() == (42, 43)


def test_late_revision_records_fence_without_rewinding_tx(store):
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore

    worker = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    worker.initialize({0: 5})
    worker.apply_records(0, [(5, event(timestamp=1900))], low=0, high=6)
    assert worker.checkpoints() == {0: 6}
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    assert store.db.execute("SELECT kind FROM policy2_issues WHERE wiki='enwiki'").fetchone() == ('late_revision',)
    assert store.db.execute("SELECT frontier FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_identity_or_checkpoint_cannot_be_reseeded(store):
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore

    worker = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    worker.initialize({0: 5})
    with pytest.raises(ValueError):
        worker.initialize({0: 6})
    with pytest.raises(ValueError):
        Policy2KafkaStore(store.db, 'enwiki', ('other', *IDENTITY[1:])).initialize({0: 5})
    assert worker.checkpoints() == {0: 5}


def test_checkpoint_read_rejects_different_identity_before_consumer_start(store):
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore

    Policy2KafkaStore(store.db, 'enwiki', IDENTITY).initialize({0: 5})
    replacement = Policy2KafkaStore(store.db, 'enwiki', ('other', *IDENTITY[1:]))
    with pytest.raises(ValueError, match='identity'):
        replacement.checkpoints()


def test_record_write_failure_rolls_back_revision_and_offset(store):
    import psycopg

    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore

    worker = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    worker.initialize({0: 5})
    store.db.execute('''CREATE FUNCTION reject_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'synthetic failure'; END $$''')
    store.db.execute('''CREATE TRIGGER reject_checkpoint BEFORE UPDATE ON policy2_kafka_checkpoints
        FOR EACH ROW EXECUTE FUNCTION reject_checkpoint()''')
    with pytest.raises(psycopg.Error):
        worker.apply_records(0, [(5, event())], low=0, high=6)
    assert worker.checkpoints() == {0: 5}
    assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (0,)
    assert store.db.execute('SELECT count(*) FROM minutes').fetchone() == (0,)


def test_record_conflict_creates_fence_before_frontier(store):
    from ingestion.collector.app.history_pg_kafka import KafkaConflict, Policy2KafkaStore

    worker = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    worker.initialize({0: 5})
    store.db.execute("INSERT INTO revisions VALUES('enwiki',7,1900,42,2)")
    with pytest.raises(KafkaConflict):
        worker.apply_records(0, [(5, event(timestamp=1900, page=43))], low=0, high=6)
    assert store.db.execute("SELECT kind FROM policy2_issues WHERE wiki='enwiki'").fetchone() == ('revision_conflict',)
    assert store.db.execute("SELECT frontier FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (2000.0,)
    assert worker.checkpoints() == {0: 5}


def test_consumer_polls_raw_records_and_rewinds_after_invalid_batch(store):
    from types import SimpleNamespace

    from kafka import TopicPartition

    from ingestion.collector.app.history_pg_kafka import Policy2KafkaConsumer, Policy2KafkaStore

    class Consumer:
        def __init__(self):
            self.position = {}
            self.records = []
        def partitions_for_topic(self, topic): return {0}
        def beginning_offsets(self, parts): return {part: 0 for part in parts}
        def end_offsets(self, parts): return {part: 10 for part in parts}
        def assign(self, parts): self.parts = parts
        def seek(self, part, offset): self.position[part] = offset
        def poll(self, **kwargs): return {TopicPartition('raw', 0): self.records}

    writer = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    writer.initialize({0: 5})
    broker = Consumer()
    consumer = Policy2KafkaConsumer(broker, writer, lambda: IDENTITY)
    consumer.initialize()
    broker.records = [SimpleNamespace(offset=5, value=event()), SimpleNamespace(offset=6, value=event('viwiki'))]
    assert consumer.poll_once() == 2
    assert writer.checkpoints() == {0: 7}
    broker.records = [SimpleNamespace(offset=7, value=b'invalid')]
    with pytest.raises(ValueError):
        consumer.poll_once()
    assert broker.position[TopicPartition('raw', 0)] == 7
    assert writer.checkpoints() == {0: 7}


def test_consumer_rejects_changed_identity_before_writing(store):
    from types import SimpleNamespace

    from kafka import TopicPartition

    from ingestion.collector.app.history_pg_kafka import Policy2KafkaConsumer, Policy2KafkaStore

    class Consumer:
        def partitions_for_topic(self, topic): return {0}
        def beginning_offsets(self, parts): return {part: 0 for part in parts}
        def end_offsets(self, parts): return {part: 10 for part in parts}
        def assign(self, parts): pass
        def seek(self, part, offset): pass
        def poll(self, **kwargs): return {TopicPartition('raw', 0): [SimpleNamespace(offset=5, value=event())]}

    writer = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    writer.initialize({0: 5})
    seen = [IDENTITY]
    consumer = Policy2KafkaConsumer(Consumer(), writer, lambda: seen[0])
    consumer.initialize()
    seen[0] = ('other', *IDENTITY[1:])
    with pytest.raises(ValueError, match='identity'):
        consumer.poll_once()
    assert writer.checkpoints() == {0: 5}
    assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (0,)


@pytest.mark.parametrize('broker_high,message', [
    ({}, 'retention bounds unavailable'),
    ({0: 4}, 'checkpoint outside retention'),
])
def test_empty_poll_rejects_unusable_broker_offsets(store, broker_high, message):
    from unittest.mock import Mock

    from ingestion.collector.app.history_pg_kafka import Policy2KafkaConsumer, Policy2KafkaStore

    writer = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    writer.initialize({0: 5})
    consumer = Mock()
    consumer.partitions_for_topic.return_value = {0}
    consumer.beginning_offsets.side_effect = lambda parts: dict.fromkeys(parts, 0)
    consumer.end_offsets.side_effect = lambda parts: dict.fromkeys(parts, 10)
    consumer.poll.return_value = {}
    worker = Policy2KafkaConsumer(consumer, writer, lambda: IDENTITY)
    worker.initialize()
    consumer.end_offsets.side_effect = lambda parts: {
        part: broker_high[part.partition] for part in parts if part.partition in broker_high
    }

    with pytest.raises(ValueError, match=message):
        worker.poll_once()
    assert writer.checkpoints() == {0: 5}
    assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (0,)


@pytest.mark.parametrize('active_partition', [False, True])
def test_ohio_worker_reopens_from_committed_offsets_when_partitions_stall(
        store, monkeypatch, capsys, active_partition):
    from types import SimpleNamespace

    from ingestion.collector.app import history_pg_eks_viwiki as runtime
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore

    class Finished(Exception):
        pass

    now = [0]
    opened = []

    class Consumer:
        def __init__(self, recovered):
            self.recovered = recovered
            self.positions = {}
            self.polls = 0
            self.closed = False

        def partitions_for_topic(self, topic):
            return {0, 1, 2}

        def beginning_offsets(self, parts):
            return dict.fromkeys(parts, 0)

        def end_offsets(self, parts):
            return dict.fromkeys(parts, 20)

        def assign(self, parts):
            self.parts = parts

        def seek(self, part, offset):
            self.positions[part.partition] = offset

        def poll(self, **kwargs):
            self.polls += 1
            now[0] += 10
            if self.recovered:
                if self.polls > 1:
                    raise Finished()
                expected = {0: 5, 1: 5, 2: 9 if active_partition else 5}
                assert self.positions == expected
                parts = self.parts
            else:
                assert self.polls <= 4, 'consumer stayed attached to the stalled partitions'
                parts = [self.parts[2]] if active_partition else []
            batch = {}
            for part in parts:
                offset = self.positions[part.partition]
                revision = part.partition * 100 + offset
                batch[part] = [SimpleNamespace(offset=offset, value=event(revision=revision))]
                self.positions[part.partition] += 1
            return batch

        def close(self):
            self.closed = True

    def open_consumer(broker):
        assert len(opened) < 2
        if opened:
            assert opened[0].closed
        consumer = Consumer(recovered=bool(opened))
        opened.append(consumer)
        return consumer

    writer = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    writer.initialize({0: 5, 1: 5, 2: 5})
    monkeypatch.setattr(runtime, 'time', SimpleNamespace(monotonic=lambda: now[0], sleep=lambda seconds: None))
    monkeypatch.setattr(runtime, 'AdminClient', lambda config: None)
    monkeypatch.setattr(runtime, 'KafkaAdminIdentityProbe', lambda *args, **kwargs: lambda: IDENTITY)
    monkeypatch.setattr(runtime, 'import_collector_ack', lambda *args, **kwargs: None)
    monkeypatch.setattr(runtime, 'create_consumer', open_consumer)

    with pytest.raises(Finished):
        runtime.kafka_loop(store, IDENTITY, 'enwiki')

    assert all(consumer.closed for consumer in opened)
    assert writer.checkpoints() == {0: 6, 1: 6, 2: 10 if active_partition else 6}
    expected_revisions = [5, 105, *range(205, 210 if active_partition else 206)]
    assert store.db.execute('SELECT revision_id FROM revisions ORDER BY revision_id').fetchall() == [
        (revision,) for revision in expected_revisions
    ]
    assert store.db.execute('SELECT sum(count) FROM minutes').fetchone() == (len(expected_revisions),)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    logs = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    recovered, = [item for item in logs if item.get('status') == 'reopen_from_checkpoint']
    assert set(recovered['stalled_partitions']) == ({'0', '1'} if active_partition else {'0', '1', '2'})
    assert recovered['stalled_partitions']['0'] == {'checkpoint': 5, 'end_offset': 20, 'backlog': 15}


def test_kafka_and_repair_stage_progress_independently(store):
    from ingestion.collector.app.history_pg_egress import Policy2Dispatcher
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore

    store.record_observed_gap('enwiki', 2050, 2100, cause='sse_eof')
    job, = store.prepare_observed_gap('enwiki', 2050, [2100])
    dispatcher = Policy2Dispatcher(store.db, cooldown_seconds=1)
    dispatcher.initialize()
    dispatcher.register()
    dispatcher.open_batch('enwiki')
    lease = store.claim('repair', lease_seconds=60)
    kafka = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    kafka.initialize({0: 5})
    kafka.apply_records(0, [(5, event(timestamp=2070))], low=0, high=6)
    dispatcher.dispatch_page(job, lease.token, 'repair', lambda cursor: {
        'cursor': None, 'complete': True, 'missing': 0,
        'observations': [(7, 2070.0, 'edit', 42)],
    })
    dispatcher.close_batch('enwiki', allow_fixture=True)
    assert kafka.checkpoints() == {0: 6}
    assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
    assert store.db.execute('SELECT count(*) FROM policy2_backfill_page_ids').fetchone() == (1,)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_consumer_rewinds_each_partition_to_its_committed_offset(store):
    from types import SimpleNamespace

    from kafka import TopicPartition

    from ingestion.collector.app.history_pg_kafka import Policy2KafkaConsumer, Policy2KafkaStore

    class Consumer:
        def __init__(self): self.sought = {}
        def partitions_for_topic(self, topic): return {0, 1}
        def beginning_offsets(self, parts): return {part: 0 for part in parts}
        def end_offsets(self, parts): return {part: 10 for part in parts}
        def assign(self, parts): pass
        def seek(self, part, offset): self.sought[part.partition] = offset
        def poll(self, **kwargs):
            return {TopicPartition('raw', 0): [SimpleNamespace(offset=5, value=event())],
                    TopicPartition('raw', 1): [SimpleNamespace(offset=5, value=b'invalid')]}

    writer = Policy2KafkaStore(store.db, 'enwiki', IDENTITY)
    writer.initialize({0: 5, 1: 5})
    broker = Consumer()
    consumer = Policy2KafkaConsumer(broker, writer, lambda: IDENTITY)
    consumer.initialize()
    with pytest.raises(ValueError):
        consumer.poll_once()
    assert writer.checkpoints() == {0: 6, 1: 5}
    assert broker.sought == {0: 6, 1: 5}
    assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)


@pytest.mark.skipif(os.environ.get('WIKIPULSE_TEST_KAFKA') != '127.0.0.1:29092',
                    reason='explicit isolated Kafka broker not configured')
def test_real_synthetic_kafka_two_wikis_and_restart(store):
    import subprocess
    import time

    from kafka import KafkaProducer, TopicPartition

    from ingestion.collector.app.history_continuity_kafka import create_consumer
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaConsumer, Policy2KafkaStore
    from ingestion.collector.app.history_pg_invalid import install_invalid_records

    container, topic = 'wikipulse-policy2-kafka-test', 'wikipulse-synthetic-policy2'
    assert subprocess.run(['docker', 'port', container, '19092/tcp'], check=True, capture_output=True,
                          text=True).stdout.strip() == '127.0.0.1:29092'
    env = subprocess.run(['docker', 'inspect', '--format', '{{json .Config.Env}}', container],
                         check=True, capture_output=True, text=True).stdout
    assert 'CLUSTER_ID=' + IDENTITY[1] in json.loads(env)
    metadata = subprocess.run(['docker', 'exec', container, 'cat',
                               '/tmp/kafka-logs/wikipulse-synthetic-policy2-0/partition.metadata'],
                              check=True, capture_output=True, text=True).stdout
    topic_id = next(line.split(': ', 1)[1] for line in metadata.splitlines() if line.startswith('topic_id: '))
    identity = ('synthetic-instance', IDENTITY[1], topic_id, topic)
    store.db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('viwiki',1000,2000)")
    install_invalid_records(store.db)
    initial = create_consumer('127.0.0.1:29092')
    try:
        parts = [TopicPartition(topic, p) for p in (0, 1)]
        end = initial.end_offsets(parts)
        checkpoints = {part.partition: end[part] for part in parts}
    finally:
        initial.close()
    producer = KafkaProducer(bootstrap_servers='127.0.0.1:29092')
    try:
        producer.send(topic, b'{"comment":"unterminated', partition=0).get(timeout=10)
        for wiki, rid, part in [('enwiki', 7, 0), ('viwiki', 8, 1), ('enwiki', 7, 0)]:
            producer.send(topic, event(wiki, rid), partition=part).get(timeout=10)
    finally:
        producer.close()
    expected = {0: checkpoints[0] + 3, 1: checkpoints[1] + 1}
    for wiki in ('enwiki', 'viwiki'):
        writer = Policy2KafkaStore(store.db, wiki, identity, quarantine_invalid=True)
        writer.initialize(checkpoints)
        broker = create_consumer('127.0.0.1:29092')
        try:
            worker = Policy2KafkaConsumer(broker, writer, lambda: identity)
            worker.initialize()
            deadline = time.monotonic() + 15
            while writer.checkpoints() != expected and time.monotonic() < deadline:
                worker.poll_once()
            assert writer.checkpoints() == expected
        finally:
            broker.close()
        broker = create_consumer('127.0.0.1:29092')
        try:
            worker = Policy2KafkaConsumer(broker, writer, lambda: identity)
            worker.initialize()
            assert worker.poll_once() == 0
        finally:
            broker.close()
        assert store.db.execute('SELECT count(*) FROM revisions WHERE wiki=%s', (wiki,)).fetchone() == (1,)
        assert store.db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone() == (2000.0,)
        assert store.db.execute('SELECT kafka_offset,status FROM policy2_invalid_kafka_records WHERE wiki=%s',
                                (wiki,)).fetchall() == [(checkpoints[0], 'pending')]
