import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from kafka import TopicPartition

from ingestion.collector.app.history_continuity_kafka import (
    KafkaContinuityConsumer,
    KafkaContinuityError,
    parse_revision,
)


def event(wiki='enwiki', typ='edit', revision=42):
    return json.dumps({'wiki': wiki, 'type': typ, 'revision': {'new': revision},
                       'timestamp': 1793577600, 'page_id': 11,
                       'collector_version': 'live-0.1.0'}).encode()


class Store:
    def __init__(self, offsets=None):
        self.offsets = offsets or {}
        self.calls = []

    def kafka_offset(self, topic, partition):
        return self.offsets.get((topic, partition))

    def kafka_offsets(self, topic):
        return {partition: value for (name, partition), value in self.offsets.items() if name == topic}

    def initialize_kafka_offsets(self, topic, checkpoints):
        expected = {partition: old for partition, (old, _) in checkpoints.items() if old is not None}
        if self.kafka_offsets(topic) != expected:
            raise ValueError('Kafka checkpoint mismatch')
        for partition, (expected, offset) in checkpoints.items():
            if expected is None:
                self.offsets[topic, partition] = offset

    def apply_kafka(self, events, *, topic, partition, start_offset, end_offset):
        assert self.kafka_offset(topic, partition) in (None, start_offset)
        self.calls.append((events, topic, partition, start_offset, end_offset))
        self.offsets[topic, partition] = end_offset


class Consumer:
    def __init__(self):
        self.tp = TopicPartition('raw', 0)
        self.start = 5
        self.end = 10
        self.records = []
        self.sought = []

    def partitions_for_topic(self, topic):
        return {0}

    def beginning_offsets(self, parts):
        return {tp: self.start for tp in parts}

    def end_offsets(self, parts):
        return {tp: self.end for tp in parts}

    def assign(self, parts):
        self.parts = list(parts)

    def seek(self, tp, offset):
        self.sought.append((tp, offset))

    def poll(self, **kwargs):
        return {self.tp: self.records} if self.records else {}


def test_consumer_factory_keeps_defaults_and_opt_in_bounds_requests(monkeypatch):
    from ingestion.collector.app import history_continuity_kafka as adapter

    monkeypatch.setattr(adapter, 'KafkaConsumer', lambda **options: options)
    expected = {'bootstrap_servers': 'localhost:39092', 'group_id': None,
                'enable_auto_commit': False, 'auto_offset_reset': 'none'}
    assert adapter.create_consumer('localhost:39092') == expected
    options = adapter.create_consumer('localhost:39092', ipv4_loopback=True)
    assert {key: options[key] for key in expected} == expected
    assert options['request_timeout_ms'] == 30000
    assert options['api_version_auto_timeout_ms'] == 2000
    assert 'api_version' not in options


def test_ipv4_loopback_refuses_untested_library_version_without_affecting_default(monkeypatch):
    from ingestion.collector.app import history_continuity_kafka as adapter

    monkeypatch.setattr(adapter, 'kafka_version', '0.0.0', raising=False)
    monkeypatch.setattr(adapter, 'KafkaConsumer', lambda **options: options)
    with pytest.raises(KafkaContinuityError):
        adapter.create_consumer('localhost:39092', ipv4_loopback=True)
    assert 'kafka_client' not in adapter.create_consumer('localhost:39092')


@pytest.mark.parametrize('host,target', [
    ('localhost', '127.0.0.1'), ('LOCALHOST.', '127.0.0.1'),
    ('broker.example', 'broker.example'), ('::1', '::1'),
    ('another.localhost', 'another.localhost'),
    ('localhost..', 'localhost..'),
])
def test_ipv4_loopback_client_scopes_resolution_and_handles_metadata_refresh(
        monkeypatch, host, target):
    import socket

    from kafka.client_async import KafkaClient
    from kafka.conn import BrokerConnection
    from kafka.protocol.metadata import MetadataResponse

    from ingestion.collector.app import history_continuity_kafka as adapter

    resolver = socket.getaddrinfo
    monkeypatch.setattr(adapter, 'KafkaConsumer', lambda **options: options)
    options = adapter.create_consumer('localhost:39092', ipv4_loopback=True)
    calls = []
    monkeypatch.setattr(BrokerConnection, 'connect', lambda connection: calls.append(
        (connection.host, connection.port, connection.afi)))
    client = options['kafka_client'](bootstrap_servers='localhost:39092', api_version=(0, 10, 2))
    normal = KafkaClient(bootstrap_servers='localhost:39092', api_version=(0, 10, 2))
    try:
        client._init_connect('bootstrap-0')
        assert calls[-1] == ('127.0.0.1', 39092, socket.AF_INET)
        assert normal.cluster.broker_metadata('bootstrap-0').host == 'localhost'
        for port in (39092, 39093):
            client.cluster.update_metadata(MetadataResponse[0]([(0, host, port)], []))
            assert next(iter(client.cluster.brokers())).host == host
            client._init_connect(0)
            assert calls[-1][:2] == (target, port)
            if target == '127.0.0.1':
                assert calls[-1][2] == socket.AF_INET
        client.cluster.need_all_topic_metadata = True
        assert client.cluster.need_all_topic_metadata is True
        assert client.cluster.broker_metadata(999) is None
        assert socket.getaddrinfo is resolver
    finally:
        client.close()
        normal.close()


def test_parse_revision_keeps_source_time_and_skips_unrelated():
    row = parse_revision(event(), 'enwiki')
    assert row == {'wiki': 'enwiki', 'revision_id': 42,
                   'event_time': datetime.fromtimestamp(1793577600, timezone.utc), 'page_id': 11}
    assert parse_revision(event(wiki='viwiki'), 'enwiki') is None
    assert parse_revision(event(typ='log'), 'enwiki') is None
    with pytest.raises(KafkaContinuityError):
        parse_revision(event(revision=None), 'enwiki')
    with pytest.raises(KafkaContinuityError):
        parse_revision(b'{bad', 'enwiki')


def test_meta_timestamp_never_replaces_missing_revision_time():
    payload = json.loads(event())
    del payload['timestamp']
    payload['meta'] = {'dt': '2026-11-01T00:00:00Z'}
    with pytest.raises(KafkaContinuityError):
        parse_revision(json.dumps(payload).encode(), 'enwiki')


def test_live_source_canary_advances_offset_without_creating_revision():
    canary = {'$schema': '/mediawiki/recentchange/1.0.1',
              'meta': {'domain': 'canary', 'stream': 'mediawiki.recentchange'},
              'collector_version': 'live-0.1.0'}
    consumer, store = Consumer(), Store({('raw', 0): 7})
    worker = KafkaContinuityConsumer(consumer, store, 'raw', 'enwiki')
    worker.initialize()
    consumer.records = [SimpleNamespace(offset=7, value=json.dumps(canary).encode()),
                        SimpleNamespace(offset=8, value=event())]
    assert worker.poll_once() == 2
    assert store.kafka_offset('raw', 0) == 9
    assert len(store.calls[-1][0]) == 1
    assert store.calls[-1][0][0]['revision_id'] == 42


@pytest.mark.parametrize('change', [
    {'wiki': 'enwiki'}, {'type': 'edit'}, {'revision': {'new': 42}},
    {'$schema': None}, {'collector_version': 'replay-0.1.0'},
    {'meta': {'domain': 'canary', 'stream': 'other'}},
])
def test_canary_marker_does_not_hide_incomplete_revision_or_invalid_envelope(change):
    canary = {'$schema': '/mediawiki/recentchange/1.0.1',
              'meta': {'domain': 'canary', 'stream': 'mediawiki.recentchange'},
              'collector_version': 'live-0.1.0'}
    canary.update(change)
    with pytest.raises(KafkaContinuityError):
        parse_revision(json.dumps(canary).encode(), 'enwiki')


def test_initial_latest_commit_and_partition_batch_are_durable_first():
    consumer, store = Consumer(), Store()
    worker = KafkaContinuityConsumer(consumer, store, 'raw', 'enwiki')
    worker.initialize()
    assert store.kafka_offset('raw', 0) == 10
    consumer.records = [SimpleNamespace(offset=10, value=event()),
                        SimpleNamespace(offset=11, value=event(wiki='viwiki'))]
    assert worker.poll_once() == 2
    assert store.kafka_offset('raw', 0) == 12
    assert store.calls[-1][-2:] == (10, 12)
    assert len(store.calls[-1][0]) == 1


def test_restart_seeks_checkpoint_and_refuses_retention_loss():
    consumer, store = Consumer(), Store({('raw', 0): 7})
    worker = KafkaContinuityConsumer(consumer, store, 'raw', 'enwiki')
    worker.initialize()
    assert consumer.sought[-1] == (consumer.tp, 7)
    consumer.start = 8
    with pytest.raises(KafkaContinuityError, match='retention'):
        KafkaContinuityConsumer(consumer, store, 'raw', 'enwiki').initialize()


def test_retention_mismatch_on_later_partition_does_not_create_offsets():
    class TwoPartitions(Consumer):
        def partitions_for_topic(self, topic):
            return {0, 1}

    consumer = TwoPartitions()
    store = Store({('raw', 1): 4})  # Partition 0 is new; partition 1 expired.
    worker = KafkaContinuityConsumer(consumer, store, 'raw', 'enwiki')
    with pytest.raises(KafkaContinuityError, match='retention'):
        worker.initialize()
    assert store.offsets == {('raw', 1): 4}
    assert store.calls == []
    assert consumer.sought == []


def test_saved_partition_missing_from_broker_fails_before_mutation_or_assign():
    class TwoPartitions(Consumer):
        def partitions_for_topic(self, topic):
            return {0, 1}

    consumer = TwoPartitions()
    store = Store({('raw', 2): 7})
    with pytest.raises(KafkaContinuityError, match='partition'):
        KafkaContinuityConsumer(consumer, store, 'raw', 'enwiki').initialize()
    assert store.offsets == {('raw', 2): 7}
    assert store.calls == []
    assert not hasattr(consumer, 'parts')
    assert consumer.sought == []


@pytest.mark.parametrize(('initial', 'expected'), [
    ({}, {('raw', 0): 10, ('raw', 1): 10}),
    ({('raw', 1): 7}, {('raw', 0): 5, ('raw', 1): 7}),
])
def test_initial_offsets_keep_new_and_existing_store_semantics(initial, expected):
    class TwoPartitions(Consumer):
        def partitions_for_topic(self, topic):
            return {0, 1}

    consumer, store = TwoPartitions(), Store(initial.copy())
    KafkaContinuityConsumer(consumer, store, 'raw', 'enwiki').initialize()
    assert store.offsets == expected


def test_checkpoint_write_failure_rolls_back_all_initialization(tmp_path):
    import sqlite3

    from ingestion.collector.app.history_continuity import ContinuityStore

    class TwoPartitions(Consumer):
        def partitions_for_topic(self, topic):
            return {0, 1}

    consumer = TwoPartitions()
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', '2026-10-31T23:00:00Z', '2026-11-01T00:00:00Z', [])
        before = store._state('enwiki')
        store.db.execute("CREATE TRIGGER fail_second BEFORE INSERT ON offsets WHEN NEW.partition=1 "
                         "BEGIN SELECT RAISE(ABORT,'simulated write failure'); END")
        with pytest.raises(sqlite3.IntegrityError, match='simulated write failure'):
            KafkaContinuityConsumer(consumer, store, 'raw', 'enwiki').initialize()
        assert store.db.execute('SELECT * FROM offsets').fetchall() == []
        assert store._state('enwiki') == before
        assert consumer.sought == []


def test_checkpoint_initialization_refuses_changed_observation(tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore

    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.apply_kafka([], topic='raw', partition=1, start_offset=7, end_offset=8)
        with pytest.raises(ValueError, match='checkpoint mismatch'):
            store.initialize_kafka_offsets('raw', {0: (None, 5), 1: (7, 7)})
        assert store.db.execute('SELECT * FROM offsets').fetchall() == [('raw', 1, 8)]


def test_checkpoint_initialization_refuses_unexpected_added_partition(tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore

    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.apply_kafka([], topic='raw', partition=2, start_offset=7, end_offset=7)
        with pytest.raises(ValueError, match='checkpoint mismatch'):
            store.initialize_kafka_offsets('raw', {0: (None, 5), 1: (None, 5)})
        assert store.db.execute('SELECT * FROM offsets').fetchall() == [('raw', 2, 7)]


def test_checkpoint_initialization_rolls_back_process_death(tmp_path):
    import subprocess
    import sys

    from ingestion.collector.app.history_continuity import ContinuityStore

    path = tmp_path / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', '2026-10-31T23:00:00Z', '2026-11-01T00:00:00Z', [])
        before = store._state('enwiki')
    program = '''
import os, sys
from ingestion.collector.app.history_continuity import ContinuityStore
with ContinuityStore(sys.argv[1]) as store:
    store.db.create_function("crash", 0, lambda: os._exit(42))
    store.db.execute("CREATE TRIGGER fail_second BEFORE INSERT ON offsets WHEN NEW.partition=1 "
                     "BEGIN SELECT crash(); END")
    store.initialize_kafka_offsets("raw", {0:(None,10), 1:(None,10)})
'''
    completed = subprocess.run([sys.executable, '-c', program, str(path)], check=False)
    assert completed.returncode == 42
    with ContinuityStore(path) as store:
        assert store.db.execute('SELECT * FROM offsets').fetchall() == []
        assert store._state('enwiki') == before


def test_bad_relevant_record_or_offset_gap_never_advances_checkpoint():
    consumer, store = Consumer(), Store({('raw', 0): 7})
    worker = KafkaContinuityConsumer(consumer, store, 'raw', 'enwiki')
    worker.initialize()
    for records in ([SimpleNamespace(offset=7, value=event(revision=None))],
                    [SimpleNamespace(offset=8, value=event())]):
        consumer.records = records
        with pytest.raises(KafkaContinuityError):
            worker.poll_once()
        assert store.kafka_offset('raw', 0) == 7
        assert consumer.sought[-1] == (consumer.tp, 7)
