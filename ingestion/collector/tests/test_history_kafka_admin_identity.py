"""Identity must come from broker metadata and match the configured baseline."""

import os
import sys
from types import SimpleNamespace
from uuid import uuid4

import pytest

pytest.importorskip('confluent_kafka')

CLUSTER = 'AQIDBAUGBwgJCgsMDQ4PEA'
TOPIC_ID = 'ERITFBUWFxgZGhscHR4fIA'
TOPIC = 'wikipedia.recentchange.raw'


class Future:
    def __init__(self, value): self.value = value
    def result(self, timeout=None):
        if isinstance(self.value, Exception):
            raise self.value
        return self.value


class Admin:
    def __init__(self, clusters=None, topics=None):
        self.clusters = list(clusters or [CLUSTER, CLUSTER])
        default = SimpleNamespace(name=TOPIC, topic_id=TOPIC_ID,
                                  partitions=[SimpleNamespace(id=i) for i in (0, 1)])
        self.topics = list(topics or [default, default])
    def describe_cluster(self, **kwargs): return Future(SimpleNamespace(cluster_id=self.clusters.pop(0)))
    def describe_topics(self, collection, **kwargs): return {TOPIC: Future(self.topics.pop(0))}


def make_probe(monkeypatch, admin):
    from ingestion.collector.app import history_kafka_admin_identity as module

    monkeypatch.setattr(module.sys, 'platform', 'linux')
    return module.KafkaAdminIdentityProbe(admin, instance='eks-demo', topic=TOPIC,
                                          expected_cluster=CLUSTER, expected_topic_id=TOPIC_ID,
                                          expected_partitions=(0, 1), timeout=3)


def test_admin_probe_reads_identity_from_broker(monkeypatch):
    probe = make_probe(monkeypatch, Admin())
    assert probe() == ('eks-demo', CLUSTER, TOPIC_ID, TOPIC)


def test_admin_probe_normalizes_standard_base64_topic_id(monkeypatch):
    from ingestion.collector.app import history_kafka_admin_identity as module

    monkeypatch.setattr(module.sys, 'platform', 'linux')
    expected = '_____________________w'
    desc = SimpleNamespace(name=TOPIC, topic_id='/////////////////////w',
                           partitions=[SimpleNamespace(id=i) for i in (0, 1)])
    probe = module.KafkaAdminIdentityProbe(Admin(topics=[desc, desc]), instance='eks-demo', topic=TOPIC,
                                            expected_cluster=CLUSTER, expected_topic_id=expected,
                                            expected_partitions=(0, 1))
    assert probe() == ('eks-demo', CLUSTER, expected, TOPIC)


def test_admin_probe_refuses_topic_recreation(monkeypatch):
    old = SimpleNamespace(name=TOPIC, topic_id=TOPIC_ID, partitions=[SimpleNamespace(id=i) for i in (0, 1)])
    new = SimpleNamespace(name=TOPIC, topic_id=CLUSTER, partitions=old.partitions)
    with pytest.raises(ValueError, match='identity'):
        make_probe(monkeypatch, Admin(topics=[old, new]))()


@pytest.mark.parametrize('admin', [Admin(clusters=[CLUSTER, TOPIC_ID]),
    Admin(topics=[SimpleNamespace(name=TOPIC, topic_id=TOPIC_ID,
                                  partitions=[SimpleNamespace(id=0)])])])
def test_admin_probe_rejects_mismatched_cluster_or_partitions(monkeypatch, admin):
    with pytest.raises(ValueError, match='identity'):
        make_probe(monkeypatch, admin)()


def test_admin_probe_disables_known_truncated_uuid_on_windows(monkeypatch):
    from ingestion.collector.app import history_kafka_admin_identity as module

    monkeypatch.setattr(module.sys, 'platform', 'win32')
    with pytest.raises(ValueError, match='Linux'):
        module.KafkaAdminIdentityProbe(Admin(), instance='eks-demo', topic=TOPIC,
                                       expected_cluster=CLUSTER, expected_topic_id=TOPIC_ID,
                                       expected_partitions=(0, 1), timeout=3)()


@pytest.mark.skipif(sys.platform != 'linux' or os.environ.get('WIKIPULSE_TEST_ADMIN_BROKER') != 'localhost:9092',
                    reason='explicit isolated Linux Kafka broker not configured')
def test_real_broker_recreated_topic_is_rejected():
    from confluent_kafka import TopicCollection
    from confluent_kafka.admin import AdminClient, NewTopic

    from ingestion.collector.app.history_kafka_admin_identity import KafkaAdminIdentityProbe

    admin = AdminClient({'bootstrap.servers': 'localhost:9092'})
    assert admin.describe_cluster(request_timeout=5).result(6).cluster_id == CLUSTER
    topic = 'wikipulse-synthetic-probe-' + uuid4().hex
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(10)
    try:
        description = admin.describe_topics(TopicCollection([topic]))[topic].result(10)
        probe = KafkaAdminIdentityProbe(admin, instance='synthetic', topic=topic, expected_cluster=CLUSTER,
                                        expected_topic_id=str(description.topic_id).replace('+', '-').replace('/', '_'),
                                        expected_partitions=(0,))
        probe()
        admin.delete_topics([topic])[topic].result(10)
        admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(10)
        with pytest.raises(ValueError, match='identity'):
            probe()
    finally:
        admin.delete_topics([topic])[topic].result(10)
