"""Kafka Admin metadata check for isolated Linux worker testing."""

import sys

from ingestion.collector.app.history_handover_guard import _kafka_id, _topic_name


class KafkaAdminIdentityProbe:
    """Compare two broker observations with pinned metadata, without authorizing cutover."""

    def __init__(self, admin, *, instance, topic, expected_cluster, expected_topic_id,
                 expected_partitions, timeout=5):
        if (not isinstance(instance, str) or not instance.strip() or not _topic_name(topic)
                or not _kafka_id(expected_cluster) or not _kafka_id(expected_topic_id)
                or not isinstance(expected_partitions, tuple) or not expected_partitions
                or any(type(p) is not int or not 0 <= p < 2**31 for p in expected_partitions)
                or tuple(sorted(set(expected_partitions))) != expected_partitions
                or type(timeout) not in (int, float) or not 0 < timeout <= 30):
            raise ValueError('invalid Kafka identity baseline')
        self.admin, self.instance, self.topic = admin, instance, topic
        self.expected = (expected_cluster, expected_topic_id, expected_partitions)
        self.timeout = timeout

    def __call__(self):
        # The Windows wheels tested here truncate UUID halves to 32 bits.
        if sys.platform != 'linux':
            raise ValueError('Kafka Admin identity probe requires Linux')
        from confluent_kafka import TopicCollection

        try:
            observations = []
            for _ in range(2):
                cluster = self.admin.describe_cluster(request_timeout=self.timeout).result(self.timeout + 1)
                topics = self.admin.describe_topics(TopicCollection([self.topic]), request_timeout=self.timeout)
                desc = topics[self.topic].result(self.timeout + 1)
                partitions = tuple(sorted(part.id for part in desc.partitions))
                if desc.name != self.topic:
                    raise ValueError('topic name mismatch')
                topic_id = str(desc.topic_id).replace('+', '-').replace('/', '_')
                observations.append((cluster.cluster_id, topic_id, partitions))
            if any(value != self.expected for value in observations):
                raise ValueError('Kafka identity mismatch')
        except Exception:
            # Avoid logging connection options, addresses, or broker payloads.
            raise ValueError('Kafka identity unavailable or mismatch') from None
        return self.instance, *self.expected[:2], self.topic
