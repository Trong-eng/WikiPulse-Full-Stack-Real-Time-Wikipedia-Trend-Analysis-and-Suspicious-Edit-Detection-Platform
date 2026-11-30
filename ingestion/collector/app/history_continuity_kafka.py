"""Consume LIVE Kafka revisions using the canonical SQLite offset as checkpoint.

This consumer uses explicit assignment, never commits Kafka group offsets, and does
not change the existing collector or Spark consumer. A store instance belongs to one
wiki. The canonical write and next-offset commit must be one store transaction.
"""

import json
from datetime import datetime, timezone

from kafka import KafkaConsumer, TopicPartition
from kafka import __version__ as kafka_version
from kafka.client_async import KafkaClient


class KafkaContinuityError(RuntimeError):
    """Input or offset cannot be safely skipped; no raw payload is included."""


def parse_revision(payload, wiki):
    """Return one eligible LIVE revision, None for an unrelated valid event."""
    try:
        event = json.loads(payload)
        if not isinstance(event, dict):
            raise ValueError('event must be an object')
        meta = event.get('meta')
        version = event.get('collector_version')
        if (isinstance(meta, dict) and meta.get('domain') == 'canary'
                and meta.get('stream') == 'mediawiki.recentchange'
                and event.get('$schema') == '/mediawiki/recentchange/1.0.1'
                and isinstance(version, str) and version.startswith('live-')
                and {'wiki', 'type', 'revision'}.isdisjoint(event)):
            return None
        event_wiki = event.get('wiki')
        typ = event.get('type')
        if not isinstance(event_wiki, str) or not isinstance(typ, str):
            raise ValueError('event identity missing')
        if event_wiki != wiki or typ not in {'edit', 'new'}:
            return None
        if not isinstance(version, str) or not version.startswith('live-'):
            raise ValueError('revision is not marked LIVE')
        revision = event.get('revision')
        revision_id = revision.get('new') if isinstance(revision, dict) else None
        if type(revision_id) is not int or revision_id <= 0:
            raise ValueError('missing revision id')
        seconds = event.get('timestamp')
        if type(seconds) is int and seconds > 0:
            stamp = datetime.fromtimestamp(seconds, tz=timezone.utc)
        else:
            raise ValueError('invalid timestamp')
        page_id = event.get('page_id')
        if type(page_id) is not int or page_id <= 0:
            page_id = None
        return {'wiki': wiki, 'revision_id': revision_id, 'event_time': stamp, 'page_id': page_id}
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError, OSError):
        raise KafkaContinuityError('invalid or incomplete LIVE event; offset preserved') from None


class _IPv4LoopbackMetadata:
    def __init__(self, cluster):
        object.__setattr__(self, '_cluster', cluster)

    def __getattr__(self, name):
        return getattr(self._cluster, name)

    def __setattr__(self, name, value):
        setattr(self._cluster, name, value)

    def broker_metadata(self, broker_id):
        broker = self._cluster.broker_metadata(broker_id)
        if broker is not None and broker.host.lower() in {'localhost', 'localhost.'}:
            return broker._replace(host='127.0.0.1')
        return broker


class _IPv4LoopbackClient(KafkaClient):
    """Wrap metadata before KafkaClient's constructor starts bootstrap discovery."""

    @property
    def cluster(self):
        return self._loopback_metadata

    @cluster.setter
    def cluster(self, value):
        self._loopback_metadata = _IPv4LoopbackMetadata(value)


def create_consumer(bootstrap_servers, *, ipv4_loopback=False):
    """Broker commits are disabled; SQLite is the only durable offset authority."""
    options = {}
    if ipv4_loopback:
        if kafka_version != '2.1.2':
            raise KafkaContinuityError('IPv4 loopback client requires kafka-python 2.1.2')
        options.update(kafka_client=_IPv4LoopbackClient, request_timeout_ms=30000,
                       api_version_auto_timeout_ms=2000)
    return KafkaConsumer(bootstrap_servers=bootstrap_servers, group_id=None,
                         enable_auto_commit=False, auto_offset_reset='none', **options)


class KafkaContinuityConsumer:
    def __init__(self, consumer, store, topic, wiki):
        if not topic or wiki not in {'enwiki', 'viwiki'}:
            raise ValueError('invalid topic or wiki')
        self.consumer, self.store, self.topic, self.wiki = consumer, store, topic, wiki
        self.partitions = []

    def initialize(self):
        """Resume durable offsets; only a brand-new consumer starts at current end."""
        ids = self.consumer.partitions_for_topic(self.topic)
        if not ids:
            raise KafkaContinuityError('topic partitions unavailable')
        parts = [TopicPartition(self.topic, number) for number in sorted(ids)]
        existing = self.store.kafka_offsets(self.topic)
        if not set(existing).issubset(ids):
            raise KafkaContinuityError('saved Kafka partition is unavailable; recovery required')
        beginning = self.consumer.beginning_offsets(parts)
        ending = self.consumer.end_offsets(parts)
        saved = {tp: existing.get(tp.partition) for tp in parts}
        observed = saved.copy()
        new_store = all(offset is None for offset in saved.values())
        for tp in parts:
            offset = saved[tp]
            if offset is None:
                # After initial setup a newly discovered partition starts at earliest,
                # so a restart does not silently skip its pre-existing records.
                offset = ending[tp] if new_store else beginning[tp]
            if not beginning[tp] <= offset <= ending[tp]:
                raise KafkaContinuityError('Kafka retention or offset mismatch; recovery required')
            saved[tp] = offset
        # Validate all retention bounds before a single atomic checkpoint write.
        self.store.initialize_kafka_offsets(
            self.topic, {tp.partition: (observed[tp], saved[tp]) for tp in parts})
        self.consumer.assign(parts)
        self.partitions = parts
        for tp, offset in saved.items():
            self.consumer.seek(tp, offset)

    def poll_once(self, timeout_ms=1000, max_records=500):
        if not self.partitions:
            raise KafkaContinuityError('consumer is not initialized')
        current = self.consumer.partitions_for_topic(self.topic)
        if not current:
            raise KafkaContinuityError('topic partitions unavailable')
        if set(current) != {tp.partition for tp in self.partitions}:
            self.initialize()
        batches = self.consumer.poll(timeout_ms=timeout_ms, max_records=max_records)
        count = 0
        try:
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
                        revisions.append(revision)
                if records:
                    self.store.apply_kafka(revisions, topic=self.topic, partition=tp.partition,
                                           start_offset=start, end_offset=start + len(records))
                    count += len(records)
            return count
        except BaseException:
            # poll() can advance every assigned partition before one batch fails.
            # Rewind all to their committed canonical offsets, including any that
            # completed successfully earlier in this poll.
            for tp in self.partitions:
                checkpoint = self.store.kafka_offset(self.topic, tp.partition)
                if checkpoint is not None:
                    self.consumer.seek(tp, checkpoint)
            raise
