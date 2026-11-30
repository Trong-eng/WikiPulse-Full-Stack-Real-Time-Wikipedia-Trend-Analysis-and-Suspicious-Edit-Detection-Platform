"""Isolated source-to-Kafka ACK telemetry canary; never proves coverage."""
import argparse
import json
import os
import re
import tempfile
import threading
import uuid
from pathlib import Path

import requests
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

from ingestion.collector.app.collector import Collector, run_collector
from ingestion.collector.app.history_continuity_kafka import _IPv4LoopbackClient
from ingestion.collector.app.history_live_observations import LiveObservations

SOURCE = 'https://stream.wikimedia.org/v2/stream/recentchange'


def run_canary(*, admin, observe, on_candidate=None, on_created=None):
    """Create only an isolated topic; leave it when deletion identity cannot be proven."""
    topic = 'wikipulse.ack-canary.' + uuid.uuid4().hex
    try:
        if topic in admin.list_topics():
            raise ValueError('topic already exists')
        if on_candidate is not None:
            on_candidate(topic)
        response = admin.create_topics([NewTopic(topic, 1, 1, topic_configs={
            'cleanup.policy': 'delete', 'retention.ms': '600000', 'segment.ms': '60000',
        })], timeout_ms=5000)
        entries = response.topic_errors
        if (type(entries) is not list or len(entries) != 1
                or type(entries[0]) not in (tuple, list) or len(entries[0]) not in (2, 3)
                or entries[0][0] != topic or type(entries[0][1]) is not int or entries[0][1] != 0):
            raise ValueError('topic creation response invalid')
        if on_created is not None:
            on_created(topic)
    except Exception:
        raise ValueError('canary topic creation failed') from None
    try:
        observed = observe(topic)
        status, acked, markers = observed['status'], observed['acked'], observed.get('marker_count', 0)
        offset_markers = observed.get('offset_marker_count', 0)
        if (status not in {'observed', 'timeout', 'eof', 'identity_unknown', 'error'}
                or type(acked) is not int or not 0 <= acked <= 5
                or type(markers) is not int or markers < 0
                or type(offset_markers) is not int or not 0 <= offset_markers <= markers
                or (status == 'observed' and (acked == 0 or offset_markers == 0))):
            raise ValueError('invalid observation summary')
    except Exception:
        status, acked, markers, offset_markers = 'error', 0, 0, 0
    return {'topic': topic, 'status': status, 'acked': acked, 'topic_deleted': False,
            'marker_count': markers, 'offset_marker_count': offset_markers,
            'retention_ms': 600000, 'coverage_proven': False, 'identity_proven': False}


def _summary(collector, log, latest_send_epoch):
    # Cursor-only markers are not Kafka broker acknowledgements.
    acked = collector.counters.published
    records = log.db.execute('SELECT epoch,vector FROM ack_prefix').fetchall()
    offset_markers = 0
    for epoch, raw_vector in records:
        if type(epoch) is not str or not re.fullmatch(r'[0-9a-f]{32}', epoch):
            raise ValueError('invalid telemetry epoch')
        vector = json.loads(raw_vector)
        # Canary creates exactly one partition, and offsets are exclusive.
        if type(vector) is not dict or (vector and
                (set(vector) != {'0'} or type(vector['0']) is not int or not 1 <= vector['0'] < 2**63)):
            raise ValueError('invalid telemetry vector')
        offset_markers += bool(vector) and epoch == latest_send_epoch
    return {'status': 'observed' if acked and offset_markers else 'timeout',
            'acked': acked, 'marker_count': len(records), 'offset_marker_count': offset_markers}


def _observe_real(topic, bootstrap):
    stop = threading.Event()
    producer = KafkaProducer(bootstrap_servers=bootstrap, acks='all', retries=5, max_block_ms=1000,
                             kafka_client=_IPv4LoopbackClient, request_timeout_ms=5000,
                             api_version_auto_timeout_ms=5000)
    class BoundedProducer:
        sent = 0
        last_sent_epoch = None
        def send(self, selected_topic, *, key, value):
            if selected_topic != topic or stop.is_set() or self.sent >= 5:
                raise ValueError('canary stopped')
            future = producer.send(selected_topic, key=key, value=value)
            self.last_sent_epoch = collector._connection_epoch
            self.sent += 1
            if self.sent == 5:
                stop.set()
            return future
    class BoundedSession:
        def __init__(self):
            self.session = requests.Session()
        def get(self, url, **kwargs):
            kwargs['timeout'] = (3, 3)
            return self.session.get(url, **kwargs)
    timer = threading.Timer(40, stop.set)
    session = BoundedSession()
    result = {'status': 'error', 'acked': 0}
    try:
        with tempfile.TemporaryDirectory(prefix='wikipulse-ack-canary-') as directory:
            with LiveObservations(Path(directory) / 'observations.sqlite', source=SOURCE, broker=bootstrap,
                                  topic=topic, run_id=uuid.uuid4().hex, ack_telemetry=True) as log:
                bounded = BoundedProducer()
                collector = Collector(bounded, topic, observations=log)
                timer.start()
                try:
                    run_collector(collector, session, SOURCE, stop)
                    result = _summary(collector, log, bounded.last_sent_epoch)
                except Exception:
                    result = {'status': 'error', 'acked': 0}
    finally:
        timer.cancel()
        session.session.close()
        producer.close(timeout=3)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--kafka-bootstrap', required=True, help='local loopback host:port')
    args = parser.parse_args()
    if not re.fullmatch(r'(?:localhost|127\.0\.0\.1):[0-9]{1,5}', args.kafka_bootstrap):
        raise SystemExit('Only local Kafka loopback is permitted.')
    # The executable process ends even if native/network I/O does not return.
    def hard_timeout():
        os.write(2, b'Canary timed out; topic may remain; no coverage proof.\n')
        os._exit(124)
    watchdog = threading.Timer(60, hard_timeout)
    watchdog.daemon = True
    watchdog.start()
    try:
        admin = KafkaAdminClient(bootstrap_servers=args.kafka_bootstrap, kafka_client=_IPv4LoopbackClient,
                                 request_timeout_ms=5000, api_version_auto_timeout_ms=5000)
        try:
            def report(phase, topic):
                print(json.dumps({'phase': phase, 'topic': topic, 'retention_ms': 600000,
                                  'topic_deleted': False, 'coverage_proven': False}), flush=True)
            result = run_canary(admin=admin, observe=lambda topic: _observe_real(topic, args.kafka_bootstrap),
                                on_candidate=lambda topic: report('topic_candidate', topic),
                                on_created=lambda topic: report('topic_created', topic))
            print(json.dumps(result), flush=True)
        finally:
            admin.close()
    except Exception:
        raise SystemExit('Canary failed; isolated topic may remain; no coverage proof.') from None
    finally:
        watchdog.cancel()


if __name__ == '__main__':
    main()
