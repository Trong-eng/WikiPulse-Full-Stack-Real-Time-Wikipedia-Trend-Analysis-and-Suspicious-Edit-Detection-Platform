"""Isolated canary: temporary state, fake authority, no promotion or coverage proof."""
import argparse
import gc
import json
import tempfile
from pathlib import Path

import requests

from ingestion.collector.app.history_continuity_kafka import create_consumer
from ingestion.collector.app.history_continuity_v2_dispatch import (
    CompletionEvidence,
    DispatchGate,
    Evidence,
    EvidenceAdapter,
    PageEvidence,
    page_digest,
)
from ingestion.collector.app.history_continuity_v2_kafka import (
    IdentityAdapter,
    KafkaIdentity,
    Policy2KafkaConsumer,
    Policy2KafkaWriter,
)
from ingestion.collector.app.history_continuity_v2_recentchanges import RecentChangesPage
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
from ingestion.collector.app.history_continuity_v2_worker import PageAdapter, Policy2Worker

START = 1_795_972_654_736_317  # observed enwiki frontier, 2026-11-29 17:17:34.736317 UTC
END = START + 60_000_000


class _TemporaryDirectory(tempfile.TemporaryDirectory):
    def cleanup(self):
        # sqlite3 context managers do not close their setup connection immediately.
        gc.collect()
        super().cleanup()


class _FakeIdentity(IdentityAdapter):
    def __init__(self, topic, partitions, cluster, topic_id):
        self.value = KafkaIdentity(cluster, topic_id, topic, tuple(sorted(partitions)))
    def snapshot(self):
        return self.value


class _FakeEvidence(EvidenceAdapter):
    def snapshot(self, wiki):
        return Evidence(wiki, 'c' * 64, 1, START, END, 'd' * 64, 'sse_gap', 'caught_up', 1)
    def verify_page(self, wiki, token, cursor, next_cursor, rows):
        return PageEvidence(wiki, token, cursor, next_cursor, page_digest(rows))
    def verify_completion(self, wiki, attempt, digest):
        return CompletionEvidence(wiki, attempt, digest)


class _CountedSource(PageAdapter):
    def __init__(self, source):
        self.source = source
        self.counts = {'edit': 0, 'new': 0, 'page_id_present': 0, 'page_id_missing': 0}
    def fetch(self, wiki, start, end, cursor):
        rows, next_cursor = self.source.fetch(wiki, start, end, cursor)
        for row in rows:
            self.counts[row['event_type']] += 1
            self.counts['page_id_present' if row['page_id'] is not None else 'page_id_missing'] += 1
        return rows, next_cursor


def run_canary(*, session, consumer, topic, offsets, lock_path, cluster, topic_id):
    if (type(offsets) is not dict or not offsets or any(type(p) is not int or p < 0 or
            type(o) is not int or o < 0 for p, o in offsets.items())):
        raise ValueError('explicit offsets for all partitions required')
    if not Path(lock_path).parent.is_dir():
        raise ValueError('lock directory missing')
    def clock():
        return END + 1_000_000
    source = _CountedSource(RecentChangesPage(session, api_lock=lock_path))
    with _TemporaryDirectory(prefix='wikipulse-canary-') as directory:
        path = Path(directory) / 'canary.sqlite'
        with Policy2Store.create(path, wiki='enwiki', scope=1, tx=START) as store:
            for partition, offset in offsets.items():
                store.initialize_offset(topic, partition, offset)
            gate = DispatchGate.install(store, adapter=_FakeEvidence(), clock=clock, page_ids=True)
            identity = _FakeIdentity(topic, offsets, cluster, topic_id)
            writer = Policy2KafkaWriter.install(store, identity_adapter=identity)
            kafka = Policy2KafkaConsumer(consumer, writer, topic, 'enwiki')
            kafka.initialize()
            consumed = kafka.poll_once(timeout_ms=1000, max_records=100)
            if gate.accept_gap('enwiki', now=clock()) != 'accepted':
                raise ValueError('canary gap unavailable')
            worker = Policy2Worker(directory, None, gate=gate, page_adapter=source, clock=clock)
            for _ in range(20):
                result = worker.step('enwiki', now_us=clock())
                if result == 'repaired':
                    break
                if result != 'pending':
                    raise ValueError('canary could not finish')
            else:
                raise ValueError('canary pagination limit')
            if store.db.execute('SELECT tx FROM state').fetchone() != (END,):
                raise ValueError('canary frontier mismatch')
    return {'wiki': 'enwiki', 'source': source.counts, 'kafka_read_only_records': consumed,
            'fake_evidence': True, 'fake_kafka_identity': True,
            'live_or_coverage_proof': False, 'temporary_store_deleted': True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--kafka-bootstrap', required=True)
    parser.add_argument('--kafka-ipv4-loopback', action='store_true')
    parser.add_argument('--topic', required=True)
    parser.add_argument('--cluster-fingerprint', required=True)
    parser.add_argument('--topic-fingerprint', required=True)
    parser.add_argument('--offset', action='append', required=True, metavar='PARTITION=OFFSET')
    parser.add_argument('--api-lock', required=True)
    args = parser.parse_args()
    try:
        pairs = [tuple(map(int, item.split('='))) for item in args.offset]
        if any(len(pair) != 2 for pair in pairs) or len(dict(pairs)) != len(pairs):
            raise ValueError('invalid offsets')
        consumer = create_consumer(args.kafka_bootstrap, ipv4_loopback=args.kafka_ipv4_loopback)
        try:
            with requests.Session() as session:
                result = run_canary(session=session, consumer=consumer, topic=args.topic, offsets=dict(pairs),
                                    lock_path=args.api_lock, cluster=args.cluster_fingerprint,
                                    topic_id=args.topic_fingerprint)
            print(json.dumps(result, ensure_ascii=False))
        finally:
            consumer.close()
    except Exception:
        raise SystemExit('Canary failed; no source proof or LIVE state changed.') from None


if __name__ == '__main__':
    main()
