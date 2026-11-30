"""Process one bounded Kafka backlog batch without advancing the frontier."""
import argparse
import json
import math
import time
from contextlib import ExitStack, closing, nullcontext
from datetime import datetime, timezone
from pathlib import Path

import requests

from ingestion.collector.app.history_bridge import BridgeError, _lock_writer
from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_continuity_kafka import (
    KafkaContinuityConsumer,
    create_consumer,
)
from ingestion.collector.app.history_continuity_v2_recentchanges import (
    RecentChangesPage,
    SourceRetry,
)
from ingestion.collector.app.history_kafka_cli_identity import inspect_identity
from ingestion.collector.app.history_monotonic_kafka import (
    MAX_BACKLOG_BATCH,
    BacklogWorker,
    GapRepairWorker,
    LiveAdvanceWorker,
    MonotonicKafkaWriter,
    docker_ack_reader,
    docker_gap_reader,
    docker_historical_ack_reader,
)
from ingestion.collector.app.history_monotonic_pageid import PageIdWorker
from ingestion.collector.app.history_pageid_lookup import LookupError, LookupQueue


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--canonical', required=True, type=Path)
    parser.add_argument('--wiki', required=True, choices=('enwiki', 'viwiki'))
    parser.add_argument('--topic', default='wikipedia.recentchange.raw')
    parser.add_argument('--partitions', default='0,1,2')
    parser.add_argument('--cluster-id', required=True)
    parser.add_argument('--topic-id', required=True)
    parser.add_argument('--kafka-container', default='wikipulse-history-live-kafka-1')
    parser.add_argument('--collector-container', default='wikipulse-history-live-collector-1')
    parser.add_argument('--reader-image', default='wikipulse-collector-continuity:reader')
    parser.add_argument('--kafka-bootstrap', default='127.0.0.1:39092')
    parser.add_argument('--run-id', default='history-live')
    parser.add_argument('--max-records', type=int, default=100)
    parser.add_argument('--loop', action='store_true')
    parser.add_argument('--poll-seconds', type=float, default=5)
    parser.add_argument('--enable-continuity', action='store_true')
    parser.add_argument('--shared-policy2', action='store_true')
    parser.add_argument('--authorize-gap-start')
    parser.add_argument('--authorize-gap-end')
    parser.add_argument('--api-lock', type=Path,
                        default=Path('E:/data/wikipulse/recentchanges-bridge/.wikipulse-wikimedia-api'))
    parser.add_argument('--pageid-queue', type=Path)
    parser.add_argument('--pageid-limit', type=int, default=50)
    parser.add_argument('--pageid-every', type=int, default=1)
    args = parser.parse_args(argv)
    try:
        if args.canonical.is_symlink() or not args.canonical.is_file():
            raise ValueError('canonical unavailable')
        partitions = tuple(int(value) for value in args.partitions.split(','))
        if (not partitions or tuple(sorted(set(partitions))) != partitions
                or any(value < 0 for value in partitions) or not 0 < args.max_records <= MAX_BACKLOG_BATCH
                or not math.isfinite(args.poll_seconds) or not 0 < args.poll_seconds <= 300
                or not 1 <= args.pageid_limit <= 50 or not 1 <= args.pageid_every <= 1000
                or bool(args.authorize_gap_start) != bool(args.authorize_gap_end)
                or (args.authorize_gap_start and not args.enable_continuity)
                or (args.shared_policy2 and args.enable_continuity)):
            raise ValueError('invalid batch configuration')
        identity = dict(container=args.kafka_container, bootstrap='localhost:9092', topic=args.topic,
                        expected_cluster=args.cluster_id, expected_topic_id=args.topic_id,
                        expected_partitions=partitions, timeout=30)
        def check():
            return inspect_identity(**identity)

        check()
        role_lock = (_lock_writer(Path(str(args.canonical.resolve()) + '.kafka'))
                     if args.shared_policy2 else nullcontext())
        with role_lock, ContinuityStore(args.canonical, shared_policy2=args.shared_policy2) as store:
            writer = MonotonicKafkaWriter.install(store, args.wiki, topic=args.topic, partitions=partitions)
            if args.authorize_gap_start:
                start = datetime.fromisoformat(args.authorize_gap_start.replace('Z', '+00:00'))
                end = datetime.fromisoformat(args.authorize_gap_end.replace('Z', '+00:00'))
                writer.authorize_gap(start, end, now=datetime.now(timezone.utc))
            def ack():
                return docker_ack_reader(args.collector_container, args.reader_image,
                                         source='https://stream.wikimedia.org/v2/stream/recentchange',
                                         broker='kafka:9092', topic=args.topic, run_id=args.run_id)

            with closing(create_consumer(args.kafka_bootstrap, ipv4_loopback=True)) as consumer, requests.Session() as session, ExitStack() as stack:
                reader = KafkaContinuityConsumer(consumer, writer, args.topic, args.wiki)
                reader.initialize()
                worker = BacklogWorker(writer, reader, ack_reader=ack, check_identity=check)
                live = LiveAdvanceWorker(writer, ack_reader=ack, check_identity=check)

                def historical_ack():
                    return docker_historical_ack_reader(
                        args.collector_container, args.reader_image,
                        source='https://stream.wikimedia.org/v2/stream/recentchange',
                        broker='kafka:9092', topic=args.topic, run_id=args.run_id,
                        after=store.frontier(args.wiki)[1].isoformat())

                historical = LiveAdvanceWorker(writer, ack_reader=historical_ack, check_identity=check,
                                               guard_ack_reader=ack, allow_closed_drain=True)

                def gap():
                    approved = writer.authorized_gap()
                    if approved is not None:
                        return approved
                    return docker_gap_reader(args.collector_container, args.reader_image,
                                             source='https://stream.wikimedia.org/v2/stream/recentchange',
                                             broker='kafka:9092', topic=args.topic, run_id=args.run_id,
                                             after=store.frontier(args.wiki)[1].isoformat())

                repair = GapRepairWorker(writer, RecentChangesPage(session, api_lock=args.api_lock),
                                         ack_reader=ack, gap_reader=gap, check_identity=check)
                pageids = None
                if args.pageid_queue is not None:
                    queue = stack.enter_context(LookupQueue(args.pageid_queue, args.wiki, args.api_lock.parent, session))
                    queue.api_lock = args.api_lock
                    pageids = PageIdWorker(writer, queue)
                batches = 0
                while True:
                    before = store.frontier(args.wiki)[1]
                    status, count = worker.step(max_records=args.max_records, follow=args.shared_policy2)
                    batches += 1
                    continuity = None
                    if args.enable_continuity and status == 'caught_up':
                        current = datetime.now(timezone.utc)
                        try:
                            if writer.authorized_gap() is not None:
                                continuity = repair.step(now=current)
                            else:
                                continuity = live.step(now=current)
                                if continuity == 'unknown':
                                    continuity = historical.step(now=current)
                                    if continuity == 'unknown':
                                        continuity = repair.step(now=current)
                        except BridgeError as exc:
                            if exc.retry_after is None and str(exc) != 'bridge database is in use by another writer':
                                raise
                            continuity = 'retry'
                        except SourceRetry:
                            continuity = 'retry'
                    page_id = None
                    if (pageids is not None and batches % args.pageid_every == 0
                            and continuity not in {'retry', 'wait', 'repaired'}
                            and writer.authorized_gap() is None):
                        try:
                            page_id = pageids.step(limit=args.pageid_limit)
                        except LookupError:
                            page_id = {'status': 'lookup_error', 'applied': 0}
                    after = store.frontier(args.wiki)[1]
                    print(json.dumps({'wiki': args.wiki, 'status': status, 'records': count,
                                      'tx_before': before.isoformat(), 'tx_after': after.isoformat(),
                                      'continuity': continuity,
                                      'page_id': page_id,
                                      'source_liveness_proven': False}), flush=True)
                    if not args.loop:
                        break
                    if status != 'processed':
                        time.sleep(args.poll_seconds)
        return 0
    except Exception:
        print(json.dumps({'status': 'error', 'message': 'Backlog worker stopped; inspect state before retrying.'}))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
