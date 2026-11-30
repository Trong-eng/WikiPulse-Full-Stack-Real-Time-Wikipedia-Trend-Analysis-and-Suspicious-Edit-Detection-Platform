"""Run continuity and gap repair separately from the Kafka consumer."""
import argparse
import json
import math
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

from ingestion.collector.app.history_bridge import BridgeError, _lock_writer
from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_continuity_v2_recentchanges import (
    RecentChangesPage,
    SourceRetry,
)
from ingestion.collector.app.history_kafka_cli_identity import inspect_identity
from ingestion.collector.app.history_monotonic_kafka import (
    GapRepairWorker,
    LiveAdvanceWorker,
    MonotonicKafkaWriter,
    docker_ack_reader,
    docker_gap_reader,
    docker_historical_ack_reader,
)

FAILURE_REASONS = {
    'collector observations unavailable': 'collector_observations_unavailable',
    'Kafka identity mismatch': 'kafka_identity_mismatch',
    'Kafka inspection unavailable': 'kafka_inspection_unavailable',
    'database is locked': 'database_locked',
    'unresolved monotonic worker block': 'monotonic_block',
    'revision sources conflict': 'revision_conflict',
    'invalid gap bounds': 'invalid_gap_bounds',
    'invalid source preflight': 'invalid_source_preflight',
    'invalid source continuation': 'invalid_source_continuation',
    'invalid source page': 'invalid_source_page',
    'invalid source revision': 'invalid_source_revision',
}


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
    parser.add_argument('--reader-image', default='wikipulse-collector-continuity:reader-drain')
    parser.add_argument('--run-id', default='history-live')
    parser.add_argument('--api-lock', type=Path,
                        default=Path('E:/data/wikipulse/recentchanges-bridge/.wikipulse-wikimedia-api'))
    parser.add_argument('--loop', action='store_true')
    parser.add_argument('--poll-seconds', type=float, default=3)
    args = parser.parse_args(argv)
    try:
        if (args.canonical.is_symlink() or not args.canonical.is_file()
                or not math.isfinite(args.poll_seconds) or not 0 < args.poll_seconds <= 300):
            raise ValueError('invalid gap worker configuration')
        partitions = tuple(int(value) for value in args.partitions.split(','))
        if not partitions or tuple(sorted(set(partitions))) != partitions or any(p < 0 for p in partitions):
            raise ValueError('invalid partitions')
        identity = dict(container=args.kafka_container, bootstrap='localhost:9092', topic=args.topic,
                        expected_cluster=args.cluster_id, expected_topic_id=args.topic_id,
                        expected_partitions=partitions, timeout=30)
        def check():
            return inspect_identity(**identity)

        def ack():
            return docker_ack_reader(args.collector_container, args.reader_image,
                                     source='https://stream.wikimedia.org/v2/stream/recentchange',
                                     broker='kafka:9092', topic=args.topic, run_id=args.run_id)

        check()
        with _lock_writer(Path(str(args.canonical.resolve()) + '.repair')), \
                ContinuityStore(args.canonical, shared_policy2=True) as store, requests.Session() as session:
            writer = MonotonicKafkaWriter.install(store, args.wiki, topic=args.topic, partitions=partitions)

            def historical_ack():
                return docker_historical_ack_reader(
                    args.collector_container, args.reader_image,
                    source='https://stream.wikimedia.org/v2/stream/recentchange',
                    broker='kafka:9092', topic=args.topic, run_id=args.run_id,
                    after=store.frontier(args.wiki)[1].isoformat())

            def gap():
                approved = writer.authorized_gap()
                if approved is not None:
                    return approved
                return docker_gap_reader(args.collector_container, args.reader_image,
                                         source='https://stream.wikimedia.org/v2/stream/recentchange',
                                         broker='kafka:9092', topic=args.topic, run_id=args.run_id,
                                         after=store.frontier(args.wiki)[1].isoformat())

            live = LiveAdvanceWorker(writer, ack_reader=ack, check_identity=check)
            historical = LiveAdvanceWorker(writer, ack_reader=historical_ack, check_identity=check,
                                           guard_ack_reader=ack, allow_closed_drain=True)
            repair = GapRepairWorker(writer, RecentChangesPage(session, api_lock=args.api_lock),
                                     ack_reader=ack, gap_reader=gap, check_identity=check)
            while True:
                before = store.frontier(args.wiki)[1]
                now = datetime.now(timezone.utc)
                retry_reason = None
                try:
                    if writer.authorized_gap() is not None:
                        status = repair.step(now=now)
                    else:
                        status = live.step(now=now)
                        if status == 'unknown':
                            status = historical.step(now=now)
                            if status == 'unknown':
                                status = repair.step(now=now)
                            elif status == 'wait':
                                gap_status = repair.step(now=now)
                                if gap_status not in {'unknown', 'no_gap'}:
                                    status = gap_status
                except BridgeError as exc:
                    if exc.retry_after is None and str(exc) != 'bridge database is in use by another writer':
                        raise
                    status = 'retry'
                    retry_reason = {'shared API cooldown active': 'cooldown',
                                    'bridge database is in use by another writer': 'lock_busy'}.get(
                                        str(exc), 'source_backoff')
                except SourceRetry:
                    status = 'retry'
                    retry_reason = 'source_unavailable'
                except ValueError as exc:
                    if str(exc) != 'collector observations unavailable':
                        raise
                    status = 'unknown'
                result = {'wiki': args.wiki, 'continuity': status, 'tx_before': before.isoformat(),
                          'tx_after': store.frontier(args.wiki)[1].isoformat(), 'source_liveness_proven': False}
                if retry_reason is not None:
                    result['retry_reason'] = retry_reason
                print(json.dumps(result), flush=True)
                if not args.loop:
                    break
                time.sleep(args.poll_seconds)
        return 0
    except Exception as exc:
        print(json.dumps({'status': 'error', 'reason': FAILURE_REASONS.get(str(exc), 'other'),
                          'message': 'Gap worker stopped; inspect state before retrying.'}))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
