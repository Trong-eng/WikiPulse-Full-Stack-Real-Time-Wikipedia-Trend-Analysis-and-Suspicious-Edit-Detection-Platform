"""Resolve missing page IDs independently of Kafka and gap repair."""
import argparse
import json
import math
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

from ingestion.collector.app.history_bridge import _lock_writer
from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter
from ingestion.collector.app.history_monotonic_pageid import PageIdWorker
from ingestion.collector.app.history_pageid_lookup import LookupError, LookupQueue


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--canonical', required=True, type=Path)
    parser.add_argument('--wiki', required=True, choices=('enwiki', 'viwiki'))
    parser.add_argument('--topic', default='wikipedia.recentchange.raw')
    parser.add_argument('--partitions', default='0,1,2')
    parser.add_argument('--queue', required=True, type=Path)
    parser.add_argument('--api-lock', type=Path,
                        default=Path('E:/data/wikipulse/recentchanges-bridge/.wikipulse-wikimedia-api'))
    parser.add_argument('--limit', type=int, default=50)
    parser.add_argument('--loop', action='store_true')
    parser.add_argument('--poll-seconds', type=float, default=30)
    args = parser.parse_args(argv)
    try:
        partitions = tuple(int(value) for value in args.partitions.split(','))
        if (args.canonical.is_symlink() or not args.canonical.is_file() or not partitions
                or tuple(sorted(set(partitions))) != partitions or any(p < 0 for p in partitions)
                or not 1 <= args.limit <= 50 or not math.isfinite(args.poll_seconds)
                or not 0 < args.poll_seconds <= 300):
            raise ValueError('invalid page ID worker configuration')
        with _lock_writer(Path(str(args.canonical.resolve()) + '.pageid')), \
                ContinuityStore(args.canonical, shared_policy2=True) as store, requests.Session() as session, \
                LookupQueue(args.queue, args.wiki, args.api_lock.parent, session) as queue:
            queue.api_lock = args.api_lock
            writer = MonotonicKafkaWriter.install(store, args.wiki, topic=args.topic, partitions=partitions)
            worker = PageIdWorker(writer, queue)
            while True:
                before = store.frontier(args.wiki)[1]
                try:
                    result = worker.step(limit=args.limit)
                except LookupError:
                    result = {'status': 'lookup_error', 'applied': 0}
                print(json.dumps({'wiki': args.wiki, 'page_id': result,
                                  'tx_before': before.isoformat(),
                                  'tx_after': store.frontier(args.wiki)[1].isoformat(),
                                  'observed_at': datetime.now(timezone.utc).isoformat()}), flush=True)
                if not args.loop:
                    break
                time.sleep(min(1, args.poll_seconds) if result['status'] == 'retry' else args.poll_seconds)
        return 0
    except Exception:
        print(json.dumps({'status': 'error', 'message': 'Page ID worker stopped; inspect state before retrying.'}))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
