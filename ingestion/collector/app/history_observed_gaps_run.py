"""Copy recorded SSE interruptions into a local policy-2 canonical store."""
import argparse
import json
import math
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

from ingestion.collector.app.history_bridge import _lock_writer
from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_monotonic_kafka import docker_observed_gaps_reader
from ingestion.collector.app.history_observed_gaps import record_observed_gaps


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--canonical', required=True, type=Path)
    parser.add_argument('--wiki', required=True, choices=('enwiki', 'viwiki'))
    parser.add_argument('--collector-container', default='wikipulse-history-live-collector-1')
    parser.add_argument('--reader-image', default='wikipulse-collector-continuity:reader-gaps')
    parser.add_argument('--run-id', default='history-live')
    parser.add_argument('--topic', default='wikipedia.recentchange.raw')
    parser.add_argument('--loop', action='store_true')
    parser.add_argument('--poll-seconds', type=float, default=30)
    args = parser.parse_args(argv)
    try:
        if (args.canonical.is_symlink() or not args.canonical.is_file()
                or not math.isfinite(args.poll_seconds) or not 0 < args.poll_seconds <= 300):
            raise ValueError('invalid observed gap worker configuration')
        with _lock_writer(Path(str(args.canonical.resolve()) + '.observed-gaps')), \
                ContinuityStore(args.canonical, shared_policy2=True) as store:
            while True:
                try:
                    observed_at = datetime.now(timezone.utc)
                    snapshot = docker_observed_gaps_reader(
                        args.collector_container, args.reader_image,
                        source='https://stream.wikimedia.org/v2/stream/recentchange',
                        broker='kafka:9092', topic=args.topic, run_id=args.run_id)
                    changed = record_observed_gaps(store, args.wiki, snapshot, observed_at=observed_at)
                    print(json.dumps({'wiki': args.wiki, 'status': 'observed',
                                      'gaps_changed': changed}), flush=True)
                except (OSError, sqlite3.Error, ValueError):
                    print(json.dumps({'wiki': args.wiki, 'status': 'unavailable'}), flush=True)
                    if not args.loop:
                        return 1
                if not args.loop:
                    return 0
                time.sleep(args.poll_seconds)
    except Exception:
        print(json.dumps({'status': 'error', 'message': 'Observed gap worker stopped.'}), flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
