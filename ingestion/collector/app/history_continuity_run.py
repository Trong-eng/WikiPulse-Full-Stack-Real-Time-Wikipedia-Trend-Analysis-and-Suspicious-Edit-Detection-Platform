"""Run one wiki's canonical continuity writer without changing the LIVE pipeline."""

import argparse
import glob
import json
import math
import sqlite3
import time
from contextlib import ExitStack, closing
from pathlib import Path

import requests
from kafka.errors import KafkaError

from ingestion.collector.app.history_bridge import BridgeError, _iso
from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore
from ingestion.collector.app.history_continuity_kafka import (
    KafkaContinuityConsumer,
    KafkaContinuityError,
    create_consumer,
)
from ingestion.collector.app.history_continuity_worker import ContinuityWorker, _stamp, utc_now

EXPIRED_RETRY_SECONDS = 1.0


def _positive(value):
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError('must be a finite positive number')
    return number


def _arguments(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--wiki', required=True, choices=('enwiki', 'viwiki'))
    parser.add_argument('--data-root', type=Path, default=Path('E:/data/wikipulse/continuity'))
    parser.add_argument('--bootstrap', nargs='+', action='extend', metavar='SNAPSHOT_GLOB')
    parser.add_argument('--source-audit', type=Path, help='passing per-wiki source audit JSON')
    parser.add_argument('--bridge-audit', type=Path, help='passing logical bridge audit JSON')
    parser.add_argument('--scope-start')
    parser.add_argument('--tx')
    parser.add_argument('--bridge-path', type=Path)
    parser.add_argument('--recentchanges-page-ids', action='store_true',
                        help='reserved for future rollout; currently unavailable')
    parser.add_argument('--api-lock-dir', type=Path)
    parser.add_argument('--once', action='store_true', help='perform one bridge reuse or one RC page')
    parser.add_argument('--drain', action='store_true', help='finish an existing interval without starting another')
    parser.add_argument('--poll-seconds', type=_positive, default=60)
    parser.add_argument('--kafka-bootstrap')
    parser.add_argument('--kafka-ipv4-loopback', action='store_true',
                        help='resolve Kafka localhost endpoints to IPv4; request timeout 30 seconds')
    parser.add_argument('--topic', default='wikipedia.recentchange.raw')
    args = parser.parse_args(argv)
    if args.recentchanges_page_ids:
        parser.error('--recentchanges-page-ids is unavailable until safe rollout is implemented')
    if args.drain and (args.once or args.bootstrap or args.bridge_path):
        parser.error('--drain cannot be combined with --once, --bootstrap or --bridge-path')
    if not args.topic or (args.kafka_bootstrap is not None and not args.kafka_bootstrap.strip()):
        parser.error('topic and Kafka bootstrap must be nonempty')
    if args.kafka_ipv4_loopback and not args.kafka_bootstrap:
        parser.error('--kafka-ipv4-loopback requires --kafka-bootstrap')
    if bool(args.bootstrap) != bool(args.scope_start and args.tx):
        parser.error('--bootstrap requires both --scope-start and --tx')
    if not args.bootstrap and (args.scope_start or args.tx):
        parser.error('bootstrap bounds require explicit snapshot files')
    if (args.bootstrap or args.bridge_path) and not args.source_audit:
        parser.error('--bootstrap and --bridge-path require --source-audit')
    if args.bridge_path and not args.bridge_audit:
        parser.error('--bridge-path requires --bridge-audit')
    if args.bridge_audit and not args.bridge_path:
        parser.error('--bridge-audit requires --bridge-path')
    args.snapshot_receipts, args.bridge_receipt = {}, None
    if args.source_audit:
        try:
            audit = json.loads(args.source_audit.read_text(encoding='utf-8'))
            if audit['wiki'] != args.wiki or audit['result'] != 'PASS' or not isinstance(audit['sources'], dict):
                raise ValueError('invalid source audit')
            args.snapshot_receipts = audit['sources']
            if args.bridge_path:
                source = audit['sources']['bridge']
                manifest = source['manifest']
                reports = json.loads(args.bridge_audit.read_text(encoding='utf-8'))
                matching = [row for row in reports if row.get('wiki') == args.wiki]
                if (source['result'] != 'PASS' or manifest['wiki'] != args.wiki
                        or manifest['source_kind'] != 'bridge' or manifest['pagination_complete'] is not True
                        or type(manifest['missing_id']) is not int or manifest['missing_id'] != 0
                        or len(matching) != 1):
                    raise ValueError('invalid bridge audit')
                report = matching[0]
                if (report['result'] != 'PASS' or report['rows'] != manifest['rows']
                        or not isinstance(manifest['export_id'], str) or not manifest['export_id']
                        or report['export_id'] != manifest['export_id']
                        or report['source_logical_sha256'] != report['bundle_logical_sha256']):
                    raise ValueError('bridge audit does not match source')
                args.bridge_receipt = {'wiki': args.wiki, 'start': manifest['start_utc'],
                                       'end': manifest['end_utc'], 'rows': manifest['rows'],
                                       'logical_sha256': report['source_logical_sha256']}
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            parser.error('invalid or mismatched audit evidence')
    args.sources = []
    if args.bootstrap:
        try:
            args.scope_start, args.tx = _stamp(args.scope_start), _stamp(args.tx)
            if args.scope_start >= args.tx or args.tx > utc_now():
                raise ValueError('invalid bounds')
            for pattern in args.bootstrap:
                matches = sorted(glob.glob(pattern))
                if not matches:
                    raise ValueError('snapshot pattern has no files')
                for match in matches:
                    path = Path(match).resolve()
                    if not path.is_file() or path.suffix.lower() != '.sqlite':
                        raise ValueError('snapshot must be a SQLite file')
                    if path not in args.sources:
                        args.sources.append(path)
        except (ValueError, OSError):
            parser.error('invalid snapshot files or UTC bootstrap bounds')
    return args


def _log(wiki, state, store=None, worker=None, kafka_records=0, *, phase=None, error_class=None):
    record = {'at': _iso(utc_now()), 'wiki': wiki, 'state': state,
              'kafka_records': kafka_records}
    if phase is not None:
        record['phase'] = phase
    if error_class is not None:
        record['error_class'] = error_class
    if store is not None:
        try:
            scope, tx = store.frontier(wiki)
            record.update(scope_start=_iso(scope), tx=_iso(tx))
        except KeyError:
            pass
    record.update(getattr(worker, 'counters', {}))
    print(json.dumps(record, sort_keys=True), flush=True)


def main(argv=None):
    args = _arguments(argv)
    root = args.data_root.resolve()
    directory = root / args.wiki
    kafka_records = 0
    worker = None
    phase = 'store_opening'
    _log(args.wiki, 'starting', phase=phase)
    try:
        with ExitStack() as stack:
            store = stack.enter_context(ContinuityStore(directory / 'canonical.sqlite'))
            if args.sources:
                phase = 'bootstrap'
                store.bootstrap_sources(args.wiki, args.scope_start, args.tx, args.sources,
                                        receipts=args.snapshot_receipts)
                _log(args.wiki, 'bootstrapped', store)
            phase = 'frontier_read'
            store.frontier(args.wiki)
            session = stack.enter_context(closing(requests.Session()))
            phase = 'worker_opening'
            _log(args.wiki, phase)
            worker = stack.enter_context(ContinuityWorker(
                directory / 'worker', store, session, clock=utc_now,
                api_lock_dir=args.api_lock_dir or root,
                **({'drain': True} if args.drain else {}),
                **({'page_ids': True} if args.recentchanges_page_ids else {})))
            adapter = None
            if args.kafka_bootstrap:
                phase = 'kafka_connecting'
                _log(args.wiki, phase)
                options = {'ipv4_loopback': True} if args.kafka_ipv4_loopback else {}
                consumer = create_consumer(args.kafka_bootstrap, **options)
                stack.callback(consumer.close)
                adapter = KafkaContinuityConsumer(consumer, store, args.topic, args.wiki)
                phase = 'kafka_initializing'
                _log(args.wiki, phase)
                adapter.initialize()
                _log(args.wiki, 'kafka_ready')
            bridge_path = args.bridge_path
            rc_deadline = time.monotonic()
            first_poll = first_work = True
            drain_report = None
            while True:
                phase = 'frontier_read'
                previous = store.frontier(args.wiki)[1]
                remaining = max(0, rc_deadline - time.monotonic())
                if adapter is None and remaining > 0:
                    time.sleep(min(60, remaining))
                    continue
                if adapter is not None:
                    try:
                        phase = 'kafka_polling'
                        if first_poll:
                            _log(args.wiki, phase)
                        timeout_ms = min(1000, math.ceil(remaining * 1000))
                        kafka_records += adapter.poll_once(timeout_ms=timeout_ms)
                        if first_poll:
                            _log(args.wiki, 'kafka_polled', kafka_records=kafka_records)
                            first_poll = False
                        if store.frontier(args.wiki)[1] < previous:
                            rc_deadline = time.monotonic()
                    except ContinuityConflict:
                        _log(args.wiki, 'reconciliation', store, worker, kafka_records)
                        if args.drain:
                            _log(args.wiki, 'drain_blocked', store, worker, kafka_records)
                            drain_report = 'drain_blocked'
                        if args.once:
                            return 1
                        time.sleep(args.poll_seconds)
                        continue
                if args.drain:
                    drain_state = worker.drain_state(args.wiki)
                    if drain_state != drain_report:
                        _log(args.wiki, drain_state, store, worker, kafka_records)
                        drain_report = drain_state
                    if drain_state != 'drain_pending':
                        if time.monotonic() >= rc_deadline:
                            rc_deadline = time.monotonic() + args.poll_seconds
                        continue
                if time.monotonic() < rc_deadline:
                    continue
                phase = 'bridge_reuse' if bridge_path is not None else 'rc_step'
                if first_work:
                    _log(args.wiki, phase, kafka_records=kafka_records)
                    first_work = False
                if bridge_path is not None:
                    state = worker.reuse_bridge(args.wiki, bridge_path, receipt=args.bridge_receipt)
                    if state != 'reconciliation':
                        bridge_path = None
                else:
                    state = worker.step(args.wiki)
                _log(args.wiki, state, store, worker, kafka_records)
                if state in {'snapshot_required', 'missing_revision'}:
                    return 1
                if args.once:
                    return int(state == 'reconciliation')
                if state == 'retry':
                    delay = worker.retry_seconds(args.wiki)
                    rc_deadline = time.monotonic() + (delay if delay > 0 else EXPIRED_RETRY_SECONDS)
                elif state == 'waiting' or (state == 'reconciliation'
                                            and store.frontier(args.wiki)[1] == previous):
                    rc_deadline = time.monotonic() + args.poll_seconds
                elif state == 'advanced' and not args.drain and (utc_now() - store.frontier(args.wiki)[1]
                                              <= worker.settle + worker.interval):
                    rc_deadline = time.monotonic() + args.poll_seconds
    except KeyboardInterrupt:
        _log(args.wiki, 'stopped', worker=worker, kafka_records=kafka_records)
        return 0
    except (ValueError, KeyError, OSError, sqlite3.Error, BridgeError,
            KafkaContinuityError, KafkaError, requests.RequestException) as error:
        _log(args.wiki, 'error', worker=worker, kafka_records=kafka_records,
             phase=phase, error_class=type(error).__name__)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
