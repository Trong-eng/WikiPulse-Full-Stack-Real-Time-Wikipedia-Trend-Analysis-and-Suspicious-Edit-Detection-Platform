"""Run the two continuity workers against an explicitly transferred Ohio canonical."""

import argparse
import json
import os
import sys
import time
from datetime import datetime

import psycopg
import requests
from confluent_kafka.admin import AdminClient
from psycopg import sql

from ingestion.collector.app.checkpoint import CheckpointError
from ingestion.collector.app.history_continuity_kafka import create_consumer
from ingestion.collector.app.history_live_observations import read_observed_gaps
from ingestion.collector.app.history_kafka_admin_identity import KafkaAdminIdentityProbe
from ingestion.collector.app.history_pg_eks_shadow import gap_recovery_since
from ingestion.collector.app.history_pg_eks_shadow_repair import Repair
from ingestion.collector.app.history_pg_eks_viwiki_gap import commit_viwiki_gap
from ingestion.collector.app.history_pg_frontier_repair import FrontierRepair
from ingestion.collector.app.history_pg_historical_ack import import_historical_ack_at_frontier
from ingestion.collector.app.history_pg_invalid import InvalidRecordRepair, resolved_invalid
from ingestion.collector.app.history_pg_kafka import (
    KafkaCheckpointSafetyError,
    KafkaPartitionStalls,
    Policy2KafkaConsumer,
    Policy2KafkaStore,
)
from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator, import_collector_ack
from ingestion.collector.app.history_pg_retained_gap import (
    COOLDOWN,
    repair_once,
    retained_gap_tables,
)
from ingestion.collector.app.history_pg_shadow_advance import VIWIKI_CUTOVER_SCHEMA, _advance_body
from ingestion.collector.app.history_pg_source import RecentChangesPageClient
from ingestion.collector.app.history_pg_sse_tail import KafkaTailReader, SourceTailVerifier

SCHEMAS = {'viwiki': VIWIKI_CUTOVER_SCHEMA, 'enwiki': 'wp_shadow_p4_enwiki_20261204'}
SOURCE = {'source': 'https://stream.wikimedia.org/v2/stream/recentchange',
          'broker': 'kafka:9092', 'topic': 'wikipedia.recentchange.raw', 'run_id': 'dev'}
LEDGER = '/var/lib/wikipulse/collector/observations.sqlite'


def open_transferred_state(db, worker, wiki='viwiki', *, frontier_recovery=False):
    history, _ = retained_gap_tables(wiki)
    schema = SCHEMAS[wiki]
    db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
    acquired, = db.execute('SELECT pg_try_advisory_lock(hashtextextended(%s,0))',
                           (f'wikipulse-ohio-{wiki}-{worker}',)).fetchone()
    if not acquired:
        raise ValueError('another wiki worker already has this role')
    if db.execute('SELECT current_database()').fetchone() != ('continuity',):
        raise ValueError('a transferred Ohio continuity database is required')
    store = MonotonicCoordinator(db)
    store.initialize()
    state = db.execute('SELECT wiki,scope_start,tx FROM state').fetchall()
    identity = db.execute('SELECT instance_id,cluster_id,topic_id,topic_name FROM policy2_kafka_streams '
                          'WHERE wiki=%s', (wiki,)).fetchone()
    if db.execute('SELECT to_regclass(%s)', (history,)).fetchone() != (None,):
        retained = db.execute(f'SELECT start_time,end_time FROM {history} WHERE wiki=%s', (wiki,)).fetchone()
        fence = db.execute('SELECT frontier,query_start,query_end,batch_id FROM reconciliation_fences WHERE wiki=%s',
                           (wiki,)).fetchone()
        if (len(state) != 1 or not retained or state[0][0] != wiki or not identity or identity[3] != SOURCE['topic']
                or not db.execute('SELECT identity FROM policy2_collector_source WHERE wiki=%s', (wiki,)).fetchone()):
            raise ValueError('retained history or Ohio identity is unavailable')
        if frontier_recovery:
            if state[0][2] < retained[0] or db.execute("SELECT to_regprocedure('policy2_frontier_commit()')").fetchone() == (None,):
                raise ValueError('Ohio frontier recovery migration is required')
        elif state[0][2] != retained[0] or fence != (retained[0], state[0][1], retained[0], None):
            raise ValueError('retained history or Ohio identity is unavailable')
        return store, identity, True
    if wiki != 'viwiki':
        raise ValueError('retained history configuration is required')
    receipt = db.execute('SELECT scope_start,target_tx,topic_id,ledger_id FROM phase4_bridge_scope '
                         'WHERE singleton').fetchone()
    if not receipt or len(state) != 1 or state[0][:2] != (wiki, receipt[0]) or state[0][2] < receipt[1]:
        raise ValueError('the viwiki transfer receipt is incomplete')
    if (not identity or identity[2:] != (receipt[2], SOURCE['topic'])
            or db.execute('SELECT identity FROM policy2_collector_source WHERE wiki=%s',
                          (wiki,)).fetchone() != (receipt[3],)):
        raise ValueError('transferred source identity is unavailable')
    expected = _advance_body(sql.Identifier(VIWIKI_CUTOVER_SCHEMA).as_string(db))
    advance_source = db.execute("SELECT prosrc FROM pg_proc WHERE oid=to_regprocedure("
                                "'policy2_shadow_advance(text,text,text,text,text,text)')").fetchone()
    if advance_source != (expected,):
        raise ValueError('continuity committer requires the Ohio LIVE guard')
    if worker == 'repair' and db.execute("SELECT to_regprocedure('phase4_commit_viwiki_gap()')").fetchone() == (None,):
        raise ValueError('the checked viwiki gap committer is unavailable')
    return store, identity, False


def kafka_loop(store, identity, wiki='viwiki', *, since=None):
    kafka_store = Policy2KafkaStore(store.db, wiki, identity,
                                   quarantine_invalid=os.environ.get('HISTORY_PG_RECOVER_INVALID_KAFKA') == '1')
    partitions = tuple(sorted(kafka_store.checkpoints()))
    probe = KafkaAdminIdentityProbe(AdminClient({'bootstrap.servers': SOURCE['broker']}),
                                    instance=identity[0], topic=identity[3],
                                    expected_cluster=identity[1], expected_topic_id=identity[2],
                                    expected_partitions=partitions)
    report, records = time.monotonic(), 0
    next_ack_poll = 0.0
    while True:
        consumer = create_consumer(SOURCE['broker'])
        watch = KafkaPartitionStalls()
        next_progress_poll = 0.0
        try:
            worker = Policy2KafkaConsumer(consumer, kafka_store, probe)
            worker.initialize()
            while True:
                if time.monotonic() >= next_ack_poll:
                    import_collector_ack(store, wiki, LEDGER, gap_recovery_since=since, **SOURCE)
                    next_ack_poll = time.monotonic() + 15
                count = worker.poll_once(timeout_ms=1000, max_records=500)
                records += count
                now = time.monotonic()
                if now < next_progress_poll:
                    continue
                progress = worker.partition_progress()
                next_progress_poll = now + 10
                if now >= report:
                    print(json.dumps({'wiki': wiki, 'worker': 'kafka', 'records': records,
                                      'checkpoint': {part: offsets[0] for part, offsets in progress.items()},
                                      'backlog': {part: end - checkpoint
                                                  for part, (checkpoint, end) in progress.items()}}), flush=True)
                    report, records = now + 30, 0
                stalled = watch.observe(progress, now=now)
                if stalled:
                    print(json.dumps({'wiki': wiki, 'worker': 'kafka', 'status': 'reopen_from_checkpoint',
                                      'stalled_partitions': stalled}), flush=True)
                    break
        finally:
            consumer.close()


def confirmed_collector_gap(start, end):
    try:
        signals = read_observed_gaps(LEDGER, **SOURCE)
    except CheckpointError:
        return False
    for gap in signals['gaps']:
        if gap['end'] is None:
            continue
        gap_start, gap_end = (datetime.fromisoformat(gap[key]).timestamp() for key in ('start', 'end'))
        if gap_start <= start < end <= gap_end:
            return True
    return False


def import_needed_closed_ack(db, wiki):
    ack_status = import_historical_ack_at_frontier(db, wiki, LEDGER, **SOURCE)
    observed = db.execute('''SELECT g.end_time FROM policy2_observed_gaps g JOIN state s USING(wiki)
                         WHERE s.wiki=%s AND g.start_time<=s.tx AND s.tx<g.end_time LIMIT 2''',
                          (wiki,)).fetchall()
    if len(observed)==1:
        return import_historical_ack_at_frontier(db, wiki, LEDGER, gap_end=observed[0][0], **SOURCE)
    return ack_status


def repair_loop(db, *, retained, wiki='viwiki', auto_recovery=False, paused=False, frontier_recovery=False):
    if not retained:
        dispatcher_key = bytes.fromhex(os.environ['HISTORY_GAP_DISPATCHER_KEY'])
        if len(dispatcher_key) != 32:
            raise ValueError('invalid viwiki gap dispatcher key')
        repair = Repair(db, wiki, commit_gap=commit_viwiki_gap, dispatcher_key=dispatcher_key)
    previous = None
    previous_ack = None
    next_archive_check = 0.0
    recover_invalid = frontier_recovery and os.environ.get('HISTORY_PG_RECOVER_INVALID_KAFKA') == '1'
    common_recentchanges = frontier_recovery and os.environ.get('HISTORY_PG_FRONTIER_COMMON_RC') == '1'
    verify_tail = None
    if frontier_recovery and not common_recentchanges and os.environ.get('HISTORY_PG_AUTO_VERIFY_SSE_TAIL') == '1':
        identity, = db.execute('SELECT instance_id,cluster_id,topic_id,topic_name FROM policy2_kafka_streams '
                               'WHERE wiki=%s', (wiki,)).fetchall()
        partitions = tuple(sorted(Policy2KafkaStore(db, wiki, identity).checkpoints()))
        probe = KafkaAdminIdentityProbe(AdminClient({'bootstrap.servers': SOURCE['broker']}),
                                        instance=identity[0], topic=identity[3], expected_cluster=identity[1],
                                        expected_topic_id=identity[2], expected_partitions=partitions)
        def resolve(partition, offset, payload):
            return resolved_invalid(db, wiki, identity[2], partition, offset, payload)

        reader = KafkaTailReader(SOURCE['broker'], wiki, identity, probe,
                                 resolve_invalid=resolve if recover_invalid else None)
        verify_tail = SourceTailVerifier(db, wiki, LEDGER, SOURCE, reader)
    with requests.Session() as session:
        client = RecentChangesPageClient(session)
        invalid = InvalidRecordRepair(db, wiki) if recover_invalid else None
        frontier = FrontierRepair(db, wiki, client, confirm_gap=confirmed_collector_gap,
                                  verify_tail=verify_tail, common_recentchanges=common_recentchanges) if frontier_recovery else None
        while True:
            if paused:
                status = 'paused'
            elif frontier is not None:
                now = time.monotonic()
                if (os.environ.get('HISTORY_PG_IMPORT_HISTORICAL_ACK') == '1'
                        and now >= next_archive_check):
                    ack_status = import_needed_closed_ack(db, wiki)
                    if ack_status != previous_ack:
                        print(json.dumps({'wiki': wiki, 'worker': 'repair', 'ack_status': ack_status}), flush=True)
                        previous_ack = ack_status
                    next_archive_check = now + 15
                status = invalid.tick(client) if invalid else None
                if status is None:
                    status = frontier.tick()
            elif retained:
                status = repair_once(db, client, wiki=wiki, auto_recovery=auto_recovery)
            else:
                status = repair.tick(client, may_request=True)[0]
            committed = status in {'gap_committed', 'frontier_rc_committed'}
            if status != previous or committed:
                tx, = db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone()
                print(json.dumps({'wiki': wiki, 'worker': 'repair', 'status': status, 'tx': tx}), flush=True)
                previous = status
            time.sleep(COOLDOWN if retained and committed else 2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('worker', choices=('kafka', 'repair'))
    parser.add_argument('--wiki', choices=SCHEMAS, default='viwiki')
    args = parser.parse_args()
    try:
        with psycopg.connect(os.environ['HISTORY_PG_DSN'], connect_timeout=10, autocommit=True) as db:
            frontier_recovery = os.environ.get('HISTORY_PG_FRONTIER_RECOVERY') == '1'
            store, identity, retained = open_transferred_state(db,args.worker,args.wiki,frontier_recovery=frontier_recovery)
            since = gap_recovery_since(args.wiki)
            if since is not None and not retained:
                raise ValueError('the Ohio rollout requires an existing retained gap')
            if args.worker == 'kafka':
                kafka_loop(store, identity, args.wiki, since=since)
            else:
                repair_loop(db, retained=retained, wiki=args.wiki, auto_recovery=since is not None,
                            paused=os.environ.get('HISTORY_PG_PAUSE_REPAIR') == '1',frontier_recovery=frontier_recovery)
    except Exception as exc:
        reason = str(exc) if isinstance(exc, KafkaCheckpointSafetyError) else type(exc).__name__
        print(f'{args.wiki} {args.worker} worker stopped: {reason}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
