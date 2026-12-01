"""Two-run EKS lab canary for a persistent collector ledger and PostgreSQL.

This uses its own short-retention Kafka topic and shadow database. It does not
write to the production topic or prove coverage, source completeness or cutover.
"""
import json
import os
import re
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

SOURCE = 'https://stream.wikimedia.org/v2/stream/recentchange'
SCHEMA = 'wp_shadow_recovery'


@dataclass(frozen=True)
class Configuration:
    phase: str
    bootstrap: str
    cluster: str
    dsn: str
    directory: str = '/shadow'


def configuration(env):
    from psycopg.conninfo import conninfo_to_dict

    try:
        phase, bootstrap, cluster, dsn = (env[key] for key in
                                          ('SHADOW_PHASE', 'SHADOW_KAFKA_BOOTSTRAP',
                                           'SHADOW_CLUSTER_ID', 'HISTORY_PG_DSN'))
        config = conninfo_to_dict(dsn)
        if (phase not in {'seed', 'verify', 'crash', 'gap', 'gap-seed', 'gap-resume'}
                or bootstrap not in {'kafka:9092', 'localhost:9092'}
                or not re.fullmatch(r'[A-Za-z0-9_-]{22}', cluster)
                or (config.get('host'), config.get('port', '5432'), config.get('dbname'), config.get('user')) !=
                   ('127.0.0.1', '5432', 'wikipulse_shadow_test', 'postgres')
                or set(config) - {'host', 'port', 'dbname', 'user'}):
            raise ValueError('invalid shadow recovery configuration')
        return Configuration(phase, bootstrap, cluster, dsn)
    except (KeyError, TypeError, ValueError):
        raise ValueError('invalid shadow recovery configuration') from None


def _topic_identity(admin, topic):
    from confluent_kafka import TopicCollection

    desc = admin.describe_topics(TopicCollection([topic]))[topic].result(10)
    if len(desc.partitions) != 1 or desc.partitions[0].id != 0:
        raise ValueError('unexpected canary topic partitions')
    return str(desc.topic_id).replace('+', '-').replace('/', '_')


def _observe(config, identity, ledger_path, *, on_snapshot):
    import requests
    from kafka import KafkaProducer

    from ingestion.collector.app.checkpoint import CheckpointError
    from ingestion.collector.app.collector import Collector, run_collector
    from ingestion.collector.app.history_live_observations import (
        LiveObservations,
        read_current_ack_snapshot,
    )

    stop, session = threading.Event(), requests.Session()
    producer = KafkaProducer(bootstrap_servers=config.bootstrap, acks='all', retries=5, max_block_ms=1000)
    try:
        with LiveObservations(ledger_path, **identity, ack_telemetry=True) as log:
            collector = Collector(producer, identity['topic'], observations=log)
            thread = threading.Thread(target=run_collector, args=(collector, session, SOURCE, stop), daemon=True)
            thread.start()
            try:
                deadline = time.monotonic() + 35
                while time.monotonic() < deadline:
                    try:
                        snapshot = read_current_ack_snapshot(ledger_path, **identity)
                    except CheckpointError:
                        snapshot = None
                    if snapshot and snapshot['status'] == 'observed' and snapshot['vector'].get('0', 0) > 0:
                        on_snapshot(snapshot)
                        return {'epoch': snapshot['epoch'], 'ack': snapshot['vector']['0'],
                                'gaps': len(snapshot['gaps'])}
                    time.sleep(.2)
                raise ValueError('live ACK unavailable')
            finally:
                stop.set()
                thread.join(8)
                if thread.is_alive():
                    raise ValueError('collector did not stop')
    finally:
        session.close()
        producer.close(timeout=5)


def _import_snapshot(db, path, identity, snapshot, *, wiki='viwiki'):
    from ingestion.collector.app.history_pg_monotonic import (
        MonotonicCoordinator,
        import_collector_ack,
    )

    import_collector_ack(MonotonicCoordinator(db), wiki, path, **identity)
    row = db.execute('SELECT status,epoch,vector FROM policy2_collector_ack WHERE wiki=%s', (wiki,)).fetchone()
    if (not row or row[0] != 'observed' or row[1] != snapshot['epoch'] or type(row[2]) is not dict
            or any(type(row[2].get(key)) is not int or row[2][key] < offset
                   for key, offset in snapshot['vector'].items())):
        raise ValueError('ACK import did not preserve current epoch and offsets')


def _consume_to_ack(worker, store, target, *, max_polls=15):
    if type(target) is not int or target <= 0 or type(max_polls) is not int or max_polls < 1:
        raise ValueError('invalid ACK target')
    worker.initialize()
    total = 0
    for _ in range(max_polls):
        if store.checkpoints().get(0, -1) >= target:
            return total
        total += worker.poll_once(timeout_ms=500, max_records=1000)
    if store.checkpoints().get(0, -1) < target:
        raise ValueError('Kafka checkpoint did not reach ACK target')
    return total


def _select_recoverable_gap(gaps, *, now):
    if not isinstance(gaps, list) or not gaps or now.tzinfo is None or now.utcoffset() != timedelta(0):
        raise ValueError('settled gap unavailable')
    try:
        gap = min(gaps, key=lambda item: item['start'])
        start, end, cause = gap['start'], gap['end'], gap['cause']
        if (not isinstance(start, datetime) or not isinstance(end, datetime)
                or start.tzinfo is None or end.tzinfo is None
                or start.utcoffset() != timedelta(0) or end.utcoffset() != timedelta(0)
                or cause not in {'sse_eof', 'sse_transport_error', 'collector_stopped'}
                or not now - timedelta(days=29) < start < end <= now - timedelta(seconds=120)):
            raise ValueError('settled gap unavailable')
        return start, min(end, start + timedelta(minutes=5)), end
    except (KeyError, TypeError, ValueError):
        raise ValueError('settled gap unavailable') from None


def _finish_gap_batch(db, wiki, dispatcher, frontier, end, expected_status, new_status,
                      *, progress_schema=SCHEMA, allow_fixture=False):
    """Atomically commit a shadow batch, release its dispatcher and store progress."""
    from psycopg import sql

    from ingestion.collector.app.history_pg_shadow_gap import _barrier, commit_shadow_gap

    child = db.execute('SELECT current_schema()').fetchone()[0]
    if (not isinstance(child, str) or not re.fullmatch(r'wp_shadow_[a-z0-9_]{1,53}', child)
            or not isinstance(progress_schema, str)
            or not re.fullmatch(r'wp_shadow_[a-z0-9_]{1,53}', progress_schema)
            or wiki not in {'enwiki', 'viwiki'} or expected_status not in {'preparing', 'partial'}
            or new_status not in {'partial', 'complete'}):
        raise ValueError('invalid shadow progress configuration')
    _barrier(db, wiki)
    with db.transaction():
        if commit_shadow_gap(db, wiki, allow_fixture=allow_fixture) != end:
            raise ValueError('gap frontier mismatch')
        dispatcher.release()
        row = db.execute(sql.SQL('''UPDATE {}.policy2_shadow_gap_progress SET frontier=%s,status=%s
            WHERE wiki=%s AND schema_name=%s AND frontier=%s AND status=%s RETURNING wiki''')
                         .format(sql.Identifier(progress_schema)),
                         (end, new_status, wiki, child, frontier, expected_status)).fetchone()
        if not row:
            raise ValueError('shadow gap progress changed')
    return end


def _exercise_actual_gap(db, config, metadata, identity, ledger_path, snapshot, admin, *, wiki, partial=False):
    """Repair one observed gap in a separate durable test schema using real RC."""
    import requests
    from psycopg import sql

    from ingestion.collector.app.history_continuity_kafka import create_consumer
    from ingestion.collector.app.history_kafka_admin_identity import KafkaAdminIdentityProbe
    from ingestion.collector.app.history_pg_egress import Policy2Dispatcher
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaConsumer, Policy2KafkaStore
    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator, read_observed
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap
    from ingestion.collector.app.history_pg_source import RecentChangesPageClient

    if wiki not in {'enwiki', 'viwiki'}:
        raise ValueError('unsupported wiki')
    start, end, observed_end = _select_recoverable_gap(snapshot['gaps'], now=datetime.now(timezone.utc))
    target_end = end
    if partial:
        end = start + (end - start) / 2
    suffix = uuid4().hex
    schema, role = 'wp_shadow_gap_' + suffix, 'wp_tx_' + suffix
    kafka_id = ('recovery-canary', config.cluster, metadata['topic_id'], metadata['topic'])
    old_checkpoint = Policy2KafkaStore(db, wiki, kafka_id).checkpoints()
    if set(old_checkpoint) != {0}:
        raise ValueError('canary checkpoint unavailable')
    print(json.dumps({'phase': 'gap_schema', 'schema': schema}), flush=True)
    db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
    try:
        db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
        store = MonotonicCoordinator(db)
        store.initialize()
        db.execute('INSERT INTO state(wiki,scope_start,tx) VALUES(%s,%s,%s)',
                   (wiki, metadata['tx'] - 86400, start.timestamp()))
        if partial:
            db.execute('''INSERT INTO wp_shadow_recovery.policy2_shadow_gap_progress
                (wiki,schema_name,gap_start,frontier,target_end,status) VALUES(%s,%s,%s,%s,%s,'preparing')''',
                       (wiki, schema, start.timestamp(), start.timestamp(), target_end.timestamp()))
        _import_snapshot(db, ledger_path, identity, snapshot, wiki=wiki)
        kafka_store = Policy2KafkaStore(db, wiki, kafka_id)
        kafka_store.initialize(old_checkpoint)
        for table in ('revisions', 'minutes', 'policy2_kafka_types'):
            db.execute(sql.SQL('INSERT INTO {} SELECT * FROM {}.{} WHERE wiki=%s')
                       .format(sql.Identifier(table), sql.Identifier(SCHEMA), sql.Identifier(table)), (wiki,))
        target = db.execute('SELECT vector FROM policy2_collector_ack WHERE wiki=%s', (wiki,)).fetchone()[0]['0']
        probe = KafkaAdminIdentityProbe(admin, instance=kafka_id[0], topic=kafka_id[3],
                                        expected_cluster=kafka_id[1], expected_topic_id=kafka_id[2],
                                        expected_partitions=(0,))
        consumer = create_consumer(config.bootstrap)
        try:
            _consume_to_ack(Policy2KafkaConsumer(consumer, kafka_store, probe), kafka_store, target)
        finally:
            consumer.close()
        job, = store.prepare_observed_gap(wiki, start.timestamp(), [end.timestamp()])
        dispatcher = Policy2Dispatcher(db, cooldown_seconds=1)
        dispatcher.initialize()
        dispatcher.register()
        dispatcher.open_batch(wiki)
        lease = store.claim('gap-canary', lease_seconds=180)
        if lease is None or lease.id != job:
            raise ValueError('gap lease unavailable')
        pages = 0
        with requests.Session() as session:
            client = RecentChangesPageClient(session)
            while pages < 10:
                dispatcher.dispatch_recentchanges(job, lease.token, 'gap-canary', client)
                pages += 1
                if db.execute('SELECT status FROM backfill_jobs WHERE id=%s', (job,)).fetchone() == ('complete',):
                    break
                time.sleep(1.1)
            else:
                raise ValueError('gap page limit reached')
        dispatcher.close_batch(wiki)
        staged, pages_with_ids = db.execute('''SELECT count(*),count(p.page_id) FROM backfill_observations o
            LEFT JOIN policy2_backfill_page_ids p ON p.job_id=o.job_id AND p.revision_id=o.revision_id
            WHERE o.job_id=%s''', (job,)).fetchone()
        install_shadow_advancer(db, role)
        if partial:
            _finish_gap_batch(db, wiki, dispatcher, start.timestamp(), end.timestamp(), 'preparing', 'partial')
        else:
            if commit_shadow_gap(db, wiki) != end.timestamp():
                raise ValueError('gap frontier mismatch')
            dispatcher.release()
        result = read_observed(db, wiki, start.timestamp(), end.timestamp())
        if result[1] != end.timestamp() or result[3] < staged:
            raise ValueError('gap reader mismatch')
        return {'wiki': wiki, 'source': 'recentchanges', 'pages': pages, 'staged_revisions': staged,
                'page_ids_present': pages_with_ids,
                'frontier_advanced': True, 'partial_gap': end < observed_end, 'coverage_proven': False,
                'schema': schema, 'gap_start': start.timestamp(), 'frontier': end.timestamp(),
                'target_end': target_end.timestamp()}
    finally:
        db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(SCHEMA)))


def _resume_actual_gap(db, config, metadata, identity, ledger_path, snapshot, admin, progress):
    """Continue the same bounded gap after a clean dispatcher shutdown."""
    import requests
    from psycopg import sql

    from ingestion.collector.app.history_continuity_kafka import create_consumer
    from ingestion.collector.app.history_kafka_admin_identity import KafkaAdminIdentityProbe
    from ingestion.collector.app.history_pg_egress import Policy2Dispatcher
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaConsumer, Policy2KafkaStore
    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator, read_observed
    from ingestion.collector.app.history_pg_source import RecentChangesPageClient

    wiki, schema = progress.get('wiki'), progress.get('schema')
    start, frontier, end = (progress.get(key) for key in ('gap_start', 'frontier', 'target_end'))
    if (wiki not in {'enwiki', 'viwiki'} or not isinstance(schema, str)
            or not re.fullmatch(r'wp_shadow_gap_[0-9a-f]{32}', schema)
            or any(type(value) not in (int, float) for value in (start, frontier, end))
            or not start < frontier <= end <= start + 300):
        raise ValueError('invalid shadow gap progress')
    try:
        db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
        store = MonotonicCoordinator(db)
        store.initialize()
        state = db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone()
        if state == (float(end),) and progress.get('status') == 'complete':
            return {'wiki': wiki, 'already_complete': True, 'frontier_advanced': False}
        if progress.get('status') != 'partial' or state != (float(frontier),):
            raise ValueError('shadow gap frontier changed')
        _import_snapshot(db, ledger_path, identity, snapshot, wiki=wiki)
        kafka_id = ('recovery-canary', config.cluster, metadata['topic_id'], metadata['topic'])
        kafka_store = Policy2KafkaStore(db, wiki, kafka_id)
        target = db.execute('SELECT vector FROM policy2_collector_ack WHERE wiki=%s', (wiki,)).fetchone()[0]['0']
        probe = KafkaAdminIdentityProbe(admin, instance=kafka_id[0], topic=kafka_id[3],
                                        expected_cluster=kafka_id[1], expected_topic_id=kafka_id[2],
                                        expected_partitions=(0,))
        consumer = create_consumer(config.bootstrap)
        try:
            _consume_to_ack(Policy2KafkaConsumer(consumer, kafka_store, probe), kafka_store, target)
        finally:
            consumer.close()
        job, = store.prepare_observed_gap(wiki, start, [end])
        dispatcher = Policy2Dispatcher(db, cooldown_seconds=1)
        dispatcher.initialize()
        dispatcher.register()
        dispatcher.open_batch(wiki)
        lease = store.claim('gap-canary', lease_seconds=180)
        if lease is None or lease.id != job:
            raise ValueError('gap lease unavailable')
        pages = 0
        with requests.Session() as session:
            client = RecentChangesPageClient(session)
            while pages < 10:
                dispatcher.dispatch_recentchanges(job, lease.token, 'gap-canary', client)
                pages += 1
                if db.execute('SELECT status FROM backfill_jobs WHERE id=%s', (job,)).fetchone() == ('complete',):
                    break
                time.sleep(1.1)
            else:
                raise ValueError('gap page limit reached')
        dispatcher.close_batch(wiki)
        staged, ids = db.execute('''SELECT count(*),count(p.page_id) FROM backfill_observations o
            LEFT JOIN policy2_backfill_page_ids p ON p.job_id=o.job_id AND p.revision_id=o.revision_id
            WHERE o.job_id=%s''', (job,)).fetchone()
        _finish_gap_batch(db, wiki, dispatcher, frontier, end, 'partial', 'complete')
        if read_observed(db, wiki, frontier, end)[1] != float(end):
            raise ValueError('gap reader mismatch')
        return {'wiki': wiki, 'source': 'recentchanges', 'pages': pages, 'staged_revisions': staged,
                'page_ids_present': ids, 'frontier_advanced': True, 'schema': schema, 'coverage_proven': False}
    finally:
        db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(SCHEMA)))


def _exercise_worker(db, config, metadata, identity, ledger_path, snapshot, admin):
    from kafka import TopicPartition

    from ingestion.collector.app.history_continuity_kafka import create_consumer
    from ingestion.collector.app.history_kafka_admin_identity import KafkaAdminIdentityProbe
    from ingestion.collector.app.history_live_observations import _identity
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaConsumer, Policy2KafkaStore
    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    kafka_id = ('recovery-canary', config.cluster, metadata['topic_id'], metadata['topic'])
    probe = KafkaAdminIdentityProbe(admin, instance=kafka_id[0], topic=kafka_id[3],
                                    expected_cluster=kafka_id[1], expected_topic_id=kafka_id[2],
                                    expected_partitions=(0,))
    db.execute('''INSERT INTO state(wiki,scope_start,tx) VALUES('enwiki',%s,%s)
                  ON CONFLICT(wiki) DO NOTHING''', (metadata['tx'] - 86400, metadata['tx']))
    results = []
    for wiki in ('enwiki', 'viwiki'):
        if db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone() != (float(metadata['tx']),):
            raise ValueError('shadow frontier changed')
        _import_snapshot(db, ledger_path, identity, snapshot, wiki=wiki)
        target = db.execute('SELECT vector FROM policy2_collector_ack WHERE wiki=%s', (wiki,)).fetchone()[0]['0']
        consumer = create_consumer(config.bootstrap)
        try:
            part = TopicPartition(metadata['topic'], 0)
            table = db.execute("SELECT to_regclass('policy2_kafka_streams')").fetchone()[0]
            known = table is not None and db.execute('SELECT 1 FROM policy2_kafka_streams WHERE wiki=%s',
                                                     (wiki,)).fetchone()
            store = Policy2KafkaStore(db, wiki, kafka_id)
            if not known:
                if consumer.beginning_offsets([part])[part] != 0:
                    raise ValueError('canary beginning offset is no longer available')
                store.initialize({0: 0})
            worker = Policy2KafkaConsumer(consumer, store, probe)
            records = _consume_to_ack(worker, store, target)
            results.append({'wiki': wiki, 'records': records, 'ack_checkpoint_met': True})
        finally:
            consumer.close()
    if db.execute("SELECT to_regclass('policy2_shadow_advancer')").fetchone()[0] is None:
        install_shadow_advancer(db, 'wp_tx_' + metadata['run_id'])
    else:
        MonotonicCoordinator(db).initialize()
    for item in results:
        status, frontier = db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)',
                                      (item['wiki'], _identity(**identity), *kafka_id)).fetchone()
        if status != 'unknown' or frontier != float(metadata['tx']):
            raise ValueError('shadow frontier did not hold without connection evidence')
        item['frontier_held'] = True
    return results


def run(config):
    import psycopg
    from confluent_kafka.admin import AdminClient
    from kafka.admin import KafkaAdminClient, NewTopic

    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

    directory = Path(config.directory)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError('shadow volume unavailable')
    meta_path, ledger_path = directory / 'recovery.json', directory / 'collector.sqlite'
    if meta_path.is_symlink() or ledger_path.is_symlink():
        raise ValueError('invalid shadow paths')
    admin = AdminClient({'bootstrap.servers': config.bootstrap})
    if admin.describe_cluster().result(10).cluster_id != config.cluster:
        raise ValueError('unexpected Kafka cluster')
    with psycopg.connect(config.dsn, autocommit=True) as db:
        if config.phase == 'seed':
            if meta_path.exists() or ledger_path.exists() or db.execute(
                    'SELECT 1 FROM pg_namespace WHERE nspname=%s', (SCHEMA,)).fetchone():
                raise ValueError('shadow state already exists')
            topic, run_id = 'wikipulse.ack-canary.' + uuid4().hex, uuid4().hex
            print(json.dumps({'phase': 'topic_candidate', 'topic': topic}), flush=True)
            kafka_admin = KafkaAdminClient(bootstrap_servers=config.bootstrap)
            try:
                result = kafka_admin.create_topics([NewTopic(topic, 1, 1, topic_configs={'retention.ms': '600000'})])
                if len(result.topic_errors) != 1 or result.topic_errors[0][0] != topic or result.topic_errors[0][1] != 0:
                    raise ValueError('canary topic creation failed')
            finally:
                kafka_admin.close()
            topic_id = _topic_identity(admin, topic)
            db.execute('CREATE SCHEMA wp_shadow_recovery')
            db.execute('SET search_path TO wp_shadow_recovery')
            MonotonicCoordinator(db).initialize()
            tx = int(time.time()) - 120
            db.execute('INSERT INTO state(wiki,scope_start,tx) VALUES(%s,%s,%s)', ('viwiki', tx - 86400, tx))
            identity = dict(source=SOURCE, broker=config.bootstrap, topic=topic, run_id=run_id)
            observed = _observe(config, identity, ledger_path,
                                on_snapshot=lambda snap: _import_snapshot(db, ledger_path, identity, snap))
            if db.execute("SELECT tx FROM state WHERE wiki='viwiki'").fetchone() != (float(tx),):
                raise ValueError('shadow frontier changed')
            metadata = dict(topic=topic, topic_id=topic_id, cluster=config.cluster, run_id=run_id,
                            tx=tx, epoch=observed['epoch'], ack=observed['ack'])
            with meta_path.open('x', encoding='utf-8') as file:
                json.dump(metadata, file, sort_keys=True)
                file.flush()
                os.fsync(file.fileno())
            return {'phase': 'seed', 'ack_recorded': True, 'ack_imported': True,
                    'tx_unchanged': True, 'coverage_proven': False}
        if not meta_path.is_file() or not ledger_path.is_file():
            raise ValueError('shadow state unavailable')
        metadata = json.loads(meta_path.read_text(encoding='utf-8'))
        if (set(metadata) != {'topic', 'topic_id', 'cluster', 'run_id', 'tx', 'epoch', 'ack'}
                or not re.fullmatch(r'wikipulse\.ack-canary\.[0-9a-f]{32}', metadata['topic'])
                or not re.fullmatch(r'[0-9a-f]{32}', metadata['run_id'])
                or not re.fullmatch(r'[0-9a-f]{32}', metadata['epoch'])
                or metadata['cluster'] != config.cluster or type(metadata['tx']) is not int
                or type(metadata['ack']) is not int or metadata['ack'] <= 0
                or _topic_identity(admin, metadata['topic']) != metadata['topic_id']):
            raise ValueError('shadow identity unavailable')
        db.execute('SET search_path TO wp_shadow_recovery')
        MonotonicCoordinator(db).initialize()
        if db.execute("SELECT tx FROM state WHERE wiki='viwiki'").fetchone() != (float(metadata['tx']),):
            raise ValueError('shadow frontier changed')
        ack_table = db.execute("SELECT to_regclass('policy2_collector_ack')").fetchone()[0]
        prior = (db.execute("SELECT epoch FROM policy2_collector_ack WHERE wiki='viwiki'").fetchone()
                 if ack_table is not None else None)
        identity = dict(source=SOURCE, broker=config.bootstrap, topic=metadata['topic'], run_id=metadata['run_id'])
        worker_results = []
        gap_results = []
        if config.phase in {'gap-seed', 'gap-resume'}:
            db.execute('''CREATE TABLE IF NOT EXISTS policy2_shadow_gap_progress (
                wiki TEXT PRIMARY KEY,schema_name TEXT NOT NULL,gap_start DOUBLE PRECISION NOT NULL,
                frontier DOUBLE PRECISION NOT NULL,target_end DOUBLE PRECISION NOT NULL,status TEXT NOT NULL)''')
            count = db.execute('SELECT count(*) FROM policy2_shadow_gap_progress').fetchone()[0]
            if config.phase == 'gap-seed' and count:
                raise ValueError('shadow gap progress already exists')
            if config.phase == 'gap-resume' and count != 2:
                raise ValueError('shadow gap progress unavailable')
        def on_snapshot(snapshot):
            worker_results.extend(_exercise_worker(db, config, metadata, identity, ledger_path, snapshot, admin))
            if config.phase in {'gap', 'gap-seed'}:
                for wiki in ('enwiki', 'viwiki'):
                    result = _exercise_actual_gap(db, config, metadata, identity, ledger_path, snapshot,
                                                  admin, wiki=wiki, partial=config.phase == 'gap-seed')
                    gap_results.append(result)
            elif config.phase == 'gap-resume':
                for wiki in ('enwiki', 'viwiki'):
                    row = db.execute('''SELECT wiki,schema_name,gap_start,frontier,target_end,status
                        FROM policy2_shadow_gap_progress WHERE wiki=%s''', (wiki,)).fetchone()
                    if not row:
                        raise ValueError('shadow gap progress unavailable')
                    progress = dict(zip(('wiki', 'schema', 'gap_start', 'frontier', 'target_end', 'status'),
                                        row, strict=True))
                    gap_results.append(_resume_actual_gap(db, config, metadata, identity, ledger_path,
                                                          snapshot, admin, progress))
            if config.phase == 'crash':
                print(json.dumps({'phase': 'crash', 'worker': worker_results, 'intentional_exit': 73,
                                  'tx_unchanged': True, 'coverage_proven': False}), flush=True)
                os._exit(73)
        observed = _observe(config, identity, ledger_path, on_snapshot=on_snapshot)
        if (observed['epoch'] == metadata['epoch'] or prior and prior[0] == observed['epoch']
                or observed['ack'] <= metadata['ack'] or observed['gaps'] < 1):
            raise ValueError('ledger recovery did not preserve ACK and reconnect gap')
        if db.execute("SELECT tx FROM state WHERE wiki='viwiki'").fetchone() != (float(metadata['tx']),):
            raise ValueError('shadow frontier changed')
        return {'phase': config.phase, 'ledger_recovered': True, 'new_ack': True, 'ack_imported': True,
                'worker': worker_results, 'gap': gap_results, 'recorded_gaps_present': True, 'crash_gap_inferred': False,
                'tx_unchanged': True, 'coverage_proven': False}


def main():
    try:
        print(json.dumps(run(configuration(os.environ))), flush=True)
        return 0
    except Exception as error:
        print(f'shadow recovery stopped: {type(error).__name__}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
