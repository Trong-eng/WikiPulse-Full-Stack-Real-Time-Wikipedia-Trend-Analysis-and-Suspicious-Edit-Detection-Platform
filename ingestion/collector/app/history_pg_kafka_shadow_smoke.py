"""Bounded live Kafka smoke test using only a disposable local PostgreSQL database."""

import json
import os
import re
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from uuid import uuid4


def validate_shadow_dsn(dsn):
    from psycopg.conninfo import conninfo_to_dict

    try:
        config = conninfo_to_dict(dsn)
        if (config.get('host') != '127.0.0.1' or config.get('port', '5432') != '5432'
                or config.get('dbname') != 'wikipulse_shadow_test'):
            raise ValueError('wrong database')
    except Exception:
        raise ValueError('shadow database must be local and disposable') from None
    return True


def _run_worker(args):
    result = subprocess.run(args, capture_output=True, text=True, timeout=45)
    if result.returncode:
        for line in result.stderr.splitlines():
            if re.fullmatch(r'shadow worker stopped at [a-z_]+: [A-Za-z_][A-Za-z0-9_]*', line):
                print(line, file=sys.stderr)
        raise ValueError('shadow worker failed')
    return json.loads(result.stdout)


def _exercise_synthetic_advance(db, store, identity, bootstrap, role):
    """Use fabricated ACK/Gap evidence only in the disposable shadow database."""
    from ingestion.collector.app.history_live_observations import LiveObservations, _identity
    from ingestion.collector.app.history_pg_egress import Policy2Dispatcher
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore
    from ingestion.collector.app.history_pg_monotonic import import_collector_ack, read_observed
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap, merge_shadow_gap

    source = dict(source='https://synthetic.invalid/sse', broker=bootstrap,
                  topic=identity[3], run_id='synthetic-shadow')
    with tempfile.TemporaryDirectory(prefix='wikipulse-shadow-') as directory:
        for wiki in ('enwiki', 'viwiki'):
            tx = db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone()[0]
            checkpoints = Policy2KafkaStore(db, wiki, identity).checkpoints()
            with LiveObservations(os.path.join(directory, wiki + '.sqlite'), **source, ack_telemetry=True) as ledger:
                epoch = ledger.begin_epoch()
                with ledger.db:
                    ledger.db.execute('DELETE FROM observations')
                    ledger.db.execute("INSERT INTO observations(kind,observed_at) VALUES('sse_connected',?)",
                                      (datetime.fromtimestamp(tx - 1, timezone.utc).isoformat(),))
                ledger.record_ack_prefix(epoch, uuid4().hex, datetime.now(timezone.utc).isoformat(), None, None)
                with ledger.db:
                    ledger.db.execute('UPDATE ack_prefix SET vector=?',
                                      (json.dumps({str(k): v for k, v in checkpoints.items()}),))
                import_collector_ack(store, wiki, os.path.join(directory, wiki + '.sqlite'), **source)
            if wiki == 'viwiki':
                store.record_observed_gap(wiki, tx + 30, tx + 45, cause='sse_eof')
                job, = store.prepare_observed_gap(wiki, tx + 30, [tx + 45])
                dispatcher = Policy2Dispatcher(db, cooldown_seconds=1)
                dispatcher.initialize()
                dispatcher.register()
                dispatcher.open_batch(wiki)
                lease = store.claim('synthetic-shadow', lease_seconds=60)
                if lease is None or lease.id != job:
                    raise ValueError('synthetic gap lease unavailable')
                dispatcher.dispatch_page(job, lease.token, 'synthetic-shadow', lambda cursor: {
                    'cursor': None, 'complete': True, 'missing': 0,
                    'observations': [(2**62, tx + 31, 'edit', 1)],
                })
                dispatcher.close_batch(wiki, allow_fixture=True)
                if merge_shadow_gap(db, wiki, allow_fixture=True) != 1:
                    raise ValueError('synthetic gap merge failed')
        install_shadow_advancer(db, role)
        outcomes = []
        for wiki in ('enwiki', 'viwiki'):
            writer = Policy2KafkaStore(db, wiki, identity)
            checkpoints = writer.checkpoints()
            partition = next((part for part, offset in checkpoints.items() if offset > 0), None)
            if partition is None:
                raise ValueError('synthetic backlog test requires a nonzero offset')
            db.execute('UPDATE policy2_kafka_checkpoints SET next_offset=%s WHERE wiki=%s AND partition=%s',
                       (checkpoints[partition] - 1, wiki, partition))
            args = (wiki, _identity(**source), *identity)
            before = db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone()[0]
            backlog = db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)', args).fetchone()
            if backlog != ('backlog', before):
                raise ValueError('synthetic backlog did not hold frontier')
            db.execute('UPDATE policy2_kafka_checkpoints SET next_offset=%s WHERE wiki=%s AND partition=%s',
                       (checkpoints[partition], wiki, partition))
            status, after = db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)', args).fetchone()
            if status != 'advanced' or not 0 < after - before <= 300:
                raise ValueError('synthetic frontier did not advance safely')
            if wiki == 'viwiki':
                if after != before + 30 or db.execute(
                        'SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)', args).fetchone() != ('gap', after):
                    raise ValueError('synthetic gap did not hold frontier')
                db.execute('UPDATE policy2_collector_ack SET connected_at=to_timestamp(%s) WHERE wiki=%s',
                           (before + 45, wiki))
                db.execute('UPDATE policy2_collector_ack_epochs SET connected_at=to_timestamp(%s) WHERE wiki=%s',
                           (before + 45, wiki))
                if commit_shadow_gap(db, wiki, allow_fixture=True) != before + 45:
                    raise ValueError('synthetic gap commit failed')
                observed = read_observed(db, wiki, before + 30, before + 45)
                if observed[1] != before + 45 or observed[3] < 1:
                    raise ValueError('synthetic gap reader failed')
                resumed = db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)', args).fetchone()
                if resumed[0] != 'advanced' or resumed[1] <= before + 45:
                    raise ValueError('synthetic frontier did not resume')
            outcomes.append({'wiki': wiki, 'backlog_held': True, 'tx_advanced': True,
                             'gap_held': wiki == 'viwiki', 'gap_merged': wiki == 'viwiki',
                             'gap_committed_and_resumed': wiki == 'viwiki'})
        return outcomes


def main():
    import psycopg
    from confluent_kafka.admin import AdminClient
    from kafka import TopicPartition
    from psycopg import sql

    from ingestion.collector.app.history_continuity_kafka import create_consumer
    from ingestion.collector.app.history_kafka_admin_identity import KafkaAdminIdentityProbe
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore
    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

    schema = 'wp_shadow_' + uuid4().hex
    role = 'wp_tx_' + uuid4().hex
    phase = 'configuration'
    try:
        dsn = os.environ['HISTORY_PG_DSN']
        validate_shadow_dsn(dsn)
        bootstrap, cluster, topic_id = (os.environ[key] for key in
                                        ('SHADOW_KAFKA_BOOTSTRAP', 'SHADOW_CLUSTER_ID', 'SHADOW_TOPIC_ID'))
        topic = 'wikipedia.recentchange.raw'
        identity = ('eks-shadow-live', cluster, topic_id, topic)
        phase = 'source_identity'
        admin = AdminClient({'bootstrap.servers': bootstrap})
        probe = KafkaAdminIdentityProbe(admin, instance=identity[0], topic=topic, expected_cluster=cluster,
                                         expected_topic_id=topic_id, expected_partitions=(0, 1, 2))
        probe()
        phase = 'database'
        with psycopg.connect(dsn, autocommit=True) as db:
            db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
            try:
                db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
                store = MonotonicCoordinator(db)
                store.initialize()
                now = int(time.time())
                for wiki in ('enwiki', 'viwiki'):
                    db.execute('INSERT INTO state(wiki,scope_start,tx) VALUES(%s,%s,%s)',
                               (wiki, now - 86400, now - 120))
                phase = 'source_offsets'
                broker = create_consumer(bootstrap)
                try:
                    parts = [TopicPartition(topic, part) for part in (0, 1, 2)]
                    ends = broker.end_offsets(parts)
                    offsets = {part.partition: ends[part] for part in parts}
                finally:
                    broker.close()
                for wiki in ('enwiki', 'viwiki'):
                    Policy2KafkaStore(db, wiki, identity).initialize(offsets)
                results = []
                for wiki in ('enwiki', 'viwiki'):
                    phase = 'worker_poll'
                    args = [sys.executable, '-m', 'ingestion.collector.app.history_pg_kafka_shadow_run',
                            '--shadow', '--schema', schema, '--wiki', wiki, '--kafka-bootstrap', bootstrap,
                            '--instance', identity[0], '--cluster-id', cluster, '--topic-id', topic_id,
                            '--topic', topic, '--partitions', '0,1,2', '--once']
                    kafka_store = Policy2KafkaStore(db, wiki, identity)
                    before = kafka_store.checkpoints()
                    count = 0
                    for _ in range(3):
                        count += _run_worker(args)['records']
                        if count:
                            break
                    if not count:
                        raise ValueError('no Kafka records received')
                    after = kafka_store.checkpoints()
                    if not any(after[p] > before[p] for p in before):
                        raise ValueError('checkpoint did not advance')
                    phase = 'worker_restart'
                    _run_worker(args)
                    if db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone() != (float(now - 120),):
                        raise ValueError('shadow frontier changed')
                    results.append({'wiki': wiki, 'records': count, 'checkpoint_advanced': True,
                                    'restart': 'passed', 'tx_unchanged': True})
                advance = []
                if os.environ.get('SHADOW_ADVANCE_TEST') == '1':
                    phase = 'synthetic_advance'
                    advance = _exercise_synthetic_advance(db, store, identity, bootstrap, role)
                print(json.dumps({'mode': 'shadow', 'scope': 'synthetic', 'results': results,
                                  'synthetic_advance': advance}), flush=True)
            finally:
                db.execute('SET search_path TO public')
                db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))
                if db.execute('SELECT 1 FROM pg_roles WHERE rolname=%s', (role,)).fetchone():
                    db.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))
        return 0
    except Exception as error:
        print(f'shadow smoke stopped at {phase}: {type(error).__name__}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
