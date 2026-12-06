"""Read the EKS collector ledger and Kafka into a separate PostgreSQL shadow.

The initial frontier is a shadow-only starting point, not historical coverage.
This worker cannot publish or advance T_x and never calls RecentChanges.
"""

import json
import os
import sys
import time
from datetime import datetime, timedelta

from ingestion.collector.app.history_pg_shadow_advance import (
    RUNTIME_SHADOW_LAG_SECONDS,
    RUNTIME_SHADOW_SCHEMAS,
)

PHASE = 'configuration'


def gap_recovery_since(wiki):
    value = os.environ.get(f'HISTORY_PG_{wiki.upper()}_AUTO_GAP_SINCE')
    if not value:
        return None
    since = datetime.fromisoformat(value)
    if since.utcoffset() != timedelta(0):
        raise ValueError('automatic gap recovery requires a UTC boundary')
    return since


def initial_boundary(snapshot, partitions):
    marker, vector = snapshot.get('marker_at'), snapshot.get('vector')
    connected = snapshot.get('connected_at')
    if (snapshot.get('status') != 'observed' or not isinstance(marker, datetime)
            or marker.tzinfo is None or marker.utcoffset() != timedelta(0)
            or not isinstance(connected, datetime) or connected.utcoffset() != timedelta(0)
            or connected > marker
            or type(vector) is not dict or set(vector) != {str(part) for part in partitions}
            or any(type(offset) is not int or not 0 <= offset < 2**63 for offset in vector.values())):
        raise ValueError('current collector ACK is unavailable')
    frontier = max(connected.timestamp(), marker.timestamp() - RUNTIME_SHADOW_LAG_SECONDS)
    return frontier, frontier, {part: vector[str(part)] for part in partitions}


def run(wiki):
    global PHASE
    import psycopg
    from confluent_kafka import TopicCollection
    from confluent_kafka.admin import AdminClient
    from psycopg import sql

    from ingestion.collector.app.history_continuity_kafka import create_consumer
    from ingestion.collector.app.history_kafka_admin_identity import KafkaAdminIdentityProbe
    from ingestion.collector.app.history_live_observations import read_current_ack_snapshot
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaConsumer, Policy2KafkaStore
    from ingestion.collector.app.history_pg_monotonic import (
        MonotonicCoordinator,
        import_collector_ack,
    )

    if wiki not in {'enwiki', 'viwiki'}:
        raise ValueError('unsupported wiki')
    from ingestion.collector.app.history_pg_kafka_shadow_smoke import validate_shadow_dsn

    dsn = os.environ['HISTORY_PG_DSN']
    validate_shadow_dsn(dsn)
    schema = RUNTIME_SHADOW_SCHEMAS[wiki]
    ledger = '/var/lib/wikipulse/collector/observations.sqlite'
    source = {'source': 'https://stream.wikimedia.org/v2/stream/recentchange',
              'broker': 'kafka:9092', 'topic': 'wikipedia.recentchange.raw', 'run_id': 'dev'}
    PHASE = 'source_identity'
    admin = AdminClient({'bootstrap.servers': source['broker']})
    cluster = admin.describe_cluster(request_timeout=5).result(6).cluster_id
    desc = admin.describe_topics(TopicCollection([source['topic']]), request_timeout=5)[source['topic']].result(6)
    topic_id = str(desc.topic_id).replace('+', '-').replace('/', '_')
    partitions = tuple(sorted(part.id for part in desc.partitions))
    identity = ('eks-shadow-live', cluster, topic_id, source['topic'])
    probe = KafkaAdminIdentityProbe(admin, instance=identity[0], topic=source['topic'],
                                    expected_cluster=cluster, expected_topic_id=topic_id,
                                    expected_partitions=partitions)
    probe()
    PHASE = 'collector_snapshot'
    since = gap_recovery_since(wiki)
    snapshot = read_current_ack_snapshot(ledger, gap_recovery_since=since, **source)
    scope, frontier, offsets = initial_boundary(snapshot, partitions)
    PHASE = 'database_bootstrap'
    with psycopg.connect(dsn, hostaddr='127.0.0.1', connect_timeout=10, autocommit=True) as db:
        with db.transaction():
            db.execute("SELECT pg_advisory_xact_lock(hashtextextended('wikipulse-eks-shadow-init',0))")
            exists = db.execute('SELECT 1 FROM pg_namespace WHERE nspname=%s', (schema,)).fetchone()
            if not exists:
                db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            store = MonotonicCoordinator(db)
            store.initialize()
            kafka_store = Policy2KafkaStore(db, wiki, identity)
            if not exists:
                db.execute('INSERT INTO state(wiki,scope_start,tx) VALUES(%s,%s,%s)',
                           (wiki, scope, frontier))
                kafka_store.initialize(offsets)
            else:
                if not db.execute('SELECT 1 FROM state WHERE wiki=%s', (wiki,)).fetchone():
                    raise ValueError('shadow state incomplete')
                if set(kafka_store.checkpoints()) != set(partitions):
                    raise ValueError('shadow Kafka checkpoints unavailable')
        consumer = create_consumer(source['broker'])
        try:
            PHASE = 'kafka_initialize'
            worker = Policy2KafkaConsumer(consumer, kafka_store, probe)
            worker.initialize()
            last_report, total = time.monotonic() - 30, 0
            while True:
                PHASE = 'ledger_import'
                import_collector_ack(store, wiki, ledger, gap_recovery_since=since, **source)
                PHASE = 'kafka_poll'
                total += worker.poll_once(timeout_ms=1000, max_records=500)
                if time.monotonic() - last_report >= 30:
                    checkpoints = kafka_store.checkpoints()
                    ack, = db.execute('SELECT vector FROM policy2_collector_ack WHERE wiki=%s', (wiki,)).fetchone()
                    tx, = db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone()
                    print(json.dumps({'wiki': wiki, 'mode': 'shadow', 'records': total, 'tx': tx,
                                      'ack_partitions': len(ack or {}),
                                      'checkpoint_at_ack': bool(ack) and all(
                                          checkpoints.get(int(part), -1) >= offset
                                          for part, offset in ack.items())}), flush=True)
                    last_report, total = time.monotonic(), 0
        finally:
            consumer.close()


def main():
    try:
        if len(sys.argv) != 2:
            raise ValueError('wiki argument required')
        run(sys.argv[1])
        return 0
    except Exception as error:
        print(f'eks shadow worker stopped at {PHASE}: {type(error).__name__}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
