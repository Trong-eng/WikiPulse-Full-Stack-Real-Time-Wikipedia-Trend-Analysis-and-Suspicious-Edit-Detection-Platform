"""Run the PostgreSQL Kafka reader only against a prepared shadow schema."""

import argparse
import json
import os
import re
import sys
from contextlib import closing


def _arguments(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--shadow', action='store_true', required=True)
    parser.add_argument('--schema', required=True)
    parser.add_argument('--wiki', required=True, choices=('enwiki', 'viwiki'))
    parser.add_argument('--kafka-bootstrap', required=True)
    parser.add_argument('--instance', required=True)
    parser.add_argument('--cluster-id', required=True)
    parser.add_argument('--topic-id', required=True)
    parser.add_argument('--topic', required=True)
    parser.add_argument('--partitions', required=True)
    parser.add_argument('--dsn-env', default='HISTORY_PG_DSN')
    parser.add_argument('--max-records', type=int, default=500)
    parser.add_argument('--poll-ms', type=int, default=1000)
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args(argv)
    try:
        partitions = tuple(int(part) for part in args.partitions.split(','))
        if (not re.fullmatch(r'wp_shadow_[a-z0-9_]{1,53}', args.schema)
                or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', args.dsn_env)
                or not args.kafka_bootstrap.strip() or not args.instance.strip()
                or not partitions or tuple(sorted(set(partitions))) != partitions
                or any(not 0 <= part < 2**31 for part in partitions)
                or not 1 <= args.max_records <= 5000 or not 1 <= args.poll_ms <= 30000):
            raise ValueError('invalid shadow configuration')
    except ValueError:
        parser.error('invalid shadow configuration')
    args.partitions = partitions
    return args


def main(argv=None):
    args = _arguments(argv)
    dsn = os.environ.get(args.dsn_env)
    if not dsn:
        print('shadow configuration unavailable', file=sys.stderr)
        return 1
    phase = 'configuration'
    try:
        import psycopg
        from confluent_kafka.admin import AdminClient
        from psycopg import sql

        from ingestion.collector.app.history_continuity_kafka import create_consumer
        from ingestion.collector.app.history_kafka_admin_identity import KafkaAdminIdentityProbe
        from ingestion.collector.app.history_pg_kafka import Policy2KafkaConsumer, Policy2KafkaStore
        from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

        admin = AdminClient({'bootstrap.servers': args.kafka_bootstrap})
        probe = KafkaAdminIdentityProbe(admin, instance=args.instance, topic=args.topic,
                                         expected_cluster=args.cluster_id, expected_topic_id=args.topic_id,
                                         expected_partitions=args.partitions)
        phase = 'database'
        with psycopg.connect(dsn, autocommit=True) as db:
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(args.schema)))
            if (db.execute('SELECT current_schema()').fetchone() != (args.schema,)
                    or db.execute("SELECT to_regclass('continuity_schema_meta')").fetchone() == (None,)):
                raise ValueError('shadow schema unavailable')
            MonotonicCoordinator(db).initialize()
            identity = (args.instance, args.cluster_id, args.topic_id, args.topic)
            store = Policy2KafkaStore(db, args.wiki, identity)
            if set(store.checkpoints()) != set(args.partitions):
                raise ValueError('shadow checkpoints unavailable')
            phase = 'source_initialize'
            with closing(create_consumer(args.kafka_bootstrap)) as broker:
                worker = Policy2KafkaConsumer(broker, store, probe)
                worker.initialize()
                while True:
                    phase = 'source_poll'
                    count = worker.poll_once(timeout_ms=args.poll_ms, max_records=args.max_records)
                    print(json.dumps({'wiki': args.wiki, 'records': count, 'mode': 'shadow'}), flush=True)
                    if args.once:
                        return 0
    except KeyboardInterrupt:
        return 0
    except Exception as error:
        # Connection strings, event payloads and broker details must not enter logs.
        print(f'shadow worker stopped at {phase}: {type(error).__name__}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
