"""Opt-in integration test: real Wikimedia SSE, isolated local Kafka and PostgreSQL.

The canary topic has a short retention and is deliberately not deleted: topic
name alone is not proof that deleting it is safe. No event payload is logged.
"""
import os
import tempfile
import threading
import time
import unittest
from uuid import uuid4


@unittest.skipUnless(os.environ.get('WIKIPULSE_REAL_ACK_CANARY') == '1', 'explicit live canary not enabled')
class RealAckCanary(unittest.TestCase):
    def test_collector_ack_kafka_checkpoint_and_shadow_frontier(self):
        import psycopg
        import requests
        from confluent_kafka import TopicCollection
        from confluent_kafka.admin import AdminClient
        from kafka import KafkaProducer
        from kafka.admin import KafkaAdminClient, NewTopic
        from psycopg import sql
        from psycopg.conninfo import conninfo_to_dict

        from ingestion.collector.app.checkpoint import CheckpointError
        from ingestion.collector.app.collector import Collector, run_collector
        from ingestion.collector.app.history_continuity_kafka import create_consumer
        from ingestion.collector.app.history_kafka_admin_identity import KafkaAdminIdentityProbe
        from ingestion.collector.app.history_live_observations import (
            LiveObservations,
            _identity,
            read_current_ack_snapshot,
        )
        from ingestion.collector.app.history_pg_kafka import Policy2KafkaConsumer, Policy2KafkaStore
        from ingestion.collector.app.history_pg_monotonic import (
            MonotonicCoordinator,
            import_collector_ack,
        )
        from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

        dsn = os.environ['WIKIPULSE_TEST_PG_DSN']
        config = conninfo_to_dict(dsn)
        self.assertEqual((config.get('host'), config.get('port'), config.get('dbname')),
                         ('host.docker.internal', '25433', 'wikipulse_test'))
        self.assertEqual(set(config) - {'host', 'port', 'dbname', 'user', 'password'}, set())
        bootstrap = 'localhost:9092'
        topic = 'wikipulse.ack-canary.' + uuid4().hex
        identity_args = dict(source='https://stream.wikimedia.org/v2/stream/recentchange',
                             broker=bootstrap, topic=topic, run_id=uuid4().hex)
        broker_admin = AdminClient({'bootstrap.servers': bootstrap})
        cluster = broker_admin.describe_cluster().result(10).cluster_id
        self.assertEqual(cluster, 'AQIDBAUGBwgJCgsMDQ4PEA')
        admin = KafkaAdminClient(bootstrap_servers=bootstrap)
        try:
            admin.create_topics([NewTopic(topic, 1, 1, topic_configs={'retention.ms': '600000'})])
        finally:
            admin.close()
        desc = broker_admin.describe_topics(TopicCollection([topic]))[topic].result(10)
        topic_id = str(desc.topic_id).replace('+', '-').replace('/', '_')
        identity = ('isolated', cluster, topic_id, topic)
        schema, role = 'wp_shadow_' + uuid4().hex, 'wp_tx_' + uuid4().hex
        producer = KafkaProducer(bootstrap_servers=bootstrap, acks='all')
        session, stop = requests.Session(), threading.Event()
        try:
            with tempfile.TemporaryDirectory() as directory, psycopg.connect(dsn, autocommit=True) as db:
                db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
                try:
                    db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
                    path = os.path.join(directory, 'observations.sqlite')
                    with LiveObservations(path, **identity_args, ack_telemetry=True) as ledger:
                        collector = Collector(producer, topic, observations=ledger)
                        thread = threading.Thread(target=run_collector,
                                                  args=(collector, session, identity_args['source'], stop), daemon=True)
                        thread.start()
                        try:
                            snapshot, deadline = None, time.monotonic() + 30
                            while time.monotonic() < deadline:
                                try:
                                    item = read_current_ack_snapshot(path, **identity_args)
                                    if item['status'] == 'observed':
                                        snapshot = item
                                        break
                                except CheckpointError:
                                    pass
                                time.sleep(0.2)
                            self.assertIsNotNone(snapshot, 'no live collector ACK')
                            tx = snapshot['connected_at'].timestamp()
                            store = MonotonicCoordinator(db)
                            store.initialize()
                            for wiki in ('enwiki', 'viwiki'):
                                db.execute('INSERT INTO state(wiki,scope_start,tx) VALUES(%s,%s,%s)',
                                           (wiki, tx - 86400, tx))
                                writer = Policy2KafkaStore(db, wiki, identity)
                                writer.initialize({0: 0})
                                import_collector_ack(store, wiki, path, **identity_args)
                                target = db.execute('SELECT vector FROM policy2_collector_ack WHERE wiki=%s',
                                                    (wiki,)).fetchone()[0]['0']
                                consumer = create_consumer(bootstrap)
                                try:
                                    probe = KafkaAdminIdentityProbe(broker_admin, instance='isolated', topic=topic,
                                                                    expected_cluster=cluster, expected_topic_id=topic_id,
                                                                    expected_partitions=(0,))
                                    worker = Policy2KafkaConsumer(consumer, writer, probe)
                                    worker.initialize()
                                    for _ in range(15):
                                        worker.poll_once(timeout_ms=500, max_records=1000)
                                        if writer.checkpoints()[0] >= target:
                                            break
                                    self.assertGreaterEqual(writer.checkpoints()[0], target)
                                finally:
                                    consumer.close()
                            install_shadow_advancer(db, role)
                            for wiki in ('enwiki', 'viwiki'):
                                status, current = db.execute(
                                    'SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)',
                                    (wiki, _identity(**identity_args), *identity)).fetchone()
                                issues = db.execute('SELECT count(*) FROM policy2_issues WHERE wiki=%s', (wiki,)).fetchone()[0]
                                if issues:
                                    self.assertEqual((status, current), ('unknown', tx))
                                else:
                                    self.assertEqual(status, 'advanced', f'{wiki}: no pre-frontier issues')
                                    self.assertGreater(current, tx)
                                    self.assertLessEqual(current, tx + 300)
                                print(f'{wiki}: ACK/checkpoint matched, {issues} issues, frontier={status}', flush=True)
                        finally:
                            stop.set()
                            thread.join(5)
                            self.assertFalse(thread.is_alive(), 'collector did not stop')
                finally:
                    stop.set()
                    session.close()
                    db.execute('SET search_path TO public')
                    db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))
                    if db.execute('SELECT 1 FROM pg_roles WHERE rolname=%s', (role,)).fetchone():
                        db.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))
        finally:
            producer.close(timeout=3)
