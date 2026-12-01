"""The EKS shadow runner must not target production schemas or leak connection secrets."""

import os
import sys

import pytest

from ingestion.collector.app import history_pg_kafka_shadow_run as runner

BASE = ['--schema', 'wp_shadow_example', '--wiki', 'enwiki', '--kafka-bootstrap', 'kafka:9092',
        '--instance', 'shadow', '--cluster-id', 'AQIDBAUGBwgJCgsMDQ4PEA',
        '--topic-id', 'ERITFBUWFxgZGhscHR4fIA', '--topic', 'raw', '--partitions', '0,1']


def test_arguments_require_shadow_and_dedicated_schema():
    with pytest.raises(SystemExit):
        runner._arguments(BASE)
    for schema in ('public', 'policy2_prod', 'wp_shadow_', 'wp_shadow_bad-name'):
        args = BASE.copy()
        args[1] = schema
        with pytest.raises(SystemExit):
            runner._arguments([*args, '--shadow'])
    assert runner._arguments([*BASE, '--shadow', '--once']).schema == 'wp_shadow_example'


@pytest.mark.parametrize('partitions', ['', '0,0', '1,0', '-1', '0,a'])
def test_invalid_partitions_are_refused(partitions):
    args = BASE.copy()
    args[-1] = partitions
    with pytest.raises(SystemExit):
        runner._arguments([*args, '--shadow'])


def test_missing_database_configuration_does_not_print_secrets(monkeypatch, capsys):
    monkeypatch.delenv('HISTORY_PG_DSN', raising=False)
    assert runner.main([*BASE, '--shadow', '--once']) == 1
    output = capsys.readouterr()
    assert 'configuration unavailable' in output.err
    assert 'postgresql://' not in output.err


@pytest.mark.skipif(sys.platform != 'linux' or os.environ.get('WIKIPULSE_TEST_SHADOW_BROKER') != 'localhost:9092',
                    reason='explicit isolated Linux Kafka broker not configured')
def test_shadow_runner_reads_real_broker_and_restarts_for_two_wikis():
    import json
    import subprocess
    from uuid import uuid4

    import psycopg
    from confluent_kafka import TopicCollection
    from confluent_kafka.admin import AdminClient
    from kafka import KafkaProducer, TopicPartition
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict

    from ingestion.collector.app.history_continuity_kafka import create_consumer
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore
    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

    dsn = os.environ['WIKIPULSE_TEST_PG_DSN']
    params = conninfo_to_dict(dsn)
    assert (params.get('host'), params.get('port'), params.get('dbname')) == (
        'host.docker.internal', '25433', 'wikipulse_test')
    topic = 'wikipulse-synthetic-policy2'
    admin = AdminClient({'bootstrap.servers': 'localhost:9092'})
    cluster = admin.describe_cluster(request_timeout=5).result(6).cluster_id
    assert cluster == 'AQIDBAUGBwgJCgsMDQ4PEA'
    desc = admin.describe_topics(TopicCollection([topic]))[topic].result(10)
    topic_id = str(desc.topic_id).replace('+', '-').replace('/', '_')
    identity = ('synthetic', cluster, topic_id, topic)
    schema = 'wp_shadow_' + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            MonotonicCoordinator(db).initialize()
            db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('enwiki',1000,2000),('viwiki',1000,2000)")
            broker = create_consumer('localhost:9092')
            try:
                parts = [TopicPartition(topic, p) for p in (0, 1)]
                ends = broker.end_offsets(parts)
                offsets = {part.partition: ends[part] for part in parts}
            finally:
                broker.close()
            for wiki in ('enwiki', 'viwiki'):
                Policy2KafkaStore(db, wiki, identity).initialize(offsets)
            producer = KafkaProducer(bootstrap_servers='localhost:9092')
            try:
                for wiki, rid, part in [('enwiki', 1234, 0), ('viwiki', 2345, 1)]:
                    event = {'wiki': wiki, 'type': 'edit', 'revision': {'new': rid}, 'timestamp': 2050,
                             'page_id': 10, 'collector_version': 'live-synthetic'}
                    producer.send(topic, json.dumps(event).encode(), partition=part).get(timeout=10)
            finally:
                producer.close()
            expected = {0: offsets[0] + 1, 1: offsets[1] + 1}
            env = dict(os.environ, HISTORY_PG_DSN=dsn)
            for wiki in ('enwiki', 'viwiki'):
                args = [sys.executable, '-m', 'ingestion.collector.app.history_pg_kafka_shadow_run',
                        '--shadow', '--schema', schema, '--wiki', wiki, '--kafka-bootstrap', 'localhost:9092',
                        '--instance', identity[0], '--cluster-id', identity[1], '--topic-id', identity[2],
                        '--topic', topic, '--partitions', '0,1', '--once']
                for _ in range(5):
                    result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=60)
                    assert result.returncode == 0, result.stderr
                    if Policy2KafkaStore(db, wiki, identity).checkpoints() == expected:
                        break
                assert Policy2KafkaStore(db, wiki, identity).checkpoints() == expected
                result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=60)
                assert result.returncode == 0 and json.loads(result.stdout)['records'] == 0
                assert db.execute('SELECT count(*) FROM revisions WHERE wiki=%s', (wiki,)).fetchone() == (1,)
                assert db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone() == (2000.0,)
        finally:
            db.execute('SET search_path TO public')
            db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))
