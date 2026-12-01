"""Round-trip a synthetic policy-2 schema using an explicitly disposable DB."""

import json
import os
import subprocess
from uuid import uuid4

import pytest

from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore
from ingestion.collector.app.history_pg_migration import migrate_sqlite
from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator, import_collector_ack
from ingestion.collector.tests.test_history_pg_migration import make_source

psycopg = pytest.importorskip('psycopg')
DSN = os.environ.get('WIKIPULSE_TEST_PG_DSN')
pytestmark = pytest.mark.skipif(not DSN, reason='isolated PostgreSQL DSN not configured')
CONTAINER = 'wikipulse-policy2-faulttest-20261201'


def test_policy2_backup_restore_retains_data_and_frontier_guard(tmp_path):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict, make_conninfo

    params = conninfo_to_dict(DSN)
    assert (params.get('host'), params.get('port'), params.get('dbname')) == (
        '127.0.0.1', '25433', 'wikipulse_test')
    port = subprocess.run(['docker', 'port', CONTAINER, '5432/tcp'],
                          check=True, capture_output=True, text=True).stdout.strip()
    assert port == '127.0.0.1:25433'
    suffix = uuid4().hex
    schema, restored = 'wp_backup_' + suffix, 'wp_restore_' + suffix
    dump_path = '/tmp/' + schema + '.dump'
    source = tmp_path / 'synthetic.sqlite'
    make_source(source)
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        db.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(restored)))
        try:
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            coordinator = MonotonicCoordinator(db)
            coordinator.initialize()
            migrate_sqlite(source, db, wiki='enwiki', source_cluster='synthetic', policy2=True)
            tx = db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone()[0]
            identity = ('synthetic', 'AQIDBAUGBwgJCgsMDQ4PEA', 'ERITFBUWFxgZGhscHR4fIA', 'raw')
            kafka = Policy2KafkaStore(db, 'enwiki', identity)
            kafka.initialize({0: 0})
            event = json.dumps({'wiki': 'enwiki', 'type': 'edit', 'revision': {'new': 123456789},
                                'timestamp': int(tx)+1, 'page_id': 12, 'collector_version': 'live-test'}).encode()
            kafka.apply_records(0, [(0, event)], low=0, high=1)
            coordinator.record_pre_frontier_issue('enwiki', tx - 60, kind='gap_before_tx',
                                                  revision_id=0, source='operator')
            coordinator.observe_late_revision('enwiki', 123, tx - 120, page_id=25, source='sse')
            coordinator.record_observed_gap('enwiki', tx + 10, tx + 60, cause='sse_eof')
            from ingestion.collector.app.history_live_observations import LiveObservations

            identity = dict(source='https://example.invalid/sse', broker='synthetic:9092',
                            topic='synthetic', run_id='test-run')
            path = tmp_path / 'ack.sqlite'
            with LiveObservations(path, **identity, ack_telemetry=True) as ledger:
                with ledger.db:
                    ledger.db.execute('DELETE FROM observations')
                    ledger.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
                        ('sse_connected', datetime.fromtimestamp(tx, timezone.utc).isoformat()),
                        ('sse_eof', datetime.fromtimestamp(tx + 10, timezone.utc).isoformat()),
                        ('sse_connected', datetime.fromtimestamp(tx + 60, timezone.utc).isoformat()),
                        ('restart', datetime.now(timezone.utc).isoformat()),
                    ])
                epoch = ledger.begin_epoch()
                ledger.observe('sse_connected')
                ledger.record_ack_prefix(epoch, 'a' * 32, datetime.now(timezone.utc).isoformat(), None,
                                         SimpleNamespace(topic='synthetic', partition=0, offset=9))
                import_collector_ack(coordinator, 'enwiki', path, **identity)
                ledger.close_epoch(epoch)
                ledger.observe('sse_eof')
                import_collector_ack(coordinator, 'enwiki', path, **identity)
            db.execute('INSERT INTO policy2_legacy_evidence VALUES(%s,%s,%s,%s)',
                       ('enwiki', 'policy2_blocks', 0, '[["str","enwiki"],["str","test"]]'))
            db.execute('INSERT INTO policy2_legacy_evidence VALUES(%s,%s,%s,%s)',
                       ('enwiki', 'policy2_open_sse_gap', 0,
                        '[["str","enwiki"],["float64","0x1.0000000000000p+0"],["NoneType",null],["str","sse_eof"]]'))
            tables = ('state', 'revisions', 'minutes', 'offsets', 'offsets_quarantine',
                      'policy2_issues', 'policy2_observations', 'policy2_observed_gaps', 'policy2_collector_source',
                      'policy2_legacy_evidence',
                      'policy2_backfill_page_ids', 'policy2_backfill_page_conflicts',
                      'policy2_kafka_streams', 'policy2_kafka_checkpoints', 'policy2_kafka_types',
                      'policy2_kafka_conflicts',
                      'policy2_collector_ack', 'policy2_collector_ack_epochs', 'policy2_collector_open_gap',
                      'corrections', 'reconciliation_fences')
            before = {table: db.execute(f'SELECT * FROM {table} ORDER BY 1,2').fetchall() for table in tables}
            subprocess.run(['docker', 'exec', CONTAINER, 'pg_dump', '-U', 'postgres', '-d', 'wikipulse_test',
                            '-Fc', '-n', schema, '-f', dump_path], check=True, capture_output=True)
            subprocess.run(['docker', 'exec', CONTAINER, 'pg_restore', '-U', 'postgres', '-d', restored,
                            '--no-owner', dump_path], check=True, capture_output=True)
            restore_dsn = make_conninfo(DSN, dbname=restored, options=f'-c search_path={schema}')
            with psycopg.connect(restore_dsn, autocommit=True) as check:
                MonotonicCoordinator(check).initialize()
                assert before == {table: check.execute(f'SELECT * FROM {table} ORDER BY 1,2').fetchall()
                                  for table in tables}
                with pytest.raises(psycopg.Error):
                    check.execute("UPDATE state SET tx=tx-1 WHERE wiki='enwiki'")
        finally:
            db.execute('SET search_path TO public')
            db.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(restored)))
            db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))
            subprocess.run(['docker', 'exec', CONTAINER, 'rm', '-f', dump_path], check=True, capture_output=True)
