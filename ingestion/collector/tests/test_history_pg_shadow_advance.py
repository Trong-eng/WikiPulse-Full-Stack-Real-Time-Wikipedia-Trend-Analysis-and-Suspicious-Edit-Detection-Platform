"""Only the restricted shadow committer may move T_x, after atomic evidence checks."""

import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest

from ingestion.collector.app.history_live_observations import LiveObservations, _identity
from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore
from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator, import_collector_ack

psycopg = pytest.importorskip('psycopg')
DSN = os.environ.get('WIKIPULSE_TEST_PG_DSN')
pytestmark = pytest.mark.skipif(not DSN, reason='isolated PostgreSQL DSN not configured')
SOURCE = dict(source='https://example.invalid/sse', broker='synthetic:9092', topic='synthetic', run_id='test')
KAFKA = ('synthetic-instance', 'AQIDBAUGBwgJCgsMDQ4PEA', 'ERITFBUWFxgZGhscHR4fIA', 'synthetic')


@pytest.fixture
def history_wiki():
    return 'enwiki'


@pytest.fixture
def context(tmp_path, history_wiki):
    from psycopg import sql

    suffix = uuid4().hex
    schema, role = 'wp_shadow_' + suffix, 'wp_tx_' + suffix
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            store = MonotonicCoordinator(db)
            store.initialize()
            now, = db.execute('SELECT clock_timestamp()').fetchone()
            tx = now - timedelta(seconds=310)
            db.execute('INSERT INTO state(wiki,scope_start,tx) VALUES(%s,%s,%s)',
                       (history_wiki, (tx - timedelta(days=1)).timestamp(), tx.timestamp()))
            Policy2KafkaStore(db, history_wiki, KAFKA).initialize({0: 10})
            path = tmp_path / 'ack.sqlite'
            with LiveObservations(path, **SOURCE, ack_telemetry=True) as log:
                epoch = log.begin_epoch()
                with log.db:
                    log.db.execute('DELETE FROM observations')
                    log.db.execute("INSERT INTO observations(kind,observed_at) VALUES('sse_connected',?)",
                                   ((tx - timedelta(seconds=1)).isoformat(),))
                log.record_ack_prefix(epoch, 'a' * 32, (now - timedelta(seconds=2)).isoformat(), None,
                                      SimpleNamespace(topic='synthetic', partition=0, offset=9))
                # Align synthetic ACK telemetry with the clock used by the SQL guard.
                with log.db:
                    log.db.execute("UPDATE ack_prefix SET recorded_at=?",
                                   ((now - timedelta(seconds=1)).isoformat(),))
                import_collector_ack(store, history_wiki, path, **SOURCE)
            yield db, store, tx.timestamp(), role
        finally:
            db.execute('SET search_path TO public')
            db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))
            if db.execute('SELECT 1 FROM pg_roles WHERE rolname=%s', (role,)).fetchone():
                db.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))


def test_shadow_commits_at_most_five_minutes_and_direct_update_stays_blocked(context):
    from ingestion.collector.app.history_pg_batch_commit import inspect_live_advance
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    db, store, tx, role = context
    install_shadow_advancer(db, role)
    assert inspect_live_advance(db, 'enwiki', _identity(**SOURCE), KAFKA).status == 'ready'
    with pytest.raises(psycopg.Error):
        db.execute("UPDATE state SET tx=tx+1 WHERE wiki='enwiki'")
    status, current = db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)',
                                 ('enwiki', _identity(**SOURCE), *KAFKA)).fetchone()
    assert status == 'advanced' and current == tx + 300
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (current,)
    store.initialize()
    with pytest.raises(psycopg.Error):
        db.execute("UPDATE state SET tx=tx-1 WHERE wiki='enwiki'")


def test_shadow_backlog_does_not_move_frontier(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    db, _, tx, role = context
    db.execute("UPDATE policy2_kafka_checkpoints SET next_offset=9 WHERE wiki='enwiki'")
    install_shadow_advancer(db, role)
    status, current = db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)',
                                 ('enwiki', _identity(**SOURCE), *KAFKA)).fetchone()
    assert status == 'backlog' and current == tx
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_shadow_stops_at_recorded_gap_and_moves_fence_atomically(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    db, store, tx, role = context
    gap_start, gap_end = tx + 60, tx + 120
    store.record_observed_gap('enwiki', gap_start, gap_end, cause='sse_eof')
    store.prepare_observed_gap('enwiki', gap_start, [gap_end])
    install_shadow_advancer(db, role)
    args = ('enwiki', _identity(**SOURCE), *KAFKA)
    assert db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)', args).fetchone() == (
        'advanced', gap_start)
    assert db.execute("SELECT frontier,query_start FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (
        gap_start, gap_start)
    assert db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)', args).fetchone() == (
        'gap', gap_start)
    store.initialize()


def test_shadow_rejects_stale_ack_and_wrong_source(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    db, _, tx, role = context
    install_shadow_advancer(db, role)
    args = ('enwiki', _identity(**SOURCE), *KAFKA)
    assert db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)',
                      ('enwiki', 'f' * 64, *KAFKA)).fetchone() == ('unknown', tx)
    changed_topic = (*KAFKA[:2], 'AQIDBAUGBwgJCgsMDQ4PEA', KAFKA[3])
    assert db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)',
                      ('enwiki', _identity(**SOURCE), *changed_topic)).fetchone() == ('unknown', tx)
    db.execute("UPDATE policy2_collector_ack SET recorded_at=clock_timestamp()-interval '5 minutes' WHERE wiki='enwiki'")
    assert db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)', args).fetchone() == ('unknown', tx)


def test_shadow_does_not_use_ack_from_closed_epoch(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    db, _, tx, role = context
    install_shadow_advancer(db, role)
    db.execute("UPDATE policy2_collector_ack_epochs SET closed=true WHERE wiki='enwiki'")
    assert db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)',
                      ('enwiki', _identity(**SOURCE), *KAFKA)).fetchone() == ('unknown', tx)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_shadow_update_failure_rolls_back_frontier_and_fence(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    db, store, tx, role = context
    store.record_observed_gap('enwiki', tx + 60, tx + 120, cause='sse_eof')
    store.prepare_observed_gap('enwiki', tx + 60, [tx + 120])
    install_shadow_advancer(db, role)
    db.execute('''CREATE FUNCTION reject_shadow_update() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'synthetic failure'; END $$''')
    db.execute('''CREATE TRIGGER reject_shadow_update BEFORE UPDATE ON state
        FOR EACH ROW EXECUTE FUNCTION reject_shadow_update()''')
    with pytest.raises(psycopg.Error):
        db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)', ('enwiki', _identity(**SOURCE), *KAFKA))
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)
    assert db.execute("SELECT frontier FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (tx,)
    db.execute('DROP TRIGGER reject_shadow_update ON state')
    store.initialize()


def test_shadow_function_is_not_public_and_committer_role_cannot_login(context):
    from psycopg import sql

    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    db, _, tx, role = context
    install_shadow_advancer(db, role)
    assert db.execute('SELECT rolcanlogin,rolsuper FROM pg_roles WHERE rolname=%s', (role,)).fetchone() == (False, False)
    guest = 'wp_guest_' + uuid4().hex
    schema = db.execute('SELECT current_schema()').fetchone()[0]
    guest_id, schema_id = sql.Identifier(guest), sql.Identifier(schema)
    db.execute(sql.SQL('CREATE ROLE {} NOLOGIN').format(guest_id))
    try:
        db.execute(sql.SQL('GRANT USAGE ON SCHEMA {} TO {}').format(schema_id, guest_id))
        db.execute(sql.SQL('SET ROLE {}').format(guest_id))
        try:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                db.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)',
                           ('enwiki', _identity(**SOURCE), *KAFKA))
        finally:
            db.execute('RESET ROLE')
        assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)
    finally:
        db.execute(sql.SQL('REVOKE USAGE ON SCHEMA {} FROM {}').format(schema_id, guest_id))
        db.execute(sql.SQL('DROP ROLE {}').format(guest_id))


def test_concurrent_shadow_commits_serialize_without_overshooting_ack(context):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from psycopg import sql

    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    db, _, tx, role = context
    install_shadow_advancer(db, role)
    schema = db.execute('SELECT current_schema()').fetchone()[0]
    marker = db.execute("SELECT extract(epoch FROM marker_at) FROM policy2_collector_ack WHERE wiki='enwiki'").fetchone()[0]
    barrier = Barrier(2)
    def run():
        with psycopg.connect(DSN, autocommit=True) as worker:
            worker.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            barrier.wait(timeout=5)
            return worker.execute('SELECT * FROM policy2_shadow_advance(%s,%s,%s,%s,%s,%s)',
                                  ('enwiki', _identity(**SOURCE), *KAFKA)).fetchone()
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: run(), range(2)))
    final = db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone()[0]
    assert all(status in {'advanced', 'wait'} for status, _ in results)
    assert tx < final <= float(marker)
    assert max(value for status, value in results if status == 'advanced') == final


def test_shadow_guard_rejects_public_function_grant(context):
    from psycopg import sql

    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    db, store, _, role = context
    install_shadow_advancer(db, role)
    schema = db.execute('SELECT current_schema()').fetchone()[0]
    signature = sql.SQL('{}.policy2_shadow_advance(text,text,text,text,text,text)').format(sql.Identifier(schema))
    db.execute(sql.SQL('GRANT EXECUTE ON FUNCTION {} TO PUBLIC').format(signature))
    with pytest.raises(ValueError, match='unprotected'):
        store.initialize()
    db.execute(sql.SQL('REVOKE ALL ON FUNCTION {} FROM PUBLIC').format(signature))
    store.initialize()


def test_shadow_guard_rejects_advancer_ownership_of_state(context):
    from psycopg import sql

    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    db, store, _, role = context
    install_shadow_advancer(db, role)
    schema = db.execute('SELECT current_schema()').fetchone()[0]
    owner = db.execute("SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid='state'::regclass").fetchone()[0]
    schema_id, role_id = sql.Identifier(schema), sql.Identifier(role)
    db.execute(sql.SQL('GRANT CREATE ON SCHEMA {} TO {}').format(schema_id, role_id))
    db.execute(sql.SQL('ALTER TABLE state OWNER TO {}').format(role_id))
    try:
        with pytest.raises(ValueError, match='unprotected'):
            store.initialize()
    finally:
        db.execute(sql.SQL('ALTER TABLE state OWNER TO {}').format(sql.Identifier(owner)))
        db.execute(sql.SQL('REVOKE CREATE ON SCHEMA {} FROM {}').format(schema_id, role_id))


def test_shadow_guard_and_role_survive_backup_restore(context):
    import subprocess

    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict, make_conninfo

    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    params = conninfo_to_dict(DSN)
    assert (params.get('host'), params.get('port'), params.get('dbname')) == (
        '127.0.0.1', '25433', 'wikipulse_test')
    container = 'wikipulse-policy2-faulttest-20261201'
    assert subprocess.run(['docker', 'port', container, '5432/tcp'], check=True, capture_output=True,
                          text=True).stdout.strip() == '127.0.0.1:25433'
    db, _, tx, role = context
    install_shadow_advancer(db, role)
    schema = db.execute('SELECT current_schema()').fetchone()[0]
    restored, dump_path = 'wp_restore_' + uuid4().hex, '/tmp/' + schema + '.dump'
    db.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(restored)))
    try:
        subprocess.run(['docker', 'exec', container, 'pg_dump', '-U', 'postgres', '-d', 'wikipulse_test',
                        '-Fc', '-n', schema, '-f', dump_path], check=True, capture_output=True)
        subprocess.run(['docker', 'exec', container, 'pg_restore', '-U', 'postgres', '-d', restored,
                        dump_path], check=True, capture_output=True)
        with psycopg.connect(make_conninfo(DSN, dbname=restored, options=f'-c search_path={schema}'),
                             autocommit=True) as check:
            MonotonicCoordinator(check).initialize()
            with pytest.raises(psycopg.Error):
                check.execute("UPDATE state SET tx=tx+1 WHERE wiki='enwiki'")
            assert check.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)
    finally:
        db.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(restored)))
        subprocess.run(['docker', 'exec', container, 'rm', '-f', dump_path], check=True, capture_output=True)


def test_shadow_install_rolls_back_if_evidence_tables_are_missing(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer

    db, store, tx, role = context
    db.execute('DROP TABLE policy2_collector_open_gap')
    with pytest.raises(ValueError, match='evidence tables'):
        install_shadow_advancer(db, role)
    assert db.execute('SELECT 1 FROM pg_roles WHERE rolname=%s', (role,)).fetchone() is None
    assert db.execute("SELECT to_regclass('policy2_shadow_advancer')").fetchone() == (None,)
    with pytest.raises(psycopg.Error):
        db.execute("UPDATE state SET tx=tx+1 WHERE wiki='enwiki'")
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)
    store.initialize()


def _closed_fixture_gap(context, *, conflicting=False, with_dispatcher=False):
    import json
    import math

    from ingestion.collector.app.history_pg_egress import Policy2Dispatcher

    db, store, tx, _ = context
    stamp = math.ceil(tx) + 10
    event = {'wiki': 'enwiki', 'type': 'edit', 'revision': {'new': 42},
             'timestamp': stamp, 'page_id': 9, 'collector_version': 'live-test'}
    Policy2KafkaStore(db, 'enwiki', KAFKA).apply_records(0, [(10, json.dumps(event))], low=0, high=11)
    store.record_observed_gap('enwiki', tx, tx + 120, cause='sse_eof')
    job, = store.prepare_observed_gap('enwiki', tx, [tx + 120])
    dispatcher = Policy2Dispatcher(db, cooldown_seconds=1)
    dispatcher.initialize()
    dispatcher.register()
    dispatcher.open_batch('enwiki')
    lease = store.claim('worker', lease_seconds=60)
    dispatcher.dispatch_page(job, lease.token, 'worker', lambda cursor: {
        'cursor': None, 'complete': True, 'missing': 0,
        'observations': [(40 if conflicting else 43, stamp + 1, 'new', 11),
                         (42, stamp, 'edit', 10 if conflicting else 9)],
    })
    dispatcher.close_batch('enwiki', allow_fixture=True)
    db.execute("UPDATE policy2_collector_ack SET connected_at=to_timestamp(%s) WHERE wiki='enwiki'", (tx + 120,))
    db.execute("UPDATE policy2_collector_ack_epochs SET connected_at=to_timestamp(%s) WHERE wiki='enwiki'", (tx + 120,))
    return (db, tx, job, dispatcher) if with_dispatcher else (db, tx, job)


def test_shadow_gap_merge_deduplicates_and_preserves_fence_and_frontier(context):
    from ingestion.collector.app.history_pg_shadow_gap import merge_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    assert merge_shadow_gap(db, 'enwiki', allow_fixture=True) == 1
    assert db.execute("SELECT revision_id,page_id,sources FROM revisions WHERE wiki='enwiki' ORDER BY revision_id").fetchall() == [
        (42, 9, 6), (43, 11, 2)]
    assert db.execute("SELECT sum(count) FROM minutes WHERE wiki='enwiki'").fetchone() == (2,)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)
    assert db.execute("SELECT frontier FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (tx,)
    assert merge_shadow_gap(db, 'enwiki', allow_fixture=True) == 0


def test_shadow_gap_merge_conflict_rolls_back_all_changes(context):
    from ingestion.collector.app.history_pg_shadow_gap import merge_shadow_gap

    db, tx, _ = _closed_fixture_gap(context, conflicting=True)
    with pytest.raises(ValueError, match='conflict'):
        merge_shadow_gap(db, 'enwiki', allow_fixture=True)
    assert db.execute("SELECT revision_id,page_id,sources FROM revisions WHERE wiki='enwiki'").fetchall() == [(42, 9, 4)]
    assert db.execute("SELECT sum(count) FROM minutes WHERE wiki='enwiki'").fetchone() == (1,)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_shadow_gap_merge_refuses_fixture_unless_explicit(context):
    from ingestion.collector.app.history_pg_shadow_gap import merge_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    with pytest.raises(ValueError, match='batch'):
        merge_shadow_gap(db, 'enwiki')
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_shadow_gap_merge_rejects_incomplete_receipt_chain(context):
    from ingestion.collector.app.history_pg_shadow_gap import merge_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    db.execute('DELETE FROM egress_page_receipts')
    with pytest.raises(ValueError, match='receipts'):
        merge_shadow_gap(db, 'enwiki', allow_fixture=True)
    assert db.execute("SELECT count(*) FROM revisions WHERE wiki='enwiki'").fetchone() == (1,)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_shadow_gap_merge_rejects_missing_page_stage(context):
    from ingestion.collector.app.history_pg_shadow_gap import merge_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    db.execute('DELETE FROM policy2_backfill_page_ids WHERE revision_id=43')
    with pytest.raises(ValueError, match='staged revision'):
        merge_shadow_gap(db, 'enwiki', allow_fixture=True)
    assert db.execute("SELECT count(*) FROM revisions WHERE wiki='enwiki'").fetchone() == (1,)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_shadow_gap_then_late_kafka_duplicate_does_not_increment_count(context):
    import json

    from ingestion.collector.app.history_pg_shadow_gap import merge_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    merge_shadow_gap(db, 'enwiki', allow_fixture=True)
    stamp = db.execute("SELECT event_time FROM revisions WHERE wiki='enwiki' AND revision_id=43").fetchone()[0]
    event = {'wiki': 'enwiki', 'type': 'new', 'revision': {'new': 43}, 'timestamp': int(stamp),
             'page_id': 11, 'collector_version': 'live-test'}
    Policy2KafkaStore(db, 'enwiki', KAFKA).apply_records(0, [(11, json.dumps(event))], low=0, high=12)
    assert db.execute("SELECT sources FROM revisions WHERE wiki='enwiki' AND revision_id=43").fetchone() == (6,)
    assert db.execute("SELECT sum(count) FROM minutes WHERE wiki='enwiki'").fetchone() == (2,)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_shadow_gap_merge_rejects_changed_stage_after_merge(context):
    from ingestion.collector.app.history_pg_shadow_gap import merge_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    merge_shadow_gap(db, 'enwiki', allow_fixture=True)
    db.execute('UPDATE policy2_backfill_page_ids SET page_id=99 WHERE revision_id=43')
    with pytest.raises(ValueError, match='changed'):
        merge_shadow_gap(db, 'enwiki', allow_fixture=True)
    assert db.execute("SELECT page_id FROM revisions WHERE wiki='enwiki' AND revision_id=43").fetchone() == (11,)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_shadow_gap_commit_advances_once_and_keeps_gap_evidence(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap, merge_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    merge_shadow_gap(db, 'enwiki', allow_fixture=True)
    install_shadow_advancer(db, context[3])
    assert commit_shadow_gap(db, 'enwiki', allow_fixture=True) == tx + 120
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx + 120,)
    assert db.execute("SELECT count(*) FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (0,)
    assert db.execute("SELECT resolved_until FROM policy2_shadow_gap_resolutions WHERE wiki='enwiki'").fetchone() == (tx + 120,)
    context[1].initialize()
    context[1].record_observed_gap('enwiki', tx, tx + 120, cause='sse_eof')
    assert db.execute("SELECT count(*) FROM policy2_issues WHERE wiki='enwiki'").fetchone() == (0,)
    from ingestion.collector.app.history_pg_monotonic import read_observed
    observed = read_observed(db, 'enwiki', tx, tx + 120)
    assert observed[1] == tx + 120 and observed[3] == 2


def test_shadow_gap_commit_rejects_changed_stage_and_keeps_frontier(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap, merge_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    merge_shadow_gap(db, 'enwiki', allow_fixture=True)
    install_shadow_advancer(db, context[3])
    db.execute('UPDATE policy2_backfill_page_ids SET page_id=99 WHERE revision_id=43')
    with pytest.raises(ValueError, match='changed'):
        commit_shadow_gap(db, 'enwiki', allow_fixture=True)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)
    assert db.execute("SELECT count(*) FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (1,)


def test_shadow_gap_commit_rolls_back_on_resolution_failure(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap, merge_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    merge_shadow_gap(db, 'enwiki', allow_fixture=True)
    install_shadow_advancer(db, context[3])
    db.execute('''CREATE FUNCTION reject_resolution() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'synthetic failure'; END $$''')
    db.execute('''CREATE TRIGGER reject_resolution BEFORE INSERT ON policy2_shadow_gap_resolutions
        FOR EACH ROW EXECUTE FUNCTION reject_resolution()''')
    with pytest.raises(psycopg.Error):
        commit_shadow_gap(db, 'enwiki', allow_fixture=True)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)
    assert db.execute("SELECT count(*) FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (1,)
    assert db.execute("SELECT count(*) FROM policy2_shadow_gap_resolutions WHERE wiki='enwiki'").fetchone() == (0,)


def test_shadow_gap_commit_resumes_in_contiguous_batches(context):
    from ingestion.collector.app.history_pg_egress import Policy2Dispatcher
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap

    db, store, tx, role = context
    store.record_observed_gap('enwiki', tx, tx + 240, cause='sse_eof')
    dispatcher = Policy2Dispatcher(db, cooldown_seconds=1)
    dispatcher.initialize()
    dispatcher.register()
    db.execute("UPDATE policy2_collector_ack SET connected_at=to_timestamp(%s) WHERE wiki='enwiki'", (tx + 240,))
    db.execute("UPDATE policy2_collector_ack_epochs SET connected_at=to_timestamp(%s) WHERE wiki='enwiki'", (tx + 240,))
    install_shadow_advancer(db, role)
    for index, (start, end) in enumerate(((tx, tx + 120), (tx + 120, tx + 240))):
        if index:
            dispatcher = Policy2Dispatcher(db, cooldown_seconds=1)
            dispatcher.register()
        job, = store.prepare_observed_gap('enwiki', tx, [end])
        dispatcher.open_batch('enwiki')
        lease = store.claim('worker', lease_seconds=60)
        db.execute("UPDATE egress_dispatcher SET next_allowed='-infinity'")
        dispatcher.dispatch_page(job, lease.token, 'worker', lambda cursor: {
            'cursor': None, 'complete': True, 'missing': 0,
            'observations': [(int(end), start + 1, 'edit', 20)],
        })
        dispatcher.close_batch('enwiki', allow_fixture=True)
        assert commit_shadow_gap(db, 'enwiki', allow_fixture=True) == end
        dispatcher.release()
        store = MonotonicCoordinator(db)  # Simulate a fresh coordinator after restart.
        store.initialize()
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx + 240,)
    assert db.execute("SELECT resolved_until FROM policy2_shadow_gap_resolutions WHERE wiki='enwiki'").fetchone() == (tx + 240,)


def test_shadow_gap_commit_rejects_batch_over_five_minutes(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    install_shadow_advancer(db, context[3])
    db.execute("UPDATE reconciliation_fences SET query_end=%s WHERE wiki='enwiki'", (tx + 301,))
    with pytest.raises(ValueError, match='five minutes'):
        commit_shadow_gap(db, 'enwiki', allow_fixture=True)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_shadow_reader_refuses_incomplete_resolution_evidence(context):
    from ingestion.collector.app.history_pg_monotonic import read_observed
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    install_shadow_advancer(db, context[3])
    commit_shadow_gap(db, 'enwiki', allow_fixture=True)
    db.execute("UPDATE policy2_shadow_gap_resolutions SET resolved_until=%s WHERE wiki='enwiki'", (tx,))
    with pytest.raises(psycopg.errors.ObjectNotInPrerequisiteState):
        read_observed(db, 'enwiki', tx, tx + 120)
    with pytest.raises(ValueError, match='gap is missing'):
        context[1].initialize()


def test_shadow_gap_commit_waits_for_kafka_ack_barrier(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    install_shadow_advancer(db, context[3])
    db.execute("UPDATE policy2_kafka_checkpoints SET next_offset=9 WHERE wiki='enwiki'")
    with pytest.raises(ValueError, match='backlog'):
        commit_shadow_gap(db, 'enwiki', allow_fixture=True)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)
    assert db.execute("SELECT count(*) FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (1,)


def test_shadow_gap_commit_rejects_ack_before_gap_end(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    install_shadow_advancer(db, context[3])
    db.execute("UPDATE policy2_collector_ack SET marker_at=to_timestamp(%s) WHERE wiki='enwiki'", (tx + 30,))
    with pytest.raises(ValueError, match='ACK'):
        commit_shadow_gap(db, 'enwiki', allow_fixture=True)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_shadow_gap_keeps_fixed_ack_barrier_while_new_events_arrive(context):
    from psycopg.types.json import Jsonb

    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    install_shadow_advancer(db, context[3])
    db.execute("UPDATE policy2_kafka_checkpoints SET next_offset=9 WHERE wiki='enwiki'")
    with pytest.raises(ValueError, match='backlog'):
        commit_shadow_gap(db, 'enwiki', allow_fixture=True)
    db.execute("UPDATE policy2_collector_ack SET vector=%s WHERE wiki='enwiki'", (Jsonb({'0': 20}),))
    db.execute("UPDATE policy2_collector_ack_epochs SET vector=%s WHERE wiki='enwiki'", (Jsonb({'0': 20}),))
    db.execute("UPDATE policy2_kafka_checkpoints SET next_offset=10 WHERE wiki='enwiki'")
    assert commit_shadow_gap(db, 'enwiki', allow_fixture=True) == tx + 120


def test_shadow_gap_rejects_ack_from_connection_before_gap_ended(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    install_shadow_advancer(db, context[3])
    db.execute("UPDATE policy2_collector_ack SET connected_at=to_timestamp(%s) WHERE wiki='enwiki'", (tx - 1,))
    db.execute("UPDATE policy2_collector_ack_epochs SET connected_at=to_timestamp(%s) WHERE wiki='enwiki'", (tx - 1,))
    with pytest.raises(ValueError, match='ACK'):
        commit_shadow_gap(db, 'enwiki', allow_fixture=True)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_shadow_gap_barrier_rejects_changed_observed_gap(context):
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_gap import commit_shadow_gap

    db, tx, _ = _closed_fixture_gap(context)
    install_shadow_advancer(db, context[3])
    db.execute("UPDATE policy2_kafka_checkpoints SET next_offset=9 WHERE wiki='enwiki'")
    with pytest.raises(ValueError, match='backlog'):
        commit_shadow_gap(db, 'enwiki', allow_fixture=True)
    db.execute("UPDATE policy2_observed_gaps SET end_time=%s WHERE wiki='enwiki'", (tx + 180,))
    db.execute("UPDATE policy2_kafka_checkpoints SET next_offset=10 WHERE wiki='enwiki'")
    with pytest.raises(ValueError, match='changed'):
        commit_shadow_gap(db, 'enwiki', allow_fixture=True)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)


def test_gap_progress_failure_rolls_back_frontier_and_dispatcher(context):
    from psycopg import sql

    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_recovery import _finish_gap_batch

    db, tx, _, dispatcher = _closed_fixture_gap(context, with_dispatcher=True)
    install_shadow_advancer(db, context[3])
    child = db.execute('SELECT current_schema()').fetchone()[0]
    progress = 'wp_shadow_progress_' + uuid4().hex
    db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(progress)))
    try:
        db.execute(sql.SQL('''CREATE TABLE {}.policy2_shadow_gap_progress (
            wiki TEXT PRIMARY KEY,schema_name TEXT NOT NULL,gap_start DOUBLE PRECISION NOT NULL,
            frontier DOUBLE PRECISION NOT NULL,target_end DOUBLE PRECISION NOT NULL,status TEXT NOT NULL)''')
                   .format(sql.Identifier(progress)))
        db.execute(sql.SQL('INSERT INTO {}.policy2_shadow_gap_progress VALUES(%s,%s,%s,%s,%s,%s)')
                   .format(sql.Identifier(progress)), ('enwiki', child, tx, tx, tx + 120, 'preparing'))
        db.execute(sql.SQL('''CREATE FUNCTION {}.reject_progress() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'synthetic failure'; END $$''').format(sql.Identifier(progress)))
        db.execute(sql.SQL('''CREATE TRIGGER reject_progress BEFORE UPDATE ON {}.policy2_shadow_gap_progress
            FOR EACH ROW EXECUTE FUNCTION {}.reject_progress()''').format(sql.Identifier(progress), sql.Identifier(progress)))
        with pytest.raises(psycopg.Error):
            _finish_gap_batch(db, 'enwiki', dispatcher, tx, tx + 120, 'preparing', 'partial',
                              progress_schema=progress, allow_fixture=True)
        assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)
        assert db.execute("SELECT count(*) FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (1,)
        assert db.execute('SELECT status FROM egress_dispatcher').fetchone() == ('idle',)
        assert db.execute(sql.SQL('SELECT frontier,status FROM {}.policy2_shadow_gap_progress')
                          .format(sql.Identifier(progress))).fetchone() == (tx, 'preparing')
    finally:
        db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(progress)))


def test_gap_progress_commits_with_frontier_and_dispatcher_release(context):
    from psycopg import sql

    from ingestion.collector.app.history_pg_egress import Policy2Dispatcher
    from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
    from ingestion.collector.app.history_pg_shadow_recovery import _finish_gap_batch

    db, tx, _, dispatcher = _closed_fixture_gap(context, with_dispatcher=True)
    install_shadow_advancer(db, context[3])
    child = db.execute('SELECT current_schema()').fetchone()[0]
    progress = 'wp_shadow_progress_' + uuid4().hex
    db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(progress)))
    try:
        db.execute(sql.SQL('''CREATE TABLE {}.policy2_shadow_gap_progress (
            wiki TEXT PRIMARY KEY,schema_name TEXT NOT NULL,gap_start DOUBLE PRECISION NOT NULL,
            frontier DOUBLE PRECISION NOT NULL,target_end DOUBLE PRECISION NOT NULL,status TEXT NOT NULL)''')
                   .format(sql.Identifier(progress)))
        db.execute(sql.SQL('INSERT INTO {}.policy2_shadow_gap_progress VALUES(%s,%s,%s,%s,%s,%s)')
                   .format(sql.Identifier(progress)), ('enwiki', child, tx, tx, tx + 120, 'preparing'))
        assert _finish_gap_batch(db, 'enwiki', dispatcher, tx, tx + 120, 'preparing', 'complete',
                                 progress_schema=progress, allow_fixture=True) == tx + 120
        assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx + 120,)
        assert db.execute(sql.SQL('SELECT frontier,status FROM {}.policy2_shadow_gap_progress')
                          .format(sql.Identifier(progress))).fetchone() == (tx + 120, 'complete')
        assert db.execute('SELECT status FROM egress_dispatcher').fetchone() == ('released',)
        replacement = Policy2Dispatcher(db, cooldown_seconds=1)
        replacement.register()
    finally:
        db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(progress)))
