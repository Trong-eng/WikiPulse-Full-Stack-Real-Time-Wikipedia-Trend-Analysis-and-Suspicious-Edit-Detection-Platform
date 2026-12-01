"""Policy 2 must not silently reuse the rewinding PostgreSQL prototype."""

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

psycopg = pytest.importorskip('psycopg')
DSN = os.environ.get('WIKIPULSE_TEST_PG_DSN')
pytestmark = pytest.mark.skipif(not DSN, reason='isolated PostgreSQL DSN not configured')


@pytest.fixture
def empty_store():
    from psycopg import sql

    schema = 'wp_monotonic_' + uuid4().hex
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            coordinator = MonotonicCoordinator(db)
            coordinator.initialize()
            yield coordinator
        finally:
            db.execute('SET search_path TO public')
            db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))


@pytest.fixture
def store(empty_store):
    empty_store.db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('enwiki',1000,2000)")
    return empty_store


def test_rewind_and_unproven_advancement_are_blocked(store):
    with pytest.raises(ValueError):
        store.invalidate_after_rewind('enwiki', 1900)
    for tx in (1900, 2001, 2301):
        with pytest.raises(psycopg.Error):
            store.db.execute("UPDATE state SET tx=%s WHERE wiki='enwiki'", (tx,))
        assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    for statement in ("DELETE FROM state WHERE wiki='enwiki'",
                      "UPDATE state SET scope_start=0 WHERE wiki='enwiki'"):
        with pytest.raises(psycopg.Error):
            store.db.execute(statement)


def test_legacy_coordinator_cannot_queue_or_claim_policy2_jobs(store):
    from ingestion.collector.app.history_pg_jobs import Coordinator

    legacy = Coordinator(store.db)
    with pytest.raises(ValueError, match='schema'):
        legacy.create_batch('enwiki', [2100.0], overlap_seconds=300)
    with pytest.raises(ValueError, match='schema'):
        legacy.claim('old-worker', lease_seconds=10)
    assert store.db.execute('SELECT count(*) FROM backfill_jobs').fetchone() == (0,)


def test_policy2_schedules_only_inside_a_recorded_gap(store):
    db = store.db
    with pytest.raises(ValueError, match='gap'):
        store.prepare_observed_gap('enwiki', 2000, [2050, 2100])
    store.record_observed_gap('enwiki', 2000, 2100, cause='sse_eof')
    with pytest.raises(ValueError, match='gap'):
        store.prepare_observed_gap('enwiki', 2000, [2050, 2101])
    ids = store.prepare_observed_gap('enwiki', 2000, [2050, 2100])
    assert len(ids) == 2
    assert db.execute('SELECT start_time,end_time,query_start FROM backfill_jobs ORDER BY start_time').fetchall() == [
        (2000.0, 2050.0, 2000.0), (2050.0, 2100.0, 2050.0)]
    assert db.execute('SELECT frontier,query_start,query_end FROM reconciliation_fences').fetchone() == (
        2000.0, 2000.0, 2100.0)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    assert store.claim('worker', lease_seconds=10) is not None
    with pytest.raises(ValueError, match='fenced'):
        store.prepare_observed_gap('enwiki', 2000, [2100])


def test_observed_gap_overlapping_frontier_fences_without_rewind(store):
    from ingestion.collector.app.history_pg_monotonic import read_observed

    store.record_observed_gap('enwiki', 1990, 2100, cause='sse_eof')
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    assert store.db.execute('SELECT kind,event_time FROM policy2_issues').fetchone() == ('gap_before_tx', 1990.0)
    assert store.db.execute('SELECT frontier,query_start,batch_id FROM reconciliation_fences').fetchone() == (
        2000.0, 1990.0, None)
    with pytest.raises(psycopg.Error):
        read_observed(store.db, 'enwiki', 1900, 2100)
    with pytest.raises(ValueError, match='fenced'):
        store.prepare_observed_gap('enwiki', 1990, [2100])


def test_observed_gap_outside_scope_does_not_fence(store):
    store.record_observed_gap('enwiki', 900, 1000, cause='sse_eof')
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (0,)


def test_policy2_refuses_old_gap_missing_issue_and_fence(store):
    from ingestion.collector.app.history_pg_monotonic import read_observed

    store.db.execute("INSERT INTO policy2_observed_gaps VALUES('enwiki',1990,2100,'sse_eof')")
    with pytest.raises(ValueError, match='gap.*issue'):
        store.initialize()
    with pytest.raises(psycopg.Error):
        read_observed(store.db, 'enwiki', 1900, 2100)


def test_policy2_gap_evidence_is_immutable_and_queue_is_atomic(store):
    db = store.db
    store.record_observed_gap('enwiki', 2020, 2100, cause='sse_transport_error')
    assert not store.record_observed_gap('enwiki', 2020, 2100, cause='sse_transport_error')
    with pytest.raises(ValueError, match='changed'):
        store.record_observed_gap('enwiki', 2020, 2101, cause='sse_transport_error')
    before = db.execute("SELECT generation,tx FROM state WHERE wiki='enwiki'").fetchone()
    db.execute('''CREATE FUNCTION reject_policy2_job() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'synthetic job failure'; END $$''')
    db.execute('''CREATE TRIGGER reject_job BEFORE INSERT ON backfill_jobs
        FOR EACH ROW EXECUTE FUNCTION reject_policy2_job()''')
    with pytest.raises(psycopg.Error):
        store.prepare_observed_gap('enwiki', 2020, [2050, 2100])
    assert db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (0,)
    assert db.execute('SELECT count(*) FROM backfill_jobs').fetchone() == (0,)
    assert db.execute("SELECT generation,tx FROM state WHERE wiki='enwiki'").fetchone() == before


def test_collector_gap_import_checks_identity_and_preserves_existing_gaps(store, tmp_path):
    from ingestion.collector.app.checkpoint import CheckpointError
    from ingestion.collector.app.history_live_observations import LiveObservations
    from ingestion.collector.app.history_pg_monotonic import import_collector_gaps

    identity = dict(source='https://example.invalid/sse', broker='synthetic:9092',
                    topic='synthetic', run_id='test-run')
    path = tmp_path / 'collector.sqlite'
    with LiveObservations(path, **identity) as log:
        with log.db:
            log.db.execute('DELETE FROM observations')
            log.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
                ('sse_connected', '1970-01-01T00:33:20+00:00'),
                ('sse_eof', '1970-01-01T00:34:00+00:00'),
                ('sse_connected', '1970-01-01T00:35:00+00:00')])
        assert import_collector_gaps(store, 'enwiki', path, **identity) == 1
        assert import_collector_gaps(store, 'enwiki', path, **identity) == 0
        assert store.db.execute('SELECT start_time,end_time,cause FROM policy2_observed_gaps').fetchone() == (
            2040.0, 2100.0, 'sse_eof')
        with pytest.raises(CheckpointError):
            import_collector_gaps(store, 'enwiki', path, **{**identity, 'run_id': 'wrong'})
        second = tmp_path / 'other.sqlite'
        other_identity = {**identity, 'run_id': 'other'}
        with LiveObservations(second, **other_identity):
            with pytest.raises(ValueError, match='identity changed'):
                import_collector_gaps(store, 'enwiki', second, **other_identity)
        with log.db:
            log.db.execute('DELETE FROM observations')
            log.db.execute("INSERT INTO observations(kind,observed_at) VALUES"
                           "('sse_connected','1970-01-01T00:35:00+00:00')")
        with pytest.raises(ValueError, match='disappeared'):
            import_collector_gaps(store, 'enwiki', path, **identity)
        assert store.db.execute('SELECT count(*) FROM policy2_observed_gaps').fetchone() == (1,)


def test_collector_gap_import_defers_open_gap(store, tmp_path):
    from ingestion.collector.app.history_live_observations import LiveObservations
    from ingestion.collector.app.history_pg_monotonic import import_collector_gaps

    identity = dict(source='https://example.invalid/sse', broker='synthetic:9092',
                    topic='synthetic', run_id='test-run')
    path = tmp_path / 'open.sqlite'
    with LiveObservations(path, **identity) as log:
        with log.db:
            log.db.execute('DELETE FROM observations')
            log.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
                ('sse_connected', '1970-01-01T00:33:20+00:00'),
                ('sse_eof', '1970-01-01T00:34:00+00:00')])
        with pytest.raises(ValueError, match='still open'):
            import_collector_gaps(store, 'enwiki', path, **identity)
        assert store.db.execute('SELECT count(*) FROM policy2_observed_gaps').fetchone() == (0,)
        assert store.db.execute('SELECT count(*) FROM policy2_collector_source').fetchone() == (0,)


def test_collector_ack_import_persists_and_marks_disconnect_unknown(store, tmp_path):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from ingestion.collector.app.history_live_observations import LiveObservations
    from ingestion.collector.app.history_pg_monotonic import import_collector_ack

    identity = dict(source='https://example.invalid/sse', broker='synthetic:9092',
                    topic='synthetic', run_id='test-run')
    path = tmp_path / 'ack.sqlite'
    with LiveObservations(path, **identity, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        log.observe('sse_connected')
        stamp = datetime.now(timezone.utc).isoformat()
        log.record_ack_prefix(epoch, 'a' * 32, stamp, None,
                              SimpleNamespace(topic='synthetic', partition=0, offset=9))
        assert import_collector_ack(store, 'enwiki', path, **identity) == 'observed'
        assert store.db.execute('SELECT epoch,vector FROM policy2_collector_ack WHERE wiki=%s',
                                ('enwiki',)).fetchone() == (epoch, {'0': 10})
        log.close_epoch(epoch)
        log.observe('sse_eof')
        assert import_collector_ack(store, 'enwiki', path, **identity) == 'unknown'
        assert store.db.execute('SELECT epoch,vector FROM policy2_collector_ack WHERE wiki=%s',
                                ('enwiki',)).fetchone() == (None, None)
        assert store.db.execute('SELECT cause FROM policy2_collector_open_gap').fetchone() == ('sse_eof',)
        new_epoch = log.begin_epoch()
        log.observe('sse_connected')
        log.record_ack_prefix(new_epoch, 'b' * 32, datetime.now(timezone.utc).isoformat(), None,
                              SimpleNamespace(topic='synthetic', partition=0, offset=10))
        assert import_collector_ack(store, 'enwiki', path, **identity) == 'observed'
        assert store.db.execute('SELECT count(*) FROM policy2_collector_open_gap').fetchone() == (0,)
        assert store.db.execute('SELECT cause FROM policy2_observed_gaps').fetchone() == ('sse_eof',)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_collector_ack_import_rejects_identity_or_marker_regression(store, tmp_path):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from ingestion.collector.app.checkpoint import CheckpointError
    from ingestion.collector.app.history_live_observations import LiveObservations
    from ingestion.collector.app.history_pg_monotonic import import_collector_ack

    identity = dict(source='https://example.invalid/sse', broker='synthetic:9092',
                    topic='synthetic', run_id='test-run')
    path = tmp_path / 'ack.sqlite'
    with LiveObservations(path, **identity, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        log.observe('sse_connected')
        stamp = datetime.now(timezone.utc).isoformat()
        log.record_ack_prefix(epoch, 'a' * 32, stamp, None,
                              SimpleNamespace(topic='synthetic', partition=0, offset=9))
        import_collector_ack(store, 'enwiki', path, **identity)
        with pytest.raises(CheckpointError):
            import_collector_ack(store, 'enwiki', path, **{**identity, 'run_id': 'other'})
        with log.db:
            log.db.execute("UPDATE ack_prefix SET vector='{\"0\":9}'")
        with pytest.raises(ValueError, match='regression'):
            import_collector_ack(store, 'enwiki', path, **identity)
        with log.db:
            log.db.execute("UPDATE ack_prefix SET vector='{\"0\":11}'")
        with pytest.raises(ValueError, match='regression'):
            import_collector_ack(store, 'enwiki', path, **identity)
        assert store.db.execute('SELECT vector FROM policy2_collector_ack').fetchone() == ({'0': 10},)
        assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_collector_ack_rejects_new_epoch_without_new_connection_event(store, tmp_path):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from ingestion.collector.app.history_live_observations import LiveObservations
    from ingestion.collector.app.history_pg_monotonic import import_collector_ack

    identity = dict(source='https://example.invalid/sse', broker='synthetic:9092',
                    topic='synthetic', run_id='test-run')
    path = tmp_path / 'ack.sqlite'
    with LiveObservations(path, **identity, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        log.observe('sse_connected')
        log.record_ack_prefix(epoch, 'a' * 32, datetime.now(timezone.utc).isoformat(), None,
                              SimpleNamespace(topic='synthetic', partition=0, offset=9))
        import_collector_ack(store, 'enwiki', path, **identity)
        new_epoch = log.begin_epoch()
        log.record_ack_prefix(new_epoch, 'b' * 32, datetime.now(timezone.utc).isoformat(), None,
                              SimpleNamespace(topic='synthetic', partition=0, offset=10))
        with pytest.raises(ValueError, match='epoch'):
            import_collector_ack(store, 'enwiki', path, **identity)
        assert store.db.execute('SELECT epoch,vector FROM policy2_collector_ack').fetchone() == (epoch, {'0': 10})


def test_collector_ack_rejects_disappearing_open_gap(store, tmp_path):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from ingestion.collector.app.history_live_observations import LiveObservations
    from ingestion.collector.app.history_pg_monotonic import import_collector_ack

    identity = dict(source='https://example.invalid/sse', broker='synthetic:9092',
                    topic='synthetic', run_id='test-run')
    path = tmp_path / 'ack.sqlite'
    with LiveObservations(path, **identity, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        log.observe('sse_connected')
        log.record_ack_prefix(epoch, 'a' * 32, datetime.now(timezone.utc).isoformat(), None,
                              SimpleNamespace(topic='synthetic', partition=0, offset=9))
        import_collector_ack(store, 'enwiki', path, **identity)
        log.close_epoch(epoch)
        log.observe('sse_eof')
        import_collector_ack(store, 'enwiki', path, **identity)
        with log.db:
            log.db.execute("DELETE FROM observations WHERE kind='sse_eof'")
            log.db.execute("INSERT INTO observations(kind,observed_at) VALUES('restart',?)",
                           (datetime.now(timezone.utc).isoformat(),))
        with pytest.raises(ValueError, match='open gap disappeared'):
            import_collector_ack(store, 'enwiki', path, **identity)
        assert store.db.execute('SELECT cause FROM policy2_collector_open_gap').fetchone() == ('sse_eof',)
        assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_live_inspector_reads_one_postgres_snapshot_and_never_advances(empty_store, tmp_path):
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace

    from ingestion.collector.app.history_live_observations import LiveObservations, _identity
    from ingestion.collector.app.history_pg_batch_commit import inspect_live_advance
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore
    from ingestion.collector.app.history_pg_monotonic import import_collector_ack

    now = datetime.now(timezone.utc)
    tx = now - timedelta(seconds=60)
    empty_store.db.execute('INSERT INTO state(wiki,scope_start,tx) VALUES(%s,%s,%s)',
                           ('enwiki', (tx - timedelta(days=1)).timestamp(), tx.timestamp()))
    identity = dict(source='https://example.invalid/sse', broker='synthetic:9092',
                    topic='synthetic', run_id='test-run')
    kafka_id = ('synthetic-instance', 'AQIDBAUGBwgJCgsMDQ4PEA', 'ERITFBUWFxgZGhscHR4fIA', 'synthetic')
    writer = Policy2KafkaStore(empty_store.db, 'enwiki', kafka_id)
    writer.initialize({0: 10, 1: 20})
    path = tmp_path / 'ack-inspect.sqlite'
    with LiveObservations(path, **identity, ack_telemetry=True) as log:
        epoch = log.begin_epoch()
        with log.db:
            log.db.execute('DELETE FROM observations')
            log.db.execute("INSERT INTO observations(kind,observed_at) VALUES('sse_connected',?)",
                           ((tx - timedelta(seconds=1)).isoformat(),))
        log.record_ack_prefix(epoch, 'a' * 32, (now - timedelta(seconds=4)).isoformat(), None,
                              SimpleNamespace(topic='synthetic', partition=0, offset=9))
        log.record_ack_prefix(epoch, 'b' * 32, (now - timedelta(seconds=2)).isoformat(), None,
                              SimpleNamespace(topic='synthetic', partition=1, offset=19))
        import_collector_ack(empty_store, 'enwiki', path, **identity)
        source_id = _identity(**identity)
        proposal = inspect_live_advance(empty_store.db, 'enwiki', source_id, kafka_id)
        assert proposal.status == 'ready' and tx < proposal.target <= now
        assert proposal.commit_allowed is False
        assert empty_store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx.timestamp(),)
        empty_store.db.execute("UPDATE policy2_kafka_checkpoints SET next_offset=9 WHERE wiki='enwiki' AND partition=0")
        assert inspect_live_advance(empty_store.db, 'enwiki', source_id, kafka_id).status == 'backlog'
        assert inspect_live_advance(empty_store.db, 'enwiki', 'f' * 64, kafka_id).status == 'unknown'
        assert empty_store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx.timestamp(),)


def test_policy2_leases_do_not_claim_queries_before_frontier(store):
    db = store.db
    db.execute("INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end,batch_id) "
               "VALUES('enwiki',2000,2000,2200,'batch')")
    db.execute("INSERT INTO backfill_jobs(wiki,start_time,end_time,query_start,coverage_epoch,batch_id,status) "
               "VALUES('enwiki',2000,2100,1999,0,'batch','queued')")
    assert store.claim('worker', lease_seconds=10) is None
    db.execute("UPDATE backfill_jobs SET query_start=2000 WHERE wiki='enwiki'")
    lease = store.claim('worker', lease_seconds=10)
    assert lease is not None
    store.save_page(lease.id, lease.token, 'worker', cursor=None, complete=True, missing=0,
                    observations=[(7, 2050.0, 'edit')])
    assert db.execute('SELECT status FROM backfill_jobs').fetchone() == ('complete',)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


@pytest.mark.parametrize('start,end,query', [
    (1999, 2100, 2000), (2000, 2201, 2000), (2000, 2100, 2001),
    (2100, 2100, 2100), (2100, 2000, 2100),
])
def test_policy2_refuses_jobs_outside_their_fence(store, start, end, query):
    db = store.db
    db.execute("INSERT INTO reconciliation_fences VALUES('enwiki',2000,2000,2200,'batch')")
    db.execute("INSERT INTO backfill_jobs(wiki,start_time,end_time,query_start,coverage_epoch,batch_id,status) "
               "VALUES('enwiki',%s,%s,%s,0,'batch','queued')", (start, end, query))
    assert store.claim('worker', lease_seconds=10) is None


def test_policy2_refuses_page_if_job_bounds_changed_after_claim(store):
    from ingestion.collector.app.history_pg_jobs import StaleLease

    db = store.db
    db.execute("INSERT INTO reconciliation_fences VALUES('enwiki',2000,2000,2200,'batch')")
    db.execute("INSERT INTO backfill_jobs(wiki,start_time,end_time,query_start,coverage_epoch,batch_id,status) "
               "VALUES('enwiki',2000,2100,2000,0,'batch','queued')")
    lease = store.claim('worker', lease_seconds=10)
    db.execute("UPDATE backfill_jobs SET end_time=2300 WHERE id=%s", (lease.id,))
    with pytest.raises(StaleLease):
        store.save_page(lease.id, lease.token, 'worker', cursor=None, complete=True, missing=0,
                        observations=[(7, 2250.0, 'edit')])
    assert db.execute('SELECT count(*) FROM backfill_observations').fetchone() == (0,)


def test_policy2_conflict_evidence_is_committed_before_error(store):
    from ingestion.collector.app.history_pg_jobs import SourceConflict

    db = store.db
    db.execute("INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end,batch_id) "
               "VALUES('enwiki',2000,2000,2100,'batch')")
    db.execute("INSERT INTO backfill_jobs(wiki,start_time,end_time,query_start,coverage_epoch,batch_id,status) "
               "VALUES('enwiki',2000,2100,2000,0,'batch','queued')")
    lease = store.claim('worker', lease_seconds=10)
    store.save_page(lease.id, lease.token, 'worker', cursor='next', missing=0,
                    observations=[(7, 2050.0, 'edit')])
    with pytest.raises(SourceConflict):
        store.save_page(lease.id, lease.token, 'worker', cursor=None, complete=True, missing=0,
                        observations=[(7, 2051.0, 'edit')])
    assert db.execute('SELECT count(*) FROM backfill_conflicts').fetchone() == (1,)
    assert db.execute('SELECT status FROM backfill_jobs').fetchone() == ('blocked',)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_policy2_stages_page_id_and_enriches_missing_value(store):
    store.record_observed_gap('enwiki', 2000, 2100, cause='sse_eof')
    store.prepare_observed_gap('enwiki', 2000, [2100])
    lease = store.claim('worker', lease_seconds=10)
    store.save_page_with_ids(lease.id, lease.token, 'worker', cursor='next', missing=0,
                             observations=[(7, 2050.0, 'edit', None)])
    store.save_page_with_ids(lease.id, lease.token, 'worker', cursor=None, complete=True, missing=0,
                             observations=[(7, 2050.0, 'edit', 42)])
    assert store.db.execute('SELECT revision_id,page_id FROM policy2_backfill_page_ids').fetchall() == [(7, 42)]
    assert store.db.execute('SELECT count(*) FROM backfill_observations').fetchone() == (1,)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_policy2_existing_schema_without_page_id_stage_fails_closed(store):
    store.db.execute('DROP TABLE policy2_backfill_page_conflicts')
    store.db.execute('DROP TABLE policy2_backfill_page_ids')
    with pytest.raises(ValueError, match='incomplete or unprotected policy 2 schema'):
        store.initialize()
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_policy2_explicit_page_stage_upgrade_preserves_existing_work(store):
    from ingestion.collector.app.history_pg_monotonic import upgrade_page_id_stage

    store.record_observed_gap('enwiki', 2000, 2100, cause='sse_eof')
    store.prepare_observed_gap('enwiki', 2000, [2100])
    lease = store.claim('worker', lease_seconds=10)
    store.save_page(lease.id, lease.token, 'worker', cursor='next', missing=0,
                    observations=[(7, 2050.0, 'edit')])
    store.db.execute('DROP TABLE policy2_backfill_page_conflicts')
    store.db.execute('DROP TABLE policy2_backfill_page_ids')
    upgrade_page_id_stage(store.db)
    store.initialize()
    assert store.db.execute('SELECT job_id,revision_id,page_id FROM policy2_backfill_page_ids').fetchall() == [(lease.id, 7, None)]
    assert store.db.execute('SELECT cursor FROM backfill_jobs WHERE id=%s', (lease.id,)).fetchone() == ('next',)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    upgrade_page_id_stage(store.db)


def test_policy2_page_stage_upgrade_rejects_partial_or_other_damage(store):
    from ingestion.collector.app.history_pg_monotonic import upgrade_page_id_stage

    store.db.execute('DROP TABLE policy2_backfill_page_conflicts')
    with pytest.raises(ValueError):
        upgrade_page_id_stage(store.db)
    store.db.execute('DROP TABLE policy2_backfill_page_ids')
    store.db.execute('DROP TABLE policy2_observations')
    with pytest.raises(ValueError):
        upgrade_page_id_stage(store.db)
    assert store.db.execute("SELECT to_regclass('policy2_backfill_page_ids')").fetchone() == (None,)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_policy2_dispatcher_stages_source_page_only_with_recorded_gap(store):
    from datetime import datetime, timezone

    from ingestion.collector.app.history_pg_egress import Policy2Dispatcher
    from ingestion.collector.app.history_pg_source import RecentChangesPageClient

    class Response:
        headers = {}
        def raise_for_status(self):
            pass
        def json(self):
            return {'query': {'recentchanges': [{'type': 'edit', 'revid': 7, 'pageid': 42,
                                                  'timestamp': '1970-01-01T00:34:10Z'}]}}

    class Session:
        def __init__(self):
            self.calls = []
        def get(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return Response()

    store.record_observed_gap('enwiki', 2000, 2100, cause='sse_eof')
    job, = store.prepare_observed_gap('enwiki', 2000, [2100])
    dispatcher = Policy2Dispatcher(store.db, cooldown_seconds=1)
    dispatcher.initialize()
    dispatcher.register()
    dispatcher.open_batch('enwiki')
    lease = store.claim('worker', lease_seconds=60)
    session = Session()
    client = RecentChangesPageClient(session, clock=lambda: datetime.fromtimestamp(2500, timezone.utc))
    dispatcher.dispatch_recentchanges(job, lease.token, 'worker', client)
    assert len(session.calls) == 1
    assert session.calls[0][1]['params']['rcstart'] == '1970-01-01T00:33:20Z'
    assert store.db.execute('SELECT revision_id,page_id FROM policy2_backfill_page_ids').fetchall() == [(7, 42)]
    assert store.db.execute('SELECT source_kind FROM egress_page_receipts').fetchone() == ('recentchanges',)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_policy2_dispatcher_rechecks_gap_before_network(store):
    from datetime import datetime, timezone

    from ingestion.collector.app.history_pg_egress import EgressBlocked, Policy2Dispatcher
    from ingestion.collector.app.history_pg_source import RecentChangesPageClient

    class Session:
        def get(self, *args, **kwargs):
            pytest.fail('network must not run without gap evidence')

    store.record_observed_gap('enwiki', 2000, 2100, cause='sse_eof')
    job, = store.prepare_observed_gap('enwiki', 2000, [2100])
    dispatcher = Policy2Dispatcher(store.db, cooldown_seconds=1)
    dispatcher.initialize()
    dispatcher.register()
    dispatcher.open_batch('enwiki')
    lease = store.claim('worker', lease_seconds=60)
    store.db.execute('DELETE FROM policy2_observed_gaps')
    client = RecentChangesPageClient(Session(), clock=lambda: datetime.fromtimestamp(2500, timezone.utc))
    with pytest.raises(EgressBlocked, match='recorded gap'):
        dispatcher.dispatch_recentchanges(job, lease.token, 'worker', client)
    assert store.db.execute('SELECT status FROM egress_dispatcher').fetchone() == ('idle',)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_policy2_dispatcher_can_close_repair_ahead_of_kafka_frontier(store):
    from ingestion.collector.app.history_pg_egress import Policy2Dispatcher

    store.record_observed_gap('enwiki', 2050, 2100, cause='sse_eof')
    job, = store.prepare_observed_gap('enwiki', 2050, [2100])
    dispatcher = Policy2Dispatcher(store.db, cooldown_seconds=1)
    dispatcher.initialize()
    dispatcher.register()
    dispatcher.open_batch('enwiki')
    lease = store.claim('worker', lease_seconds=60)
    dispatcher.dispatch_page(job, lease.token, 'worker', lambda cursor: {
        'cursor': None, 'complete': True, 'missing': 0,
        'observations': [(7, 2070.0, 'edit', 42)],
    })
    dispatcher.close_batch('enwiki', allow_fixture=True)
    assert store.db.execute('SELECT status FROM egress_batches').fetchone() == ('closed_fixture',)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    assert store.db.execute('SELECT query_start,query_end FROM reconciliation_fences').fetchone() == (2050.0, 2100.0)


def test_policy2_dispatcher_cannot_close_if_gap_evidence_disappears(store):
    from ingestion.collector.app.history_pg_egress import EgressBlocked, Policy2Dispatcher

    store.record_observed_gap('enwiki', 2050, 2100, cause='sse_eof')
    job, = store.prepare_observed_gap('enwiki', 2050, [2100])
    dispatcher = Policy2Dispatcher(store.db, cooldown_seconds=1)
    dispatcher.initialize()
    dispatcher.register()
    dispatcher.open_batch('enwiki')
    lease = store.claim('worker', lease_seconds=60)
    dispatcher.dispatch_page(job, lease.token, 'worker', lambda cursor: {
        'cursor': None, 'complete': True, 'missing': 0, 'observations': [],
    })
    store.db.execute('DELETE FROM policy2_observed_gaps')
    with pytest.raises(EgressBlocked, match='recorded gap'):
        dispatcher.close_batch('enwiki', allow_fixture=True)
    assert store.db.execute('SELECT status FROM egress_batches').fetchone() == ('open',)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_policy2_page_id_conflict_blocks_job_and_preserves_evidence(store):
    from ingestion.collector.app.history_pg_jobs import SourceConflict

    store.record_observed_gap('enwiki', 2000, 2100, cause='sse_eof')
    store.prepare_observed_gap('enwiki', 2000, [2100])
    lease = store.claim('worker', lease_seconds=10)
    store.save_page_with_ids(lease.id, lease.token, 'worker', cursor='next', missing=0,
                             observations=[(7, 2050.0, 'edit', 42)])
    with pytest.raises(SourceConflict):
        store.save_page_with_ids(lease.id, lease.token, 'worker', cursor=None, complete=True, missing=0,
                                 observations=[(7, 2050.0, 'edit', 43)])
    assert store.db.execute('SELECT page_id FROM policy2_backfill_page_ids').fetchone() == (42,)
    assert store.db.execute('SELECT old_page_id,new_page_id FROM policy2_backfill_page_conflicts').fetchone() == (42, 43)
    assert store.db.execute('SELECT status FROM backfill_jobs').fetchone() == ('blocked',)


def test_policy2_page_id_write_failure_rolls_back_page_and_cursor(store):
    store.record_observed_gap('enwiki', 2000, 2100, cause='sse_eof')
    store.prepare_observed_gap('enwiki', 2000, [2100])
    lease = store.claim('worker', lease_seconds=10)
    store.db.execute('''CREATE FUNCTION reject_page_id() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'synthetic page ID failure'; END $$''')
    store.db.execute('''CREATE TRIGGER reject_page_id BEFORE INSERT ON policy2_backfill_page_ids
        FOR EACH ROW EXECUTE FUNCTION reject_page_id()''')
    with pytest.raises(psycopg.Error):
        store.save_page_with_ids(lease.id, lease.token, 'worker', cursor='next', missing=0,
                                 observations=[(7, 2050.0, 'edit', 42)])
    assert store.db.execute('SELECT count(*) FROM backfill_observations').fetchone() == (0,)
    assert store.db.execute('SELECT status,cursor FROM backfill_jobs').fetchone() == ('leased', None)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_policy2_expired_lease_cannot_save_after_takeover(store):
    from ingestion.collector.app.history_pg_jobs import StaleLease

    db = store.db
    db.execute("INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end,batch_id) "
               "VALUES('enwiki',2000,2000,2100,'batch')")
    db.execute("INSERT INTO backfill_jobs(wiki,start_time,end_time,query_start,coverage_epoch,batch_id,status) "
               "VALUES('enwiki',2000,2100,2000,0,'batch','queued')")
    first = store.claim('one', lease_seconds=10)
    db.execute("UPDATE backfill_jobs SET lease_until=clock_timestamp()-interval '1 second'")
    second = store.claim('two', lease_seconds=10)
    assert second.token > first.token
    with pytest.raises(StaleLease):
        store.save_page(first.id, first.token, 'one', cursor='stale', missing=0)
    store.save_page(second.id, second.token, 'two', cursor=None, complete=True, missing=0)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_policy2_workers_can_claim_different_wikis_concurrently(store):
    from psycopg.conninfo import make_conninfo

    db = store.db
    db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('viwiki',1000,2000)")
    for wiki in ('enwiki', 'viwiki'):
        db.execute("INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end,batch_id) "
                   "VALUES(%s,2000,2000,2100,%s)", (wiki, wiki))
        db.execute("INSERT INTO backfill_jobs(wiki,start_time,end_time,query_start,coverage_epoch,batch_id,status) "
                   "VALUES(%s,2000,2100,2000,0,%s,'queued')", (wiki, wiki))
    schema = db.execute('SELECT current_schema()').fetchone()[0]
    dsn = make_conninfo(DSN, options=f'-c search_path={schema}')
    with psycopg.connect(dsn, autocommit=True) as other:
        other.execute("SET lock_timeout='1s'")
        with db.transaction():
            first = store.claim('one', lease_seconds=10)
            second = MonotonicCoordinator(other).claim('two', lease_seconds=10)
            assert first is not None and second is not None and first.id != second.id


def test_policy2_workers_do_not_claim_same_wiki_job_twice(store):
    from psycopg.conninfo import make_conninfo

    store.record_observed_gap('enwiki', 2000, 2100, cause='sse_eof')
    ids = store.prepare_observed_gap('enwiki', 2000, [2050, 2100])
    schema = store.db.execute('SELECT current_schema()').fetchone()[0]
    dsn = make_conninfo(DSN, options=f'-c search_path={schema}')
    with psycopg.connect(dsn, autocommit=True) as other:
        other.execute("SET lock_timeout='1s'")
        with store.db.transaction():
            first = store.claim('one', lease_seconds=10)
            assert first.id in ids
            assert MonotonicCoordinator(other).claim('two', lease_seconds=10) is None
        second = MonotonicCoordinator(other).claim('two', lease_seconds=10)
        assert second is not None and {first.id, second.id} == set(ids)
        assert store.db.execute("SELECT count(*) FROM backfill_jobs WHERE status='leased'").fetchone() == (2,)


def test_pre_frontier_conflict_fences_wiki_without_rewinding(store):
    from ingestion.collector.app.history_pg_jobs import StaleLease

    db = store.db
    db.execute("INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end,batch_id) "
               "VALUES('enwiki',2000,2000,2100,'batch')")
    db.execute("INSERT INTO backfill_jobs(wiki,start_time,end_time,query_start,coverage_epoch,batch_id,status) "
               "VALUES('enwiki',2000,2100,2000,0,'batch','queued')")
    lease = store.claim('worker', lease_seconds=10)
    store.record_pre_frontier_issue('enwiki', 1900.0, kind='revision_conflict', revision_id=7, source='kafka')
    assert db.execute("SELECT tx,coverage_epoch FROM state WHERE wiki='enwiki'").fetchone() == (2000.0, 1)
    assert db.execute('SELECT kind,revision_id,event_time FROM policy2_issues').fetchone() == (
        'revision_conflict', 7, 1900.0)
    assert db.execute('SELECT frontier,query_start,batch_id FROM reconciliation_fences').fetchone() == (
        2000.0, 1900.0, None)
    assert db.execute('SELECT status FROM backfill_jobs').fetchone() == ('invalid',)
    with pytest.raises(StaleLease):
        store.save_page(lease.id, lease.token, 'worker', cursor=None, missing=0)
    store.record_pre_frontier_issue('enwiki', 1900.0, kind='revision_conflict', revision_id=7, source='kafka')
    assert db.execute("SELECT tx,coverage_epoch FROM state WHERE wiki='enwiki'").fetchone() == (2000.0, 1)


def test_pre_frontier_issue_rolls_back_if_fence_write_fails(store):
    db = store.db
    db.execute('''CREATE FUNCTION reject_policy2_fence() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'synthetic fence failure'; END $$''')
    db.execute('''CREATE TRIGGER reject_fence BEFORE INSERT OR UPDATE ON reconciliation_fences
        FOR EACH ROW EXECUTE FUNCTION reject_policy2_fence()''')
    with pytest.raises(psycopg.Error):
        store.record_pre_frontier_issue('enwiki', 1900.0, kind='revision_conflict', revision_id=7, source='kafka')
    assert db.execute("SELECT tx,coverage_epoch FROM state WHERE wiki='enwiki'").fetchone() == (2000.0, 0)
    assert db.execute('SELECT count(*) FROM policy2_issues').fetchone() == (0,)
    assert db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (0,)


def test_policy2_refuses_open_issue_if_fence_disappears(store):
    store.record_pre_frontier_issue('enwiki', 1900.0, kind='revision_conflict', revision_id=7, source='kafka')
    store.db.execute("DELETE FROM reconciliation_fences WHERE wiki='enwiki'")
    with pytest.raises(ValueError, match='issue.*fence'):
        store.initialize()


@pytest.mark.parametrize('stamp,kind,revision,source', [
    (2000.0, 'revision_conflict', 7, 'kafka'),
    (999.0, 'revision_conflict', 7, 'kafka'),
    (float('nan'), 'revision_conflict', 7, 'kafka'),
    (1900.0, 'revision_conflict', 0, 'kafka'),
    (1900.0, 'gap_before_tx', 7, 'sse'),
    (1900.0, 'gap_before_tx', 0, 'unknown'),
])
def test_invalid_pre_frontier_issue_changes_nothing(store, stamp, kind, revision, source):
    with pytest.raises(ValueError):
        store.record_pre_frontier_issue('enwiki', stamp, kind=kind, revision_id=revision, source=source)
    assert store.db.execute("SELECT tx,coverage_epoch FROM state WHERE wiki='enwiki'").fetchone() == (2000.0, 0)
    assert store.db.execute('SELECT count(*) FROM policy2_issues').fetchone() == (0,)
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (0,)


def test_late_revision_is_merged_once_and_fenced_without_rewinding(store):
    db = store.db
    assert store.observe_late_revision('enwiki', 77, 1900.0, page_id=42, source='sse') == 'inserted'
    assert store.observe_late_revision('enwiki', 77, 1900.0, page_id=42, source='recentchanges') == 'duplicate'
    assert db.execute('SELECT revision_id,event_time,page_id,sources FROM revisions').fetchone() == (77, 1900.0, 42, 6)
    assert db.execute('SELECT minute,count FROM minutes').fetchone() == (1860, 1)
    assert db.execute('SELECT revision_id,event_time FROM corrections').fetchone() == (77, 1900.0)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
    assert db.execute('SELECT frontier,batch_id FROM reconciliation_fences').fetchone() == (2000.0, None)
    assert db.execute('SELECT kind FROM policy2_issues').fetchone() == ('late_revision',)
    assert db.execute('SELECT count(*) FROM policy2_observations').fetchone() == (2,)
    generation = db.execute("SELECT generation FROM state WHERE wiki='enwiki'").fetchone()[0]
    store.observe_late_revision('enwiki', 77, 1900.0, page_id=42, source='sse')
    assert db.execute("SELECT generation FROM state WHERE wiki='enwiki'").fetchone() == (generation,)


def test_late_revision_conflict_is_recorded_without_overwriting_canonical(store):
    db = store.db
    store.observe_late_revision('enwiki', 77, 1900.0, page_id=42, source='sse')
    assert store.observe_late_revision('enwiki', 77, 1901.0, page_id=42, source='recentchanges') == 'conflict'
    assert db.execute('SELECT event_time,page_id FROM revisions').fetchone() == (1900.0, 42)
    assert db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)
    assert db.execute('SELECT count(*) FROM policy2_observations').fetchone() == (2,)
    assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_late_revision_rolls_back_all_rows_if_fence_write_fails(store):
    db = store.db
    db.execute('''CREATE FUNCTION reject_late_fence() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'synthetic fence failure'; END $$''')
    db.execute('''CREATE TRIGGER reject_fence BEFORE INSERT OR UPDATE ON reconciliation_fences
        FOR EACH ROW EXECUTE FUNCTION reject_late_fence()''')
    with pytest.raises(psycopg.Error):
        store.observe_late_revision('enwiki', 77, 1900.0, page_id=42, source='sse')
    for table in ('revisions', 'minutes', 'corrections', 'policy2_observations',
                  'policy2_issues', 'reconciliation_fences'):
        assert db.execute(f'SELECT count(*) FROM {table}').fetchone() == (0,)
    assert db.execute("SELECT tx,coverage_epoch FROM state WHERE wiki='enwiki'").fetchone() == (2000.0, 0)


def test_late_revision_page_id_enrichment_does_not_double_count(store):
    db = store.db
    db.execute("INSERT INTO revisions VALUES('enwiki',77,1900,NULL,1)")
    db.execute("INSERT INTO minutes VALUES('enwiki',1860,1)")
    assert store.observe_late_revision('enwiki', 77, 1900.0, page_id=42, source='sse') == 'duplicate'
    assert db.execute('SELECT page_id,sources FROM revisions').fetchone() == (42, 5)
    assert db.execute('SELECT count FROM minutes').fetchone() == (1,)
    assert db.execute('SELECT kind FROM policy2_issues').fetchone() == ('late_revision',)


def test_late_observation_audit_changes_generation_even_if_source_bit_exists(store):
    db = store.db
    db.execute("INSERT INTO revisions VALUES('enwiki',77,1900,42,4)")
    db.execute("INSERT INTO minutes VALUES('enwiki',1860,1)")
    before = db.execute("SELECT generation FROM state WHERE wiki='enwiki'").fetchone()[0]
    assert store.observe_late_revision('enwiki', 77, 1900.0, page_id=42, source='sse') == 'duplicate'
    assert db.execute("SELECT generation FROM state WHERE wiki='enwiki'").fetchone() == (before + 1,)
    assert db.execute('SELECT count(*) FROM policy2_observations').fetchone() == (1,)


def test_new_page_conflict_evidence_changes_generation(store):
    db = store.db
    store.observe_late_revision('enwiki', 77, 1900.0, page_id=42, source='sse')
    store.observe_late_revision('enwiki', 77, 1900.0, page_id=43, source='sse')
    before = db.execute("SELECT generation FROM state WHERE wiki='enwiki'").fetchone()[0]
    assert store.observe_late_revision('enwiki', 77, 1900.0, page_id=44, source='sse') == 'conflict'
    assert db.execute("SELECT generation FROM state WHERE wiki='enwiki'").fetchone() == (before + 1,)
    assert db.execute('SELECT count(*) FROM policy2_observations').fetchone() == (3,)


def test_two_late_observations_do_not_double_count(store):
    from psycopg.conninfo import make_conninfo

    schema = store.db.execute('SELECT current_schema()').fetchone()[0]
    dsn = make_conninfo(DSN, options=f'-c search_path={schema}')
    gate = threading.Barrier(2)

    def apply(source):
        with psycopg.connect(dsn, autocommit=True) as db:
            db.execute("SET lock_timeout='5s'")
            gate.wait(timeout=5)
            return MonotonicCoordinator(db).observe_late_revision(
                'enwiki', 77, 1900.0, page_id=42, source=source)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(apply, ('sse', 'recentchanges')))
    assert sorted(results) == ['duplicate', 'inserted']
    assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
    assert store.db.execute('SELECT count FROM minutes').fetchone() == (1,)
    assert store.db.execute('SELECT sources FROM revisions').fetchone() == (6,)
    assert store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)


def test_policy2_reopens_and_refuses_disabled_guard(store):
    store.initialize()
    store.db.execute('ALTER TABLE state DISABLE TRIGGER policy2_state_guard')
    with pytest.raises(ValueError, match='unprotected'):
        store.initialize()


def test_policy2_refuses_replaced_guard_function(store):
    store.db.execute('''CREATE OR REPLACE FUNCTION policy2_guard_state() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$''')
    with pytest.raises(ValueError, match='unprotected'):
        store.initialize()


def test_policy2_refuses_reader_function_public_grant(store):
    store.db.execute('GRANT EXECUTE ON FUNCTION policy2_read_observed(text,double precision,double precision) TO PUBLIC')
    with pytest.raises(ValueError, match='unprotected'):
        store.initialize()


def test_policy2_reader_is_read_only_and_cannot_see_quarantined_offsets(store):
    from psycopg import sql

    from ingestion.collector.app.history_pg_monotonic import grant_readonly, read_observed

    role = 'wp_reader_' + uuid4().hex
    db = store.db
    db.execute(sql.SQL('CREATE ROLE {} NOLOGIN').format(sql.Identifier(role)))
    try:
        grant_readonly(db, role)
        db.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(role)))
        assert read_observed(db, 'enwiki', 1800.0, 2000.0) == (1000.0, 2000.0, 1, 0)
        for statement in ("UPDATE state SET tx=2001", 'TRUNCATE state',
                          'SELECT * FROM state', 'SELECT * FROM offsets_quarantine',
                          'CREATE TABLE unsafe (x int)'):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                db.execute(statement)
    finally:
        db.execute('RESET ROLE')
        schema = db.execute('SELECT current_schema()').fetchone()[0]
        db.execute(sql.SQL('REVOKE ALL ON ALL TABLES IN SCHEMA {} FROM {}').format(
            sql.Identifier(schema), sql.Identifier(role)))
        db.execute(sql.SQL('REVOKE ALL ON ALL FUNCTIONS IN SCHEMA {} FROM {}').format(
            sql.Identifier(schema), sql.Identifier(role)))
        db.execute(sql.SQL('REVOKE ALL ON SCHEMA {} FROM {}').format(
            sql.Identifier(schema), sql.Identifier(role)))
        db.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))


def test_observed_reader_holds_snapshot_and_refuses_fenced_state(store):
    from psycopg import sql

    from ingestion.collector.app.history_pg_monotonic import grant_readonly, read_observed

    role = 'wp_reader_' + uuid4().hex
    db = store.db
    db.execute("INSERT INTO revisions VALUES('enwiki',77,1900,42,4)")
    db.execute(sql.SQL('CREATE ROLE {} NOLOGIN').format(sql.Identifier(role)))
    try:
        grant_readonly(db, role)
        db.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(role)))
        assert read_observed(db, 'enwiki', 1800.0, 2000.0) == (1000.0, 2000.0, 1, 1)
        db.execute('RESET ROLE')
        db.execute("INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end,batch_id) "
                   "VALUES('enwiki',2000,1900,2000,NULL)")
        db.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(role)))
        with pytest.raises(psycopg.Error):
            read_observed(db, 'enwiki', 1800.0, 2000.0)
    finally:
        db.execute('RESET ROLE')
        schema = db.execute('SELECT current_schema()').fetchone()[0]
        db.execute(sql.SQL('REVOKE ALL ON ALL TABLES IN SCHEMA {} FROM {}').format(
            sql.Identifier(schema), sql.Identifier(role)))
        db.execute(sql.SQL('REVOKE ALL ON ALL FUNCTIONS IN SCHEMA {} FROM {}').format(
            sql.Identifier(schema), sql.Identifier(role)))
        db.execute(sql.SQL('REVOKE ALL ON SCHEMA {} FROM {}').format(
            sql.Identifier(schema), sql.Identifier(role)))
        db.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))


def test_observed_reader_serializes_with_fence_writer(store):
    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    from ingestion.collector.app.history_pg_monotonic import grant_readonly, read_observed

    db = store.db
    role = 'wp_reader_' + uuid4().hex
    app = 'wp_reader_race_' + uuid4().hex
    schema = db.execute('SELECT current_schema()').fetchone()[0]
    dsn = make_conninfo(DSN, options=f'-c search_path={schema}')
    db.execute(sql.SQL('CREATE ROLE {} NOLOGIN').format(sql.Identifier(role)))
    started, failures, pid = threading.Event(), [], []

    def write_issue():
        try:
            with psycopg.connect(dsn, autocommit=True, application_name=app) as worker:
                pid.append(worker.execute('SELECT pg_backend_pid()').fetchone()[0])
                started.set()
                MonotonicCoordinator(worker).record_pre_frontier_issue(
                    'enwiki', 1900.0, kind='revision_conflict', revision_id=7, source='kafka')
        except Exception as exc:
            failures.append(exc)

    try:
        grant_readonly(db, role)
        db.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(role)))
        with db.transaction():
            assert read_observed(db, 'enwiki', 1800.0, 2000.0) == (1000.0, 2000.0, 1, 0)
            thread = threading.Thread(target=write_issue)
            thread.start()
            assert started.wait(5)
            deadline = time.monotonic() + 5
            with psycopg.connect(dsn, autocommit=True) as observer:
                while time.monotonic() < deadline:
                    state = observer.execute('SELECT wait_event_type FROM pg_stat_activity WHERE pid=%s AND application_name=%s',
                                             (pid[0], app)).fetchone()
                    if state == ('Lock',):
                        break
                    time.sleep(0.05)
                else:
                    pytest.fail('writer did not wait for reader transaction')
        thread.join(5)
        assert not thread.is_alive() and not failures
        with pytest.raises(psycopg.Error):
            read_observed(db, 'enwiki', 1800.0, 2000.0)
    finally:
        db.execute('RESET ROLE')
        db.execute(sql.SQL('REVOKE ALL ON ALL TABLES IN SCHEMA {} FROM {}').format(
            sql.Identifier(schema), sql.Identifier(role)))
        db.execute(sql.SQL('REVOKE ALL ON ALL FUNCTIONS IN SCHEMA {} FROM {}').format(
            sql.Identifier(schema), sql.Identifier(role)))
        db.execute(sql.SQL('REVOKE ALL ON SCHEMA {} FROM {}').format(
            sql.Identifier(schema), sql.Identifier(role)))
        db.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))


def test_policy2_reader_rejects_role_with_membership(store):
    from psycopg import sql

    from ingestion.collector.app.history_pg_monotonic import grant_readonly

    role, parent = ('wp_role_' + uuid4().hex, 'wp_parent_' + uuid4().hex)
    db = store.db
    db.execute(sql.SQL('CREATE ROLE {} NOLOGIN').format(sql.Identifier(role)))
    db.execute(sql.SQL('CREATE ROLE {} NOLOGIN').format(sql.Identifier(parent)))
    try:
        db.execute(sql.SQL('GRANT {} TO {}').format(sql.Identifier(parent), sql.Identifier(role)))
        with pytest.raises(ValueError, match='membership'):
            grant_readonly(db, role)
    finally:
        db.execute(sql.SQL('REVOKE {} FROM {}').format(sql.Identifier(parent), sql.Identifier(role)))
        db.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))
        db.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(parent)))


def test_policy2_reader_grants_do_not_initialize_default_schema(store):
    from psycopg import sql

    from ingestion.collector.app.history_pg_monotonic import grant_readonly

    db, role = store.db, 'wp_reader_' + uuid4().hex
    original = db.execute('SELECT current_schema()').fetchone()[0]
    db.execute(sql.SQL('CREATE ROLE {} NOLOGIN').format(sql.Identifier(role)))
    try:
        db.execute('SET search_path TO public')
        before = db.execute("SELECT to_regclass('continuity_schema_meta')").fetchone()
        with pytest.raises(ValueError, match='schema'):
            grant_readonly(db, role)
        assert db.execute("SELECT to_regclass('continuity_schema_meta')").fetchone() == before
    finally:
        db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(original)))
        db.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(role)))


def test_policy2_initializer_rejects_public_schema(store):
    from psycopg import sql

    db = store.db
    original = db.execute('SELECT current_schema()').fetchone()[0]
    try:
        db.execute('SET search_path TO public')
        before = db.execute("SELECT to_regclass('continuity_schema_meta')").fetchone()
        with pytest.raises(ValueError, match='schema'):
            MonotonicCoordinator(db).initialize()
        assert db.execute("SELECT to_regclass('continuity_schema_meta')").fetchone() == before
    finally:
        db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(original)))


def test_legacy_reader_refuses_policy2_schema(store):
    from psycopg.conninfo import make_conninfo

    from api.app.continuity_postgres import PostgresContinuityStore, PostgresUnavailable

    schema = store.db.execute('SELECT current_schema()').fetchone()[0]
    dsn = make_conninfo(DSN, options=f'-c search_path={schema}')
    with pytest.raises(PostgresUnavailable):
        PostgresContinuityStore(dsn)


def test_cannot_silently_enable_policy2_on_existing_legacy_state():
    from psycopg import sql

    from ingestion.collector.app.history_pg_jobs import Coordinator

    schema = 'wp_monotonic_' + uuid4().hex
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            Coordinator(db).initialize()
            db.execute("INSERT INTO state(wiki,scope_start,tx) VALUES('enwiki',1000,2000)")
            with pytest.raises(ValueError, match='legacy'):
                MonotonicCoordinator(db).initialize()
            assert db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (2000.0,)
        finally:
            db.execute('SET search_path TO public')
            db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))


def test_policy2_migration_quarantines_legacy_offsets(empty_store, tmp_path):
    from ingestion.collector.app.history_pg_migration import migrate_sqlite
    from ingestion.collector.tests.test_history_pg_migration import make_source

    source = tmp_path / 'source.sqlite'
    make_source(source)
    result = migrate_sqlite(source, empty_store.db, wiki='enwiki', source_cluster='legacy-local', policy2=True)
    assert result['revisions']['count'] == 2
    assert empty_store.db.execute('SELECT count(*) FROM offsets').fetchone() == (0,)
    assert empty_store.db.execute('SELECT source_cluster,topic,partition,next_offset FROM offsets_quarantine').fetchone() == (
        'legacy-local', 'raw', 0, 15)
    assert empty_store.db.execute("SELECT count(*) FROM reconciliation_fences WHERE wiki='enwiki'").fetchone() == (1,)


@pytest.mark.parametrize('start_offset,open_gap', [(10, False), (-20, False), (10, True), (-20, True)])
def test_policy2_migration_preserves_or_rejects_collector_gaps(empty_store, tmp_path, start_offset, open_gap):
    import sqlite3

    from ingestion.collector.app.history_pg_migration import migrate_sqlite
    from ingestion.collector.tests.test_history_pg_migration import make_source

    source = tmp_path / 'source.sqlite'
    make_source(source)
    with sqlite3.connect(source) as db:
        tx = db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone()[0]
        db.execute('CREATE TABLE policy2_observed_sse_gaps '
                   '(wiki TEXT NOT NULL,start REAL NOT NULL,end REAL,cause TEXT NOT NULL,PRIMARY KEY(wiki,start))')
        db.execute('INSERT INTO policy2_observed_sse_gaps VALUES(?,?,?,?)',
                   ('enwiki', tx + start_offset, None if open_gap else tx + 20, 'sse_eof'))
    if open_gap:
        result = migrate_sqlite(source, empty_store.db, wiki='enwiki', source_cluster='legacy-local', policy2=True)
        assert result['policy2_legacy_evidence']['count'] == 1
        assert empty_store.db.execute('SELECT source_table FROM policy2_legacy_evidence').fetchone() == (
            'policy2_open_sse_gap',)
        assert empty_store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
        import json

        row_data = empty_store.db.execute('SELECT row_data FROM policy2_legacy_evidence').fetchone()[0]
        assert json.loads(row_data) == [['str', 'enwiki'], ['float64', (tx + start_offset).hex()],
                                        ['NoneType', None], ['str', 'sse_eof']]
        assert empty_store.db.execute("SELECT tx FROM state WHERE wiki='enwiki'").fetchone() == (tx,)
    else:
        result = migrate_sqlite(source, empty_store.db, wiki='enwiki', source_cluster='legacy-local', policy2=True)
        assert result['policy2_observed_gaps']['count'] == 1
        assert empty_store.db.execute('SELECT start_time,end_time,cause FROM policy2_observed_gaps').fetchone() == (
            tx + start_offset, tx + 20, 'sse_eof')
        if start_offset < 0:
            assert empty_store.db.execute('SELECT kind,event_time FROM policy2_issues').fetchone() == (
                'gap_before_tx', tx + start_offset)


def test_policy2_migration_quarantines_worker_blocks_with_fence(empty_store, tmp_path):
    import sqlite3

    from ingestion.collector.app.history_pg_migration import migrate_sqlite
    from ingestion.collector.app.history_pg_monotonic import read_observed
    from ingestion.collector.tests.test_history_pg_migration import make_source

    source = tmp_path / 'source.sqlite'
    make_source(source)
    with sqlite3.connect(source) as db:
        db.execute('CREATE TABLE policy2_blocks(wiki TEXT PRIMARY KEY, reason TEXT NOT NULL)')
        db.execute("INSERT INTO policy2_blocks VALUES('enwiki','unresolved')")
    result = migrate_sqlite(source, empty_store.db, wiki='enwiki', source_cluster='legacy-local', policy2=True)
    assert result['policy2_legacy_evidence']['count'] == 1
    assert empty_store.db.execute('SELECT source_table, row_data FROM policy2_legacy_evidence').fetchone() == (
        'policy2_blocks', '[ ["str","enwiki"],["str","unresolved"] ]'.replace(' ', ''))
    assert empty_store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
    empty_store.db.execute('DELETE FROM reconciliation_fences')
    with pytest.raises(ValueError, match='evidence.*fence'):
        empty_store.initialize()
    scope, tx = empty_store.db.execute("SELECT scope_start,tx FROM state WHERE wiki='enwiki'").fetchone()
    with pytest.raises(psycopg.Error):
        read_observed(empty_store.db, 'enwiki', scope, tx)


def test_policy2_migration_preserves_all_known_worker_evidence(empty_store, tmp_path):
    import sqlite3

    from ingestion.collector.app.history_pg_migration import LEGACY_EVIDENCE, migrate_sqlite
    from ingestion.collector.tests.test_history_pg_migration import make_source

    source = tmp_path / 'source.sqlite'
    make_source(source)
    with sqlite3.connect(source) as db:
        for table, columns in LEGACY_EVIDENCE.items():
            db.execute(f'CREATE TABLE {table} (' + ','.join(f'"{col}"' for col in columns) + ')')
            row = ('enwiki', *range(1, len(columns)))
            db.execute(f'INSERT INTO {table} VALUES (' + ','.join('?' for _ in columns) + ')', row)
    result = migrate_sqlite(source, empty_store.db, wiki='enwiki', source_cluster='legacy-local', policy2=True)
    assert result['policy2_legacy_evidence']['count'] == len(LEGACY_EVIDENCE)
    assert {row[0] for row in empty_store.db.execute('SELECT source_table FROM policy2_legacy_evidence')} == set(LEGACY_EVIDENCE)
    assert empty_store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


def test_policy2_migration_rejects_unknown_evidence(empty_store, tmp_path):
    import sqlite3

    from ingestion.collector.app.history_pg_migration import migrate_sqlite
    from ingestion.collector.tests.test_history_pg_migration import make_source

    source = tmp_path / 'source.sqlite'
    make_source(source)
    with sqlite3.connect(source) as db:
        db.execute('CREATE TABLE policy2_unrecognized(wiki TEXT)')
        db.execute("INSERT INTO policy2_unrecognized VALUES('enwiki')")
    with pytest.raises(ValueError, match='unsupported migration evidence'):
        migrate_sqlite(source, empty_store.db, wiki='enwiki', source_cluster='legacy-local', policy2=True)
    assert empty_store.db.execute('SELECT count(*) FROM state').fetchone() == (0,)


def test_policy2_import_rolls_back_everything_and_can_retry(empty_store, tmp_path):
    from ingestion.collector.app.history_pg_migration import migrate_sqlite
    from ingestion.collector.tests.test_history_pg_migration import make_source

    source = tmp_path / 'source.sqlite'
    make_source(source)
    db = empty_store.db
    db.execute("""CREATE FUNCTION distort_policy2_revision() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN NEW.page_id=999; RETURN NEW; END $$""")
    db.execute('CREATE TRIGGER distort BEFORE INSERT ON revisions FOR EACH ROW EXECUTE FUNCTION distort_policy2_revision()')
    with pytest.raises(ValueError, match='verification'):
        migrate_sqlite(source, db, wiki='enwiki', source_cluster='legacy-local', policy2=True)
    for table in ('state', 'revisions', 'offsets', 'offsets_quarantine', 'reconciliation_fences'):
        assert db.execute(f'SELECT count(*) FROM {table}').fetchone() == (0,)
    db.execute('DROP TRIGGER distort ON revisions')
    migrate_sqlite(source, db, wiki='enwiki', source_cluster='legacy-local', policy2=True)
    assert db.execute('SELECT count(*) FROM revisions').fetchone() == (2,)
    assert db.execute('SELECT count(*) FROM offsets_quarantine').fetchone() == (1,)


def test_policy2_import_process_death_rolls_back_and_retries(empty_store, tmp_path):
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict, make_conninfo

    from ingestion.collector.app.history_pg_migration import migrate_sqlite
    from ingestion.collector.tests.test_history_pg_migration import make_source

    assert tuple(conninfo_to_dict(DSN).get(k) for k in ('host', 'port', 'dbname')) == (
        '127.0.0.1', '25433', 'wikipulse_test')
    source = tmp_path / 'source.sqlite'
    make_source(source)
    db = empty_store.db
    schema = db.execute('SELECT current_schema()').fetchone()[0]
    lock_key = int(uuid4().hex[:7], 16) + 1000000000
    app = 'wp_policy2_fault_' + uuid4().hex
    db.execute(sql.SQL('''CREATE FUNCTION delay_policy2_import() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock({}); RETURN NEW; END $$''').format(sql.Literal(lock_key)))
    db.execute('CREATE TRIGGER delay BEFORE INSERT ON revisions FOR EACH ROW EXECUTE FUNCTION delay_policy2_import()')
    db.execute('SELECT pg_advisory_lock(%s)', (lock_key,))
    failures, pid = [], []
    started = threading.Event()

    def run_import():
        try:
            with psycopg.connect(make_conninfo(DSN, options=f'-c search_path={schema}'),
                                 autocommit=True, application_name=app) as worker:
                pid.append(worker.execute('SELECT pg_backend_pid()').fetchone()[0])
                started.set()
                migrate_sqlite(source, worker, wiki='enwiki', source_cluster='synthetic', policy2=True)
        except Exception as exc:
            failures.append(exc)

    thread = threading.Thread(target=run_import)
    thread.start()
    try:
        assert started.wait(10)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            row = db.execute('SELECT wait_event FROM pg_stat_activity WHERE pid=%s AND application_name=%s',
                             (pid[0], app)).fetchone()
            if row == ('advisory',):
                break
            if not thread.is_alive():
                pytest.fail(f'import exited before fault point: {failures!r}')
            time.sleep(0.05)
        else:
            pytest.fail('import did not reach advisory-lock fault point')
        assert db.execute('SELECT count(*) FROM state').fetchone() == (0,)
        assert db.execute('''SELECT pg_terminate_backend(pid) FROM pg_stat_activity
            WHERE pid=%s AND application_name=%s AND datname=current_database()
            AND usename=current_user AND backend_type='client backend' AND wait_event='advisory' ''',
                          (pid[0], app)).fetchone() == (True,)
        thread.join(10)
        assert not thread.is_alive() and len(failures) == 1
    finally:
        db.execute('SELECT pg_advisory_unlock(%s)', (lock_key,))
        thread.join(10)
    for table in ('state', 'revisions', 'offsets', 'offsets_quarantine', 'reconciliation_fences'):
        assert db.execute(f'SELECT count(*) FROM {table}').fetchone() == (0,)
    db.execute('DROP TRIGGER delay ON revisions')
    migrate_sqlite(source, db, wiki='enwiki', source_cluster='synthetic', policy2=True)
    assert db.execute('SELECT count(*) FROM revisions').fetchone() == (2,)
