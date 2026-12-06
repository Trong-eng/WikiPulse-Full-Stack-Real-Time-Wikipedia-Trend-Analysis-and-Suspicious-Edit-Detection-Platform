"""Exercise automatic SSE-first recovery with a bounded clock in PostgreSQL."""

import json
import math
import os
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
import requests

from ingestion.collector.app.history_pg_eks_shadow_repair import Repair
from ingestion.collector.app.history_pg_gap_commit import install_gap_committer, record_sse_resume
from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore
from ingestion.collector.app.history_live_observations import LiveObservations
from ingestion.collector.app.history_pg_monotonic import import_collector_ack
from ingestion.collector.app.history_pg_serving import install_dashboard_views, open_dashboard_snapshot
from ingestion.collector.app.history_pg_shadow_advance import install_shadow_advancer
from ingestion.collector.app.history_pg_source import RecentChangesPageClient
from ingestion.collector.tests.test_history_pg_shadow_advance import DSN, KAFKA, SOURCE, context  # noqa: F401

pytestmark = pytest.mark.skipif(not DSN, reason='isolated PostgreSQL DSN not configured')


@pytest.fixture(params=['viwiki', 'enwiki'])
def history_wiki(request):
    return request.param


@pytest.fixture
def recovery_context(context, history_wiki):
    db, _, tx, role = context
    install_shadow_advancer(db, role)
    install_gap_committer(db)
    db.execute('INSERT INTO policy2_gap_recovery_config VALUES(%s,to_timestamp(%s))', (history_wiki, tx - 5))
    return context


@pytest.mark.parametrize('whole_vector', [True, False], ids=['complete-ack', 'partial-ack'])
def test_repair_uses_gap_and_resume_imported_from_collector_ledger(context, history_wiki, tmp_path, whole_vector):
    db, store, tx, role = context
    wiki, end = history_wiki, tx + 20
    install_shadow_advancer(db, role)
    install_gap_committer(db)
    path = tmp_path / 'reconnect.sqlite'

    def iso(stamp):
        return datetime.fromtimestamp(stamp, timezone.utc).isoformat()

    previous, current = [json.dumps([{'topic': 'test', 'partition': 0, 'offset': offset}]) for offset in (8, 9)]
    with LiveObservations(path, **SOURCE, ack_telemetry=True) as log:
        first = log.begin_epoch()
        log.observe('sse_connected')
        log.record_ack_prefix(first, 'a' * 32, iso(tx), previous,
                              SimpleNamespace(topic=SOURCE['topic'], partition=0, offset=8))
        log.close_epoch(first)
        log.observe('sse_transport_error')
        second = log.begin_epoch()
        log.observe('sse_connected')
        log.record_ack_prefix(second, 'b' * 32, iso(end + 1), current,
                              SimpleNamespace(topic=SOURCE['topic'], partition=0, offset=9))
        with log.db:
            # Match a legacy ledger that already contains an exact resume proof.
            log.db.execute('''CREATE TABLE sse_resume_proofs (
                epoch TEXT PRIMARY KEY, marker TEXT NOT NULL, previous_hash TEXT NOT NULL)''')
            log.db.execute('''INSERT INTO sse_resume_proofs
                SELECT ?,?,cursor_hash FROM ack_prefix WHERE epoch=?''', (second, 'b' * 32, first))
            for row_id, at in enumerate((tx - 5, tx - 4, tx + 16, end), 1):
                log.db.execute('UPDATE observations SET observed_at=? WHERE id=?', (iso(at), row_id))
            log.db.execute('UPDATE ack_prefix SET recorded_at=? WHERE epoch=?', (iso(tx + 1), first))
    since = datetime.fromtimestamp(tx - 5, timezone.utc)
    if not whole_vector:
        db.execute('INSERT INTO policy2_kafka_checkpoints(wiki,partition,next_offset) VALUES(%s,1,10)', (wiki,))
    assert import_collector_ack(store, wiki, path, gap_recovery_since=since, **SOURCE) == 'observed'
    assert db.execute('SELECT start_time,end_time FROM policy2_observed_gaps').fetchone() == (tx, end)
    if not whole_vector:
        assert not db.execute('SELECT 1 FROM policy2_sse_resumes').fetchone()
        assert Repair(db, wiki, auto_recovery=True).tick(None, may_request=True) == ('waiting_for_gap_ack', False)
        assert db.execute('SELECT tx FROM state').fetchone() == (tx,)
        return
    assert Repair(db, wiki, auto_recovery=True).tick(None, may_request=True) == ('gap_resumed', False)
    assert db.execute('SELECT tx FROM state').fetchone() == (end,)
    assert import_collector_ack(store, wiki, path, gap_recovery_since=since, **SOURCE) == 'observed'
    assert not db.execute('SELECT 1 FROM policy2_issues').fetchone()


@pytest.mark.parametrize('case', ['quiet', 'backlog', 'resume', 'empty', 'revision', 'restart', 'retry',
                                  'live_recentchanges'])
def test_automatic_recovery(recovery_context, history_wiki, case):
    if case == 'live_recentchanges' and os.environ.get('WIKIPULSE_TEST_GAP_LIVE_SOURCE') != '1':
        pytest.skip('real RecentChanges explicitly disabled')
    db, store, tx, _ = recovery_context
    wiki = history_wiki
    end = tx + 24
    request_bounds = (math.ceil(tx), math.ceil(end) - 1)
    calls = []
    stamp = math.ceil(tx) + 1

    def page(url, *, params, **_):
        calls.append((datetime.fromisoformat(params['rcstart']).timestamp(),
                      datetime.fromisoformat(params['rcend']).timestamp()))
        if case == 'live_recentchanges':
            return requests.get(url, params=params, **_)
        if case == 'retry' and len(calls) == 1:
            response = requests.Response()
            response.status_code = 429
            response.headers['Retry-After'] = '15'
            return response
        items = [] if case == 'empty' else [{'timestamp': datetime.fromtimestamp(stamp, timezone.utc).isoformat(),
                                             'type': 'edit', 'revid': 42, 'pageid': 9}]
        if case == 'restart' and 'rccontinue' not in params:
            return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {
                'continue': {'continue': '-||', 'rccontinue': 'page-two'},
                'query': {'recentchanges': items}})
        for boundary, revision in ((math.floor(tx), 31), (math.ceil(end), 32)):
            items.append({'timestamp': datetime.fromtimestamp(boundary, timezone.utc).isoformat(),
                          'type': 'edit', 'revid': revision, 'pageid': 9})
        return SimpleNamespace(raise_for_status=lambda: None,
                               json=lambda: {'query': {'recentchanges': items}})

    def worker():
        return Repair(db, wiki, dispatcher_key=b'fixture-dispatcher-key-123456789', auto_recovery=True)

    api = RecentChangesPageClient(SimpleNamespace(get=page))
    repair = worker()
    if case in {'quiet', 'backlog'}:
        if case == 'backlog':
            db.execute('UPDATE policy2_kafka_checkpoints SET next_offset=9')
        outcome = 'advanced' if case == 'quiet' else 'backlog'
        assert repair.tick(api, may_request=True) == (outcome, False)
        assert db.execute('SELECT tx FROM state').fetchone()[0] == (tx + 300 if case == 'quiet' else tx)
        assert not calls
        return

    store.record_observed_gap(wiki, tx, end, cause='sse_transport_error')
    for table in ('policy2_collector_ack', 'policy2_collector_ack_epochs'):
        db.execute(f"UPDATE {table} SET connected_at=to_timestamp(%s),vector='{{\"0\":11}}'", (end,))
    if case == 'resume':
        record_sse_resume(db, wiki, tx, end, {'0': 11})
    assert repair.tick(api, may_request=True) == ('backlog', False)
    assert not calls and db.execute('SELECT tx FROM state').fetchone() == (tx,)
    record = {'wiki': wiki, 'type': 'edit', 'revision': {'new': 42}, 'timestamp': stamp,
              'page_id': 9, 'collector_version': 'live-test'}
    if case in {'empty', 'live_recentchanges'}:
        record = {**record, 'wiki': 'enwiki' if wiki == 'viwiki' else 'viwiki'}
    Policy2KafkaStore(db, wiki, KAFKA).apply_records(0, [(10, json.dumps(record))], low=0, high=11)
    if case == 'resume':
        assert repair.tick(api, may_request=True) == ('gap_resumed', False)
        assert not calls
    else:
        if case == 'retry':
            assert repair.tick(api, may_request=True) == ('source_error', True)
            assert repair.tick(api, may_request=True) == ('waiting_for_dispatcher', False)
            assert db.execute('SELECT tx FROM state').fetchone() == (tx,)
            db.execute("UPDATE egress_dispatcher SET next_allowed='-infinity'")
        assert repair.tick(api, may_request=True) == ('gap_page', True)
        assert set(calls) == {request_bounds}
        assert db.execute('SELECT tx FROM state').fetchone() == (tx,)
        if case == 'restart':
            repair = worker()
            db.execute("UPDATE egress_dispatcher SET next_allowed='-infinity'")
            assert repair.tick(api, may_request=True) == ('gap_page', True)
            assert calls == [request_bounds, request_bounds]
            assert db.execute('SELECT tx FROM state').fetchone() == (tx,)
        assert repair.tick(api, may_request=True) == ('gap_committed', False)
    assert db.execute('SELECT tx FROM state').fetchone() == (end,)
    count, = db.execute('SELECT count(*) FROM revisions').fetchone()
    if case != 'live_recentchanges':
        assert count == (0 if case == 'empty' else 1)
    if case in {'revision', 'restart', 'retry'}:
        assert db.execute('SELECT revision_id,page_id,sources FROM revisions').fetchall() == [(42, 9, 6)]
    assert db.execute('SELECT coalesce(sum(count),0) FROM minutes').fetchone() == (count,)
    assert db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (0,)
    assert worker().tick(api, may_request=True)[1] is False


@pytest.mark.parametrize('via_api', [False, True], ids=['postgres', 'api'])
def test_dashboard_reads_gap_and_then_committed_snapshot(recovery_context, history_wiki, via_api):
    import psycopg
    from psycopg import sql

    if via_api:
        fastapi = pytest.importorskip('fastapi')
        pytest.importorskip('httpx')
        from fastapi.testclient import TestClient

        from api.app.continuity import ContinuityReader
        from api.app.continuous_pages import router

    db, store, tx, role = recovery_context
    wiki, end = history_wiki, tx + 24
    reader = sql.Identifier(role + '_reader')
    db.execute(sql.SQL('CREATE ROLE {}').format(reader))
    try:
        schema, = db.execute('SELECT current_schema()').fetchone()
        install_dashboard_views(db, wiki, role + '_reader')
        store.record_observed_gap(wiki, tx, end, cause='sse_eof')
        record_sse_resume(db, wiki, tx, end, {'0': 10})

        def snapshot():
            with psycopg.connect(DSN, autocommit=True) as read_db:
                read_db.execute(sql.SQL('SET ROLE {}').format(reader))
                with open_dashboard_snapshot(read_db, schema, wiki) as view:
                    return view.tx, view.generation, view.gaps(tx, end), view.count(tx, end)

        def api_payload():
            app = fastapi.FastAPI()
            app.include_router(router)
            app.state.continuity_reader = ContinuityReader({wiki})
            connection = psycopg.conninfo.make_conninfo(DSN, options=f'-c role={role}_reader')
            app.state.policy2_postgres = {wiki: {'dsn': connection, 'schema': schema}}
            with TestClient(app) as client:
                reply = client.get('/api/v2/history/continuous-revisions', params={
                    'wiki': wiki, 'period': 'day', 'start': datetime.fromtimestamp(tx, timezone.utc).isoformat(),
                    'end': datetime.fromtimestamp(end, timezone.utc).isoformat(),
                })
            assert reply.status_code == 200, reply.text
            return reply.json()

        before = snapshot()
        assert before[0] == tx and before[2:] == ([(tx, end)], 0)
        if via_api:
            gap = api_payload()
            assert gap['generation'] == before[1] and gap['segments'][0]['status'] == 'gap'
            assert gap['data'][0]['revision_count'] is None
        assert Repair(db, wiki, auto_recovery=True).tick(None, may_request=True) == ('gap_resumed', False)
        assert snapshot() == (end, before[1] + 1, [], 0)
        if via_api:
            full = api_payload()
            assert full['generation'] == before[1] + 1 and full['segments'][0]['status'] == 'full'
            assert datetime.fromisoformat(full['tx']).timestamp() == end and full['revision_count'] == 0
    finally:
        db.execute(sql.SQL('DROP OWNED BY {}').format(reader))
        db.execute(sql.SQL('DROP ROLE {}').format(reader))


def test_canary_wiki_and_activation_are_scoped(recovery_context, history_wiki):
    db, store, tx, _ = recovery_context
    other = 'enwiki' if history_wiki == 'viwiki' else 'viwiki'
    assert db.execute("SELECT policy2_commit_recovery_gap(%s,'sse')", (other,)).fetchone() == ('unknown',)
    db.execute('UPDATE policy2_gap_recovery_config SET since=to_timestamp(%s)', (tx + 1,))
    store.record_observed_gap(history_wiki, tx, tx + 24, cause='sse_eof')
    assert Repair(db, history_wiki, auto_recovery=True).tick(None, may_request=True) == ('unknown', False)
    assert db.execute('SELECT tx FROM state').fetchone() == (tx,)
    with pytest.raises(Exception) as failed:
        db.execute("UPDATE state SET tx=tx+1")
    assert failed.value.sqlstate == '23514'
