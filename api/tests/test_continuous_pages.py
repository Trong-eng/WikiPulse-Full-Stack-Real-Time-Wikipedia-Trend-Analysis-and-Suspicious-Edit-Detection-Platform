import json
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from api.app import continuity
from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter

START = datetime(2026, 11, 1, tzinfo=timezone.utc)
TX = START + timedelta(minutes=1)
END = START + timedelta(minutes=2)
NOW = START + timedelta(minutes=3)


def test_v2_postgres_selection_keeps_sqlite_and_gap_semantics(pages_client, monkeypatch, settings):
    from api.app import continuous_pages
    from api.app.main import create_app

    monkeypatch.setenv('HISTORY_CONTINUITY_POLICY2_POSTGRES', json.dumps({
        'viwiki': {'dsn': 'postgresql://reader@db/continuity', 'schema': 'wp_viwiki'},
    }))
    calls = []
    read = SimpleNamespace(fence_end=None, ledger_fresh=True,
                           count=lambda start, end: int(start <= TX.timestamp() + 10 < end),
                           minutes=lambda start, end: [TX.timestamp()],
                           gaps=lambda start, end: [(TX.timestamp() + 30, None)],
                           pages=lambda start, end, limit: (2, 1, [(44, 1)]))

    @contextmanager
    def postgres_snapshot(selection, wiki):
        calls.append((selection['schema'], wiki))
        yield read, continuous_pages.PageScope(
            wiki=wiki, scope_start=START, tx=TX, as_of=NOW, generation=19)

    monkeypatch.setattr(continuous_pages, '_postgres_snapshot', postgres_snapshot, raising=False)
    sqlite_client, _ = pages_client
    store = sqlite_client.app.state.activity_store

    with TestClient(create_app(settings, store_factory=lambda _: store)) as client:
        root = '/api/v2/history'
        params = {'wiki': 'viwiki', 'start': START.isoformat(), 'end': END.isoformat()}
        scope = client.get(f'{root}/continuous-pages-scope', params={'wiki': 'viwiki'})
        pages = client.get(f'{root}/continuous-pages', params=params)
        revisions = client.get(f'{root}/continuous-revisions', params=params)
        assert scope.status_code == pages.status_code == revisions.status_code == 200
        assert scope.json()['generation'] == pages.json()['generation'] == revisions.json()['generation'] == 19
        assert pages.json()['missing_page_id_count'] == 1
        assert [part['status'] for part in revisions.json()['segments']] == ['full', 'data', 'gap']
        assert revisions.json()['data'][0]['revision_count'] is None
        assert revisions.json()['data'][0]['observed_revision_count'] == 1
        assert client.get(f'{root}/continuous-pages-scope', params={'wiki': 'enwiki'}).status_code == 200
        assert calls == [('wp_viwiki', 'viwiki')] * 3
        read.ledger_fresh = False
        unavailable = client.get(f'{root}/continuous-revisions', params=params)
        assert unavailable.status_code == 503
        assert unavailable.headers['cache-control'] == 'no-store'


@pytest.fixture
def pages_client(tmp_path, monkeypatch, settings):
    from api.app.main import create_app

    path = tmp_path / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', START, TX, [
            {'revision_id': 1, 'event_time': START + timedelta(seconds=10), 'page_id': 12},
            {'revision_id': 2, 'event_time': START + timedelta(seconds=20), 'page_id': 12},
            {'revision_id': 3, 'event_time': START + timedelta(seconds=30), 'page_id': None},
        ])
        store.observe('enwiki', [{'revision_id': 4, 'event_time': START + timedelta(seconds=90), 'page_id': 34}], 'sse')
        store.begin_reconciliation('enwiki', frontier=TX, query_start=TX, query_end=END)
        store.initialize_kafka_offsets('raw', {0: (None, 0)})
        MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    monkeypatch.setenv('HISTORY_CONTINUITY_DATABASES', json.dumps({'enwiki': str(path)}))
    monkeypatch.delenv('HISTORY_CONTINUITY_POSTGRES_DSN', raising=False)
    monkeypatch.setattr(continuity, 'utc_now', lambda: NOW)
    activity = SimpleNamespace(health=lambda: True, close=lambda: None)
    with TestClient(create_app(settings, store_factory=lambda _: activity)) as client:
        yield client, path


def test_ranking_reads_current_canonical_including_missing_page_ids_during_safe_fence(pages_client):
    client, _ = pages_client
    scope = client.get('/api/v2/history/continuous-pages-scope', params={'wiki': 'enwiki'})
    assert scope.status_code == 200, scope.text
    assert scope.json()['tx'] == TX.isoformat().replace('+00:00', 'Z')
    response = client.get('/api/v2/history/continuous-pages', params={
        'wiki': 'enwiki', 'start': START.isoformat(), 'end': END.isoformat(), 'limit': 10})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body['observed_revision_count'] == 4
    assert body['indexed_revision_count'] == 3
    assert body['missing_page_id_count'] == 1
    assert body['data'] == [{'page_id': 12, 'revision_count': 2}, {'page_id': 34, 'revision_count': 1}]
    assert response.headers['cache-control'] == 'no-store'


def test_ranking_fails_closed_for_conflict_and_unsafe_fence(pages_client):
    client, path = pages_client
    import sqlite3
    with sqlite3.connect(path) as db:
        db.execute('UPDATE reconciliation_fences SET query_start=?', ((TX - timedelta(seconds=1)).timestamp(),))
    assert client.get('/api/v2/history/continuous-pages-scope', params={'wiki': 'enwiki'}).status_code == 503
    with sqlite3.connect(path) as db:
        db.execute('UPDATE reconciliation_fences SET query_start=?', ((TX + timedelta(seconds=1)).timestamp(),))
    assert client.get('/api/v2/history/continuous-pages-scope', params={'wiki': 'enwiki'}).status_code == 503
    with sqlite3.connect(path) as db:
        db.execute('UPDATE reconciliation_fences SET query_start=?', (TX.timestamp(),))
        db.execute('INSERT INTO conflicts VALUES(?,?,?,?)', ('enwiki', 1, START.timestamp(), TX.timestamp()))
    response = client.get('/api/v2/history/continuous-pages', params={
        'wiki': 'enwiki', 'start': START.isoformat(), 'end': END.isoformat(), 'limit': 10})
    assert response.status_code == 503


def test_ranking_rejects_bad_ranges_and_unknown_wikis(pages_client):
    client, _ = pages_client
    for params in (
        {'wiki': 'dewiki', 'start': START.isoformat(), 'end': END.isoformat()},
        {'wiki': 'enwiki', 'start': END.isoformat(), 'end': START.isoformat()},
        {'wiki': 'enwiki', 'start': START.isoformat(), 'end': END.isoformat(), 'limit': 101},
    ):
        assert client.get('/api/v2/history/continuous-pages', params=params).status_code == 422


def test_ranking_reads_one_snapshot_when_writer_commits_during_request(pages_client, monkeypatch):
    import sqlite3

    client, path = pages_client
    original = ContinuityStore._state
    called = []

    def state(store, wiki):
        result = original(store, wiki)
        if store.readonly and not called:
            called.append(True)
            with sqlite3.connect(path) as writer:
                writer.execute('INSERT INTO revisions VALUES(?,?,?,?,?)',
                               ('enwiki', 5, (START + timedelta(seconds=100)).timestamp(), 44, 4))
                writer.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', ('enwiki',))
        return result

    monkeypatch.setattr(ContinuityStore, '_state', state)
    params = {'wiki': 'enwiki', 'start': START.isoformat(), 'end': END.isoformat(), 'limit': 10}
    first = client.get('/api/v2/history/continuous-pages', params=params)
    second = client.get('/api/v2/history/continuous-pages', params=params)
    assert first.status_code == second.status_code == 200
    assert first.json()['observed_revision_count'] == 4
    assert second.json()['observed_revision_count'] == 5
    assert second.json()['generation'] == first.json()['generation'] + 1


def test_ranking_rejects_invalid_page_id_in_canonical(pages_client):
    import sqlite3

    client, path = pages_client
    with sqlite3.connect(path) as db:
        db.execute('UPDATE revisions SET page_id=? WHERE revision_id=?', ('invalid', 3))
    params = {'wiki': 'enwiki', 'start': START.isoformat(), 'end': END.isoformat()}
    assert client.get('/api/v2/history/continuous-pages', params=params).status_code == 503


def test_ranking_preserves_empty_and_missing_only_counts(pages_client):
    import sqlite3

    client, path = pages_client
    params = {'wiki': 'enwiki', 'start': START.isoformat(), 'end': TX.isoformat()}
    with sqlite3.connect(path) as db:
        db.execute('UPDATE revisions SET page_id=NULL WHERE wiki=?', ('enwiki',))
    response = client.get('/api/v2/history/continuous-pages', params=params)
    assert response.status_code == 200, response.text
    body = response.json()
    assert (body['observed_revision_count'], body['indexed_revision_count'],
            body['missing_page_id_count'], body['data']) == (3, 0, 3, [])
    params.update(start=END.isoformat(), end=NOW.isoformat())
    response = client.get('/api/v2/history/continuous-pages', params=params)
    assert response.status_code == 200, response.text
    body = response.json()
    assert (body['observed_revision_count'], body['indexed_revision_count'],
            body['missing_page_id_count'], body['data']) == (0, 0, 0, [])


def test_policy2_revisions_preserve_active_gap_while_showing_observations(pages_client):
    client, _ = pages_client
    params = {'wiki': 'enwiki', 'start': START.isoformat(), 'end': END.isoformat(), 'period': 'day'}
    response = client.get('/api/v2/history/continuous-revisions', params=params)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body['policy_version'] == 2
    assert [item['status'] for item in body['segments']] == ['full', 'gap']
    assert body['revision_count'] == 4
    assert body['data'][0]['coverage'] == 'gap'
    assert body['data'][0]['observed_revision_count'] == 4
    assert body['data'][0]['revision_count'] is None
    assert client.get('/api/v1/history/continuous-revisions', params=params).status_code == 503


@pytest.mark.parametrize('period,step', [
    ('minute', timedelta(minutes=1)), ('5min', timedelta(minutes=5)),
    ('15min', timedelta(minutes=15)), ('hour', timedelta(hours=1)),
])
def test_policy2_subday_buckets_cross_midnight(pages_client, monkeypatch, period, step):
    client, path = pages_client
    midnight = START + timedelta(days=1)
    lower = midnight - timedelta(seconds=20)
    upper = midnight + timedelta(seconds=20)
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', lower, midnight, [
            {'revision_id': 1, 'event_time': lower, 'page_id': 12},
        ])
        store.observe('viwiki', [
            {'revision_id': 2, 'event_time': midnight, 'page_id': 34},
            {'revision_id': 3, 'event_time': upper, 'page_id': 34},
        ], 'sse')
    monkeypatch.setitem(client.app.state.continuity_reader.paths, 'viwiki', path)
    monkeypatch.setattr(continuity, 'utc_now', lambda: upper + timedelta(seconds=1))
    params = {'wiki': 'viwiki', 'start': lower.isoformat(), 'end': upper.isoformat(), 'period': period}
    response = client.get('/api/v2/history/continuous-revisions', params=params)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body['revision_count'] == 2 and body['period'] == period
    data = body['data']
    def stamps(field):
        return [datetime.fromisoformat(row[field]) for row in data]
    assert stamps('bucket_start') == [midnight - step, midnight]
    assert stamps('bucket_end') == [midnight, midnight + step]
    assert stamps('interval_start') == [lower, midnight]
    assert stamps('interval_end') == [midnight, upper]
    assert [row['coverage'] for row in data] == ['full', 'data']
    assert [row['revision_count'] for row in data] == [1, 1]
    assert client.get('/api/v1/history/continuous-revisions', params=params).status_code == 422


@pytest.mark.parametrize('period', ['5min', '15min', 'hour'])
def test_policy2_subday_bucket_retains_gap_and_observed_count(pages_client, period):
    client, _ = pages_client
    params = {'wiki': 'enwiki', 'start': START.isoformat(), 'end': END.isoformat(), 'period': period}
    response = client.get('/api/v2/history/continuous-revisions', params=params)
    assert response.status_code == 200, response.text
    row, = response.json()['data']
    assert row['coverage'] == 'gap' and row['revision_count'] is None
    assert row['observed_revision_count'] == 4


def test_policy2_revisions_show_recorded_sse_gap_inside_minute_with_data(pages_client):
    from ingestion.collector.app.history_observed_gaps import record_observed_gaps

    client, path = pages_client
    with ContinuityStore(path) as store:
        with store.db:
            store.db.execute('DELETE FROM reconciliation_fences')
        record_observed_gaps(store, 'enwiki', {'source_proven': False, 'gaps': [{
            'cause': 'sse_eof', 'start': (START + timedelta(seconds=80)).isoformat(),
            'end': (START + timedelta(seconds=100)).isoformat()}]}, observed_at=NOW)
    params = {'wiki': 'enwiki', 'start': START.isoformat(), 'end': NOW.isoformat(), 'period': 'day'}
    response = client.get('/api/v2/history/continuous-revisions', params=params)
    assert response.status_code == 200, response.text
    segments = response.json()['segments']
    assert any(s['status'] == 'gap'
               and datetime.fromisoformat(s['start'].replace('Z', '+00:00')) <= START + timedelta(seconds=80)
               and datetime.fromisoformat(s['end'].replace('Z', '+00:00')) >= START + timedelta(seconds=100)
               for s in segments)


def test_policy2_revisions_fail_closed_when_gap_observations_are_stale(pages_client):
    from ingestion.collector.app.history_observed_gaps import record_observed_gaps

    client, path = pages_client
    with ContinuityStore(path) as store:
        record_observed_gaps(store, 'enwiki', {'source_proven': False, 'gaps': []},
                             observed_at=NOW - timedelta(minutes=5))
    params = {'wiki': 'enwiki', 'start': START.isoformat(), 'end': NOW.isoformat(), 'period': 'day'}
    assert client.get('/api/v2/history/continuous-revisions', params=params).status_code == 503
    params['end'] = TX.isoformat()
    assert client.get('/api/v2/history/continuous-revisions', params=params).status_code == 200


def test_policy2_open_sse_gap_extends_to_requested_end(pages_client):
    from ingestion.collector.app.history_observed_gaps import record_observed_gaps

    client, path = pages_client
    with ContinuityStore(path) as store:
        with store.db:
            store.db.execute('DELETE FROM reconciliation_fences')
        record_observed_gaps(store, 'enwiki', {'source_proven': False, 'gaps': [{
            'cause': 'sse_transport_error', 'start': (START + timedelta(seconds=80)).isoformat(),
            'end': None}]}, observed_at=NOW)
    params = {'wiki': 'enwiki', 'start': START.isoformat(), 'end': NOW.isoformat(), 'period': 'day'}
    response = client.get('/api/v2/history/continuous-revisions', params=params)
    assert response.status_code == 200, response.text
    final = response.json()['segments'][-1]
    assert final['status'] == 'gap'
    assert datetime.fromisoformat(final['start'].replace('Z', '+00:00')) <= START + timedelta(seconds=80)
    assert datetime.fromisoformat(final['end'].replace('Z', '+00:00')) == NOW


@pytest.mark.parametrize('period', ['day', 'week', 'month'])
def test_policy2_revisions_match_existing_counts_when_no_fence(pages_client, period):
    import sqlite3

    client, path = pages_client
    with sqlite3.connect(path) as db:
        db.execute('DELETE FROM reconciliation_fences')
    params = {'wiki': 'enwiki', 'start': START.isoformat(), 'end': NOW.isoformat(), 'period': period}
    old = client.get('/api/v1/history/continuous-revisions', params=params)
    new = client.get('/api/v2/history/continuous-revisions', params=params)
    assert old.status_code == new.status_code == 200
    first, second = old.json(), new.json()
    assert first.pop('policy_version') == 1 and second.pop('policy_version') == 2
    assert first == second
