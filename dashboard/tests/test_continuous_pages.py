from datetime import datetime, timedelta, timezone

import httpx

from dashboard.api_client import APIClient

START = datetime(2026, 11, 1, tzinfo=timezone.utc)
TX = START + timedelta(days=1)
END = TX + timedelta(days=1)
NOW = END + timedelta(days=1)


def scope():
    return {'wiki': 'enwiki', 'scope_start': START.isoformat(), 'tx': TX.isoformat(),
            'as_of': NOW.isoformat(), 'generation': 7, 'policy_version': 2}


def pages():
    return {**scope(), 'start': START.isoformat(), 'end': END.isoformat(),
            'observed_revision_count': 4, 'indexed_revision_count': 3, 'missing_page_id_count': 1,
            'data': [{'page_id': 12, 'revision_count': 2}, {'page_id': 34, 'revision_count': 1}]}


def test_client_reads_and_validates_live_page_scope_and_ranking():
    paths = []
    def respond(request):
        paths.append(request.url.path)
        return httpx.Response(200, json=scope() if request.url.path.endswith('-scope') else pages())
    client = APIClient('http://example.test', transport=httpx.MockTransport(respond))
    assert client.get_continuous_page_scope('enwiki').state == 'ok'
    result = client.get_continuous_pages('enwiki', start=START, end=END, limit=10)
    assert result.state == 'ok' and result.payload['missing_page_id_count'] == 1
    assert paths == ['/api/v2/history/continuous-pages-scope', '/api/v2/history/continuous-pages']


def test_client_rejects_inconsistent_ranking_and_never_falls_back():
    invalid = pages()
    invalid['missing_page_id_count'] = 0
    client = APIClient('http://example.test', transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json=invalid)))
    assert client.get_continuous_pages('enwiki', start=START, end=END).state == 'error'


def test_enwiki_policy2_routes_directly_and_keeps_publication_on_shared_api(monkeypatch):
    monkeypatch.setenv('DASHBOARD_ENWIKI_CONTINUITY_API_URL', 'http://enwiki-continuity.test')
    calls = []

    def respond(request):
        calls.append((request.url.host, request.url.path))
        return httpx.Response(404, json={'detail': {'code': 'HISTORY_NOT_FOUND'}})

    client = APIClient('http://shared.test', transport=httpx.MockTransport(respond))
    client.get_continuous_page_scope('enwiki')
    client.get_policy2_revisions('enwiki', start=START, end=END)
    client.get_continuous_pages('enwiki', start=START, end=END)
    client.get_continuous_page_scope('viwiki')
    client.get_history_revisions('enwiki', period='month')
    assert calls == [
        ('enwiki-continuity.test', '/api/v2/history/continuous-pages-scope'),
        ('enwiki-continuity.test', '/api/v2/history/continuous-revisions'),
        ('enwiki-continuity.test', '/api/v2/history/continuous-pages'),
        ('shared.test', '/api/v2/history/continuous-pages-scope'),
        ('shared.test', '/api/v1/history/revisions'),
    ]


def test_client_reports_empty_ranking_without_discarding_observed_total():
    empty = {**pages(), 'indexed_revision_count': 0, 'missing_page_id_count': 4, 'data': []}
    client = APIClient('http://example.test', transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json=empty)))
    result = client.get_continuous_pages('enwiki', start=START, end=END)
    assert result.state == 'empty' and result.payload['observed_revision_count'] == 4


def test_client_reads_policy2_revision_buckets_without_falling_back():
    start = START
    tx = start + timedelta(minutes=1)
    end = start + timedelta(minutes=2)
    now = start + timedelta(minutes=3)
    payload = {'wiki': 'enwiki', 'scope_start': start.isoformat(), 'tx': tx.isoformat(),
               'as_of': now.isoformat(), 'lag_seconds': 120, 'policy_version': 2, 'generation': 7,
               'revision_count': 4, 'conflict_count': 0, 'period': 'day',
               'segments': [{'start': start.isoformat(), 'end': tx.isoformat(), 'status': 'full'},
                            {'start': tx.isoformat(), 'end': end.isoformat(), 'status': 'gap'}],
               'data': [{'bucket_start': start.isoformat(), 'bucket_end': (start + timedelta(days=1)).isoformat(),
                         'interval_start': start.isoformat(), 'interval_end': end.isoformat(),
                         'revision_count': None, 'observed_revision_count': 4, 'coverage': 'gap'}]}
    paths = []
    def respond(request):
        paths.append(request.url.path)
        return httpx.Response(200, json=payload)
    client = APIClient('http://example.test', transport=httpx.MockTransport(respond))
    result = client.get_policy2_revisions('enwiki', start=start, end=end, period='day')
    assert result.state == 'ok' and result.payload['data'][0]['revision_count'] is None
    assert paths == ['/api/v2/history/continuous-revisions']
