"""Offline tests for one sanitized RecentChanges page; no network is used."""

import json
from datetime import datetime, timedelta, timezone

import pytest
import requests

from ingestion.collector.app.history_pg_source import RecentChangesPageClient, SourcePageError

NOW = datetime(2026, 11, 29, tzinfo=timezone.utc)
START = NOW - timedelta(days=2)
END = START + timedelta(minutes=15)


class Response:
    def __init__(self, payload, status=200, headers=None):
        self.payload, self.status_code, self.headers = payload, status, headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError('PRIVATE source response', response=self)

    def json(self):
        return self.payload


class Session:
    def __init__(self, response):
        self.response, self.calls = response, []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return self.response


def test_page_returns_only_safe_observations_and_persists_cursor():
    session = Session(Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 5, 'timestamp': '2026-11-27T00:01:00Z',
         'user': 'PRIVATE-USER', 'comment': 'PRIVATE-COMMENT'},
        {'type': 'new', 'revid': None, 'timestamp': '2026-11-27T00:02:00Z'},
    ]}, 'continue': {'continue': '-||', 'rccontinue': 'abc'}}))
    client = RecentChangesPageClient(session, clock=lambda: NOW)
    result = client.fetch('enwiki', START, END, None)
    assert result['observations'] == [(5, datetime(2026, 11, 27, 0, 1, tzinfo=timezone.utc).timestamp(), 'edit')]
    assert result['missing'] == 1 and result['complete'] is False
    assert json.loads(result['cursor']) == {'continue': '-||', 'rccontinue': 'abc'}
    assert 'PRIVATE' not in repr(result)
    assert session.calls[0][1]['params']['rclimit'] == 'max'
    assert session.calls[0][1]['params']['maxlag'] == 5


def test_continuation_is_validated_and_resumed():
    session = Session(Response({'query': {'recentchanges': []}}))
    client = RecentChangesPageClient(session, clock=lambda: NOW)
    result = client.fetch('viwiki', START, END, json.dumps({'continue': '-||', 'rccontinue': 'next'}))
    assert result == {'cursor': None, 'complete': True, 'missing': 0, 'observations': []}
    assert session.calls[0][1]['params']['rccontinue'] == 'next'
    with pytest.raises(SourcePageError):
        client.fetch('viwiki', START, END, '{"continue":"-||","rccontinue":"x","rclimit":"1"}')
    assert len(session.calls) == 1


def test_fractional_bounds_request_only_the_whole_second_in_the_interval():
    candidates = [{'type': 'edit', 'revid': n, 'timestamp': f'2026-11-27T10:18:{second:02d}Z'}
                  for n, second in enumerate((39, 40, 41), 1)]
    session = Session(Response({'query': {'recentchanges': candidates}}))
    client = RecentChangesPageClient(session, clock=lambda: NOW)
    start = START.replace(hour=10, minute=18, second=39, microsecond=205755)
    end = START.replace(hour=10, minute=18, second=40, microsecond=225528)
    assert [row[0] for row in client.fetch_with_page_ids('enwiki', start, end, None)['observations']] == [2]
    params = session.calls[0][1]['params']
    assert params['rcstart'] == params['rcend'] == '2026-11-27T10:18:40Z'
    assert client.fetch_with_page_ids('enwiki', end, end+timedelta(milliseconds=50), None)['complete']
    assert len(session.calls) == 1


def test_invalid_kafka_record_lookup_requires_matching_metadata_and_keeps_it_private():
    from ingestion.collector.app.history_pg_invalid import title_hash

    template = {'type': 'new', 'ns': 0, 'timestamp': '2026-11-27T00:01:00Z', 'pageid': 9}
    session = Session(Response({'query': {'recentchanges': [
        {**template, 'rcid': 31, 'revid': 1, 'title': 'PRIVATE title'},
        {**template, 'rcid': 31, 'revid': 2, 'title': 'Fixture page'},
        {**template, 'rcid': 32, 'revid': 3, 'title': 'Fixture page'},
    ]}}))
    locator = {'rcid': 31, 'kind': 'new', 'namespace': 0, 'title_hash': title_hash('Fixture_page')}
    client = RecentChangesPageClient(session, clock=lambda: NOW)
    page = client.fetch_invalid_record('enwiki', START, END, None, locator)
    assert page['matches'] == [(2, START.timestamp()+60, 'new', 9)]
    assert page['complete'] and page['missing'] == 0
    assert 'PRIVATE' not in repr(page) and 'Fixture' not in repr(page)
    assert session.calls[0][1]['params']['rcprop'] == 'ids|timestamp|title'


@pytest.mark.parametrize('start,end', [
    (NOW - timedelta(days=29), END),
    (START, NOW - timedelta(seconds=119)),
    (END, START),
    (START.replace(tzinfo=None), END),
])
def test_invalid_bounds_rejected_before_network(start, end):
    session = Session(Response({'query': {'recentchanges': []}}))
    with pytest.raises(SourcePageError):
        RecentChangesPageClient(session, clock=lambda: NOW).fetch('enwiki', start, end, None)
    assert session.calls == []


@pytest.mark.parametrize('payload', [
    {'error': {'code': 'maxlag', 'info': 'PRIVATE'}},
    {'query': {'recentchanges': []}, 'continue': {'rccontinue': 'bad'}},
    {'query': {'recentchanges': [{'type': 'edit', 'revid': 1, 'timestamp': 'no'}]}},
])
def test_invalid_source_response_is_sanitized(payload):
    with pytest.raises(SourcePageError) as error:
        RecentChangesPageClient(Session(Response(payload)), clock=lambda: NOW).fetch('enwiki', START, END, None)
    assert 'PRIVATE' not in str(error.value)


def test_http_429_retry_after_is_preserved_without_raw_response():
    with pytest.raises(SourcePageError) as error:
        RecentChangesPageClient(Session(Response({}, 429, {'Retry-After': '45'})), clock=lambda: NOW).fetch(
            'enwiki', START, END, None)
    assert error.value.retry_after == 45
    assert error.value.definitive_retry is True
    assert 'PRIVATE' not in str(error.value)


def test_maxlag_is_definitive_but_timeout_remains_uncertain():
    with pytest.raises(SourcePageError) as error:
        RecentChangesPageClient(Session(Response({'error': {'code': 'maxlag'}}, headers={'Retry-After': '45'})),
                                clock=lambda: NOW).fetch('enwiki', START, END, None)
    assert error.value.definitive_retry is True
    assert error.value.retry_after == 45

    class TimedOut:
        def get(self, *args, **kwargs):
            raise requests.Timeout('PRIVATE')

    with pytest.raises(SourcePageError) as error:
        RecentChangesPageClient(TimedOut(), clock=lambda: NOW).fetch('enwiki', START, END, None)
    assert error.value.definitive_retry is False
    assert 'PRIVATE' not in str(error.value)


def test_retention_is_rechecked_on_every_page():
    session = Session(Response({'query': {'recentchanges': []}}))
    clock = [NOW]
    client = RecentChangesPageClient(session, clock=lambda: clock[0])
    client.fetch('enwiki', START, END, None)
    clock[0] = START + timedelta(days=29)
    with pytest.raises(SourcePageError):
        client.fetch('enwiki', START, END, json.dumps({'continue': '-||', 'rccontinue': 'next'}))
    assert len(session.calls) == 1


def test_duplicate_or_stalled_cursor_rejected():
    session = Session(Response({'query': {'recentchanges': []},
                                'continue': {'continue': '-||', 'rccontinue': 'next'}}))
    client = RecentChangesPageClient(session, clock=lambda: NOW)
    with pytest.raises(SourcePageError):
        client.fetch('enwiki', START, END, '{"continue":"-||","rccontinue":"x","rccontinue":"next"}')
    assert not session.calls
    with pytest.raises(SourcePageError):
        client.fetch('enwiki', START, END, json.dumps({'continue': '-||', 'rccontinue': 'next'}))


def test_invalid_revision_ids_are_missing_not_zero_or_accepted():
    events = [{'type': 'edit', 'revid': value, 'timestamp': '2026-11-27T00:01:00Z'}
              for value in (False, -1, 0, 2**63)]
    page = RecentChangesPageClient(Session(Response({'query': {'recentchanges': events}})),
                                   clock=lambda: NOW).fetch('enwiki', START, END, None)
    assert page['missing'] == 4 and page['observations'] == []


def test_page_with_ids_preserves_page_id_and_unknown_without_changing_legacy_shape():
    events = [
        {'type': 'edit', 'revid': 5, 'pageid': 42, 'timestamp': '2026-11-27T00:01:00Z'},
        {'type': 'new', 'revid': 6, 'timestamp': '2026-11-27T00:02:00Z'},
    ]
    session = Session(Response({'query': {'recentchanges': events}}))
    client = RecentChangesPageClient(session, clock=lambda: NOW)
    page = client.fetch_with_page_ids('enwiki', START, END, None)
    assert [row[3] for row in page['observations']] == [42, None]
    assert all(len(row) == 3 for row in client.fetch('enwiki', START, END, None)['observations'])


@pytest.mark.parametrize('page_id', [False, 0, -1, 2**63, '42'])
def test_page_with_ids_rejects_invalid_page_ids(page_id):
    event = {'type': 'edit', 'revid': 5, 'pageid': page_id, 'timestamp': '2026-11-27T00:01:00Z'}
    client = RecentChangesPageClient(Session(Response({'query': {'recentchanges': [event]}})), clock=lambda: NOW)
    with pytest.raises(SourcePageError):
        client.fetch_with_page_ids('enwiki', START, END, None)
