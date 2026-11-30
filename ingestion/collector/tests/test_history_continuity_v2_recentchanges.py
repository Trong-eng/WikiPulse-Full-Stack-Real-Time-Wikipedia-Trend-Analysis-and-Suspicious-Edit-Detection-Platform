import json
from datetime import datetime, timezone

import pytest


class Response:
    headers = {}
    status_code = 200

    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self.payload


class Session:
    def __init__(self, payload):
        self.payload = payload
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return Response(self.payload)


def test_exact_second_boundaries_and_page_conversion(tmp_path):
    from ingestion.collector.app.history_continuity_v2_recentchanges import RecentChangesPage

    start = 1_700_000_000_000_000
    session = Session({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 123, 'pageid': 45, 'timestamp': '2023-11-14T22:13:20Z'},
    ]}, 'continue': {'continue': '-||', 'rccontinue': '20231114221320|42'}})
    client = RecentChangesPage(session, api_lock=tmp_path / 'shared',
                               clock=lambda: datetime(2023, 11, 15, tzinfo=timezone.utc))
    rows, cursor = client.fetch('enwiki', start, start + 60_000_000, '')
    assert rows == [{'wiki': 'enwiki', 'revision_id': 123, 'page_id': 45,
                     'event_type': 'edit', 'event_time': start}]
    assert json.loads(cursor) == {'continue': '-||', 'rccontinue': '20231114221320|42'}
    params = session.calls[0][1]['params']
    assert params['rcstart'] == '2023-11-14T22:13:20Z'
    assert params['rcend'] == '2023-11-14T22:14:19Z'


def test_fractional_bounds_never_request_before_tx(tmp_path):
    from ingestion.collector.app.history_continuity_v2_recentchanges import RecentChangesPage

    session = Session({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 123, 'pageid': 45, 'timestamp': '2023-11-14T22:13:21Z'},
    ]}})
    client = RecentChangesPage(session, api_lock=tmp_path / 'shared',
                               clock=lambda: datetime(2023, 11, 15, tzinfo=timezone.utc))
    start = 1_700_000_000_736_317
    rows, cursor = client.fetch('enwiki', start, start + 60_000_000, '')
    assert rows[0]['event_time'] == 1_700_000_001_000_000
    assert cursor is None
    params = session.calls[0][1]['params']
    assert params['rcstart'] == '2023-11-14T22:13:21Z'
    assert params['rcend'] == '2023-11-14T22:14:20Z'


def test_fractional_interval_without_whole_second_makes_no_request(tmp_path):
    from ingestion.collector.app.history_continuity_v2_recentchanges import RecentChangesPage

    session = Session({})
    client = RecentChangesPage(session, api_lock=tmp_path / 'shared',
                               clock=lambda: datetime(2023, 11, 15, tzinfo=timezone.utc))
    start = 1_700_000_000_100_000
    assert client.fetch('viwiki', start, start + 500_000, '') == ([], None)
    assert session.calls == []


@pytest.mark.parametrize('payload', [
    {'error': {'code': 'maxlag'}}, {'warnings': {}, 'query': {'recentchanges': []}},
    {'query': {'recentchanges': [{'type': 'edit', 'revid': 0, 'pageid': 1,
                                  'timestamp': '2023-11-14T22:13:20Z'}]}},
    {'query': {'recentchanges': [{'type': 'edit', 'revid': 1, 'pageid': 1,
                                  'timestamp': '2023-11-14T22:14:20Z'}]}},
    {'query': {'recentchanges': []}, 'continue': {'continue': '-||'}},
])
def test_bad_source_page_fails_closed(tmp_path, payload):
    from ingestion.collector.app.history_continuity_v2_recentchanges import RecentChangesPage

    session = Session(payload)
    client = RecentChangesPage(session, api_lock=tmp_path / 'shared',
                               clock=lambda: datetime(2023, 11, 15, tzinfo=timezone.utc))
    with pytest.raises(ValueError):
        client.fetch('enwiki', 1_700_000_000_000_000, 1_700_000_060_000_000, '')


def test_api_error_extends_shared_cooldown(tmp_path):
    from ingestion.collector.app.history_bridge import BridgeError, acquire_api_lock
    from ingestion.collector.app.history_continuity_v2_recentchanges import RecentChangesPage

    now = datetime(2023, 11, 15, tzinfo=timezone.utc)
    session = Session({'error': {'code': 'maxlag'}})
    client = RecentChangesPage(session, api_lock=tmp_path / 'shared', clock=lambda: now)
    with pytest.raises(ValueError):
        client.fetch('enwiki', 1_700_000_000_000_000, 1_700_000_060_000_000, '')
    with pytest.raises(BridgeError):
        acquire_api_lock(tmp_path / 'shared', now=now.replace(second=20))


def test_transient_source_error_is_retryable_but_stays_fail_closed(tmp_path):
    from ingestion.collector.app.history_continuity_v2_recentchanges import (
        RecentChangesPage,
        SourceRetry,
    )

    now = datetime(2023, 11, 15, tzinfo=timezone.utc)
    client = RecentChangesPage(Session({'error': {'code': 'maxlag'}}),
                               api_lock=tmp_path / 'shared', clock=lambda: now)
    with pytest.raises(SourceRetry):
        client.fetch('enwiki', 1_700_000_000_000_000, 1_700_000_060_000_000, '')


@pytest.mark.parametrize('wiki,start,end,cursor', [
    ('otherwiki', 1_700_000_000_000_000, 1_700_000_060_000_000, ''),
    ('enwiki', 1_700_000_000_000_000, 1_700_000_301_000_000, ''),
    ('enwiki', 1_700_000_000_000_000, 1_700_000_060_000_000, '{broken'),
])
def test_invalid_request_rejected_before_network(tmp_path, wiki, start, end, cursor):
    from ingestion.collector.app.history_continuity_v2_recentchanges import RecentChangesPage

    session = Session({})
    client = RecentChangesPage(session, api_lock=tmp_path / 'shared',
                               clock=lambda: datetime(2023, 11, 15, tzinfo=timezone.utc))
    with pytest.raises(ValueError):
        client.fetch(wiki, start, end, cursor)
    assert session.calls == []


def test_continuation_sent_and_shared_cooldown_applied(tmp_path):
    from ingestion.collector.app.history_bridge import BridgeError
    from ingestion.collector.app.history_continuity_v2_recentchanges import RecentChangesPage

    session = Session({'query': {'recentchanges': []}})
    now = datetime(2023, 11, 15, tzinfo=timezone.utc)
    client = RecentChangesPage(session, api_lock=tmp_path / 'shared', clock=lambda: now)
    cursor = json.dumps({'continue': '-||', 'rccontinue': '20231114221320|42'})
    assert client.fetch('viwiki', 1_700_000_000_000_000, 1_700_000_060_000_000, cursor) == ([], None)
    assert session.calls[0][1]['params']['rccontinue'] == '20231114221320|42'
    with pytest.raises(BridgeError):
        client.fetch('viwiki', 1_700_000_000_000_000, 1_700_000_060_000_000, cursor)
    assert len(session.calls) == 1


def test_redirect_rejected_without_following(tmp_path):
    from ingestion.collector.app.history_continuity_v2_recentchanges import RecentChangesPage

    class Redirect(Session):
        def get(self, url, **kwargs):
            self.calls.append((url, kwargs))
            response = Response({'query': {'recentchanges': []}})
            response.status_code = 302
            return response

    session = Redirect({})
    client = RecentChangesPage(session, api_lock=tmp_path / 'shared',
                               clock=lambda: datetime(2023, 11, 15, tzinfo=timezone.utc))
    with pytest.raises(ValueError):
        client.fetch('enwiki', 1_700_000_000_000_000, 1_700_000_060_000_000, '')
    assert session.calls[0][1]['allow_redirects'] is False


@pytest.mark.parametrize('page_field', [{}, {'pageid': None}])
def test_missing_page_id_preserves_revision(tmp_path, page_field):
    from ingestion.collector.app.history_continuity_v2_recentchanges import RecentChangesPage

    event = {'type': 'edit', 'revid': 12, 'timestamp': '2023-11-14T22:13:20Z', **page_field}
    session = Session({'query': {'recentchanges': [event]}})
    client = RecentChangesPage(session, api_lock=tmp_path / 'shared',
                               clock=lambda: datetime(2023, 11, 15, tzinfo=timezone.utc))
    rows, cursor = client.fetch('enwiki', 1_700_000_000_000_000, 1_700_000_060_000_000, '')
    assert rows == [{'wiki': 'enwiki', 'revision_id': 12, 'page_id': None,
                     'event_type': 'edit', 'event_time': 1_700_000_000_000_000}]
    assert cursor is None


@pytest.mark.parametrize('page_id', [0, -1, True, '123', 1.5, 2**63])
def test_invalid_page_id_rejects_page(tmp_path, page_id):
    from ingestion.collector.app.history_continuity_v2_recentchanges import RecentChangesPage

    event = {'type': 'edit', 'revid': 12, 'timestamp': '2023-11-14T22:13:20Z', 'pageid': page_id}
    session = Session({'query': {'recentchanges': [event]}})
    client = RecentChangesPage(session, api_lock=tmp_path / 'shared',
                               clock=lambda: datetime(2023, 11, 15, tzinfo=timezone.utc))
    with pytest.raises(ValueError):
        client.fetch('enwiki', 1_700_000_000_000_000, 1_700_000_060_000_000, '')
