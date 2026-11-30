"""Opt-in page reader; responses are observations, never completeness proof."""

import json
from datetime import datetime, timedelta, timezone

import requests

from ingestion.collector.app.history_bridge import (
    BridgeError,
    acquire_api_lock,
    defer_api,
    retry_delay,
)
from ingestion.collector.app.history_continuity_v2_worker import PageAdapter

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_SECOND = 1_000_000


class SourceRetry(ValueError):
    """Temporary source unavailability; a retry must refetch the interval."""


def _cursor(value):
    if (type(value) is not dict or set(value) != {'continue', 'rccontinue'}
            or any(type(v) is not str or not v or len(v) > 2048
                   or any(ord(c) < 32 or ord(c) == 127 for c in v) for v in value.values())):
        raise ValueError('invalid continuation')
    return value


class RecentChangesPage(PageAdapter):
    """Fetch one bounded page; never establishes provenance or advances T_x."""

    def __init__(self, session, *, api_lock, clock=lambda: datetime.now(timezone.utc)):
        if not callable(clock):
            raise ValueError('invalid clock')
        self.session, self.api_lock, self.clock = session, api_lock, clock

    def fetch(self, wiki, start, end, cursor):
        if (wiki not in {'enwiki', 'viwiki'} or type(start) is not int or type(end) is not int
                or start < 0
                or not 0 < end - start <= 300 * _SECOND or type(cursor) is not str
                or len(cursor) > 4096):
            raise ValueError('invalid source bounds')
        try:
            low = _EPOCH + timedelta(microseconds=start)
            high = _EPOCH + timedelta(microseconds=end)
            now = self.clock()
            if (not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None
                    or low <= now - timedelta(days=29) or high > now):
                raise ValueError('invalid source time')
            previous = _cursor(json.loads(cursor)) if cursor else None
        except (ValueError, TypeError, OverflowError):
            raise ValueError('invalid source preflight') from None
        # MediaWiki revision timestamps have whole-second precision. Request only
        # represented timestamps in [start,end), never before the true frontier.
        first = ((start + _SECOND - 1) // _SECOND) * _SECOND
        last = ((end - 1) // _SECOND) * _SECOND
        if first > last:
            if previous is not None:
                raise ValueError('unexpected continuation for empty interval')
            return [], None
        request_start = _EPOCH + timedelta(microseconds=first)
        request_end = _EPOCH + timedelta(microseconds=last)
        params = {'action': 'query', 'list': 'recentchanges', 'format': 'json', 'formatversion': 2,
                  'rctype': 'edit|new', 'rcprop': 'ids|timestamp', 'rclimit': 'max', 'rcdir': 'newer',
                  'rcstart': request_start.strftime('%Y-%m-%dT%H:%M:%SZ'),
                  'rcend': request_end.strftime('%Y-%m-%dT%H:%M:%SZ'), 'maxlag': 5}
        if previous:
            params.update(previous)
        with acquire_api_lock(self.api_lock, now=now) as lock:
            delay = 30
            try:
                response = self.session.get(
                    f'https://{wiki[:-4]}.wikipedia.org/w/api.php', params=params, timeout=30,
                    allow_redirects=False,
                    headers={'User-Agent': 'WikiPulse/0.1 (https://github.com/Trong-eng/'
                             'WikiPulse-Full-Stack-Real-Time-Wikipedia-Trend-Analysis-and-Suspicious-Edit-Detection-Platform)'})
                response.raise_for_status()
                if response.status_code != 200:
                    raise ValueError('unexpected status')
                payload = response.json()
                if type(payload) is dict and ('error' in payload or 'warnings' in payload):
                    delay = retry_delay(BridgeError('source error', response.headers.get('Retry-After')))
                else:
                    delay = 12
            except requests.RequestException as exc:
                delay = retry_delay(exc)
                status = getattr(getattr(exc, 'response', None), 'status_code', None)
                if status is None or status == 429 or 500 <= status <= 599:
                    raise SourceRetry('source temporarily unavailable') from None
                raise ValueError('source request failed') from None
            except ValueError:
                raise ValueError('source request failed') from None
            finally:
                defer_api(lock, self.clock() + timedelta(seconds=delay))
        try:
            if (type(payload) is dict and type(payload.get('error')) is dict
                    and payload['error'].get('code') in {'maxlag', 'ratelimited'}):
                raise SourceRetry('source temporarily unavailable')
            if type(payload) is not dict or 'error' in payload or 'warnings' in payload:
                raise ValueError('source error')
            events = payload['query']['recentchanges']
            if type(events) is not list:
                raise ValueError('invalid events')
            continuation = payload.get('continue')
            if continuation is not None:
                _cursor(continuation)
                if continuation == previous:
                    raise ValueError('repeated continuation')
            rows = []
            for event in events:
                if type(event) is not dict or event['type'] not in {'edit', 'new'}:
                    raise ValueError('invalid event')
                rid, page = event['revid'], event.get('pageid')
                if (type(rid) is not int or not 0 < rid < 2**63
                        or (page is not None and (type(page) is not int or not 0 < page < 2**63))):
                    raise ValueError('invalid identifiers')
                stamp = datetime.strptime(event['timestamp'], '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)
                if not low <= stamp < high:
                    raise ValueError('event outside requested range')
                delta = stamp - _EPOCH
                micros = (delta.days * 86400 + delta.seconds) * _SECOND
                rows.append({'wiki': wiki, 'revision_id': rid, 'page_id': page,
                             'event_type': event['type'], 'event_time': micros})
            result_cursor = json.dumps(continuation, sort_keys=True, separators=(',', ':')) if continuation else None
            return rows, result_cursor
        except SourceRetry:
            raise
        except (KeyError, TypeError, ValueError, OverflowError):
            raise ValueError('invalid source response') from None
