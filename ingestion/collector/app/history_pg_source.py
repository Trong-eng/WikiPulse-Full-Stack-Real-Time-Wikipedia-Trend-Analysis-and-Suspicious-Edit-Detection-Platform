"""One bounded RecentChanges page for isolated dispatcher integration.

This client owns no checkpoint, retry loop, network scheduler, or runtime wiring.
It must only be called after a durable dispatcher fence/marker is established.
"""

import json
from datetime import datetime, timedelta, timezone

import requests

from ingestion.collector.app.history_bridge import BridgeError, retry_delay


class SourcePageError(ValueError):
    """Sanitized source error; request data and response payload are never exposed."""

    def __init__(self, message, retry_after=None, *, definitive_retry=False, not_sent=False):
        super().__init__(message)
        self.retry_after = retry_after
        self.definitive_retry = definitive_retry
        self.not_sent = not_sent


def _utc(stamp):
    if not isinstance(stamp, datetime) or stamp.tzinfo is None or stamp.utcoffset() is None:
        raise SourcePageError('timestamp must have a timezone')
    return stamp.astimezone(timezone.utc)


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate key')
        result[key] = value
    return result


def _continuation(value):
    if (not isinstance(value, dict) or set(value) != {'continue', 'rccontinue'}
            or not all(isinstance(item, str) and item for item in value.values())):
        raise SourcePageError('invalid continuation')
    return value


class RecentChangesPageClient:
    def __init__(self, session, *, clock=lambda: datetime.now(timezone.utc), settle_seconds=120):
        if type(settle_seconds) is not int or settle_seconds < 1:
            raise ValueError('invalid settle delay')
        self.session, self.clock, self.settle_seconds = session, clock, settle_seconds

    def fetch(self, wiki, start, end, cursor):
        return self._fetch(wiki, start, end, cursor, include_page_ids=False)

    def fetch_with_page_ids(self, wiki, start, end, cursor):
        """Read page IDs for the isolated policy-2 adapter, not the legacy dispatcher."""
        return self._fetch(wiki, start, end, cursor, include_page_ids=True)

    def fetch_invalid_record(self, wiki, start, end, cursor, change):
        return self._fetch(wiki, start, end, cursor, include_page_ids=True, change=change)

    def _fetch(self, wiki, start, end, cursor, *, include_page_ids, change=None):
        try:
            now, start, end = _utc(self.clock()), _utc(start), _utc(end)
            if (wiki not in {'enwiki', 'viwiki'} or start >= end
                    or start <= now - timedelta(days=29) or end > now - timedelta(seconds=self.settle_seconds)):
                raise SourcePageError('interval is outside safe source bounds')
            previous = None
            if cursor is not None:
                previous = _continuation(json.loads(cursor, object_pairs_hook=_unique))
        except (TypeError, ValueError, OverflowError):
            raise SourcePageError('invalid source preflight', not_sent=True) from None
        first = start.replace(microsecond=0) + timedelta(seconds=bool(start.microsecond))
        last = end.replace(microsecond=0) - timedelta(seconds=not end.microsecond)
        if first > last:
            if previous is not None:
                raise SourcePageError('unexpected continuation for empty interval', not_sent=True)
            return {'cursor': None, 'complete': True, 'missing': 0, 'observations': []}
        params = {'action': 'query', 'list': 'recentchanges', 'format': 'json', 'formatversion': 2,
                  'rctype': 'edit|new', 'rcprop': 'ids|timestamp', 'rclimit': 'max', 'rcdir': 'newer',
                  'rcstart': first.isoformat().replace('+00:00', 'Z'),
                  'rcend': last.isoformat().replace('+00:00', 'Z'), 'maxlag': 5}
        if change is not None:
            params['rcprop'] += '|title'
        if previous is not None:
            params.update(previous)
        try:
            response = self.session.get(
                f'https://{wiki[:-4]}.wikipedia.org/w/api.php', params=params, timeout=30,
                headers={'User-Agent': 'WikiPulse/0.1 (https://github.com/Trong-eng/'
                         'WikiPulse-Full-Stack-Real-Time-Wikipedia-Trend-Analysis-and-Suspicious-Edit-Detection-Platform)'})
            response.raise_for_status()
            payload = response.json()
        except requests.HTTPError as exc:
            definitive = exc.response is not None and getattr(exc.response, 'status_code', None) == 429
            raise SourcePageError('source request failed', retry_delay(exc), definitive_retry=definitive) from None
        except requests.RequestException as exc:
            raise SourcePageError('source request failed', retry_delay(exc)) from None
        except ValueError:
            raise SourcePageError('source response is not valid JSON') from None
        if not isinstance(payload, dict) or 'error' in payload or 'warnings' in payload:
            delay = retry_delay(BridgeError('source error', getattr(response, 'headers', {}).get('Retry-After')))
            error = payload.get('error') if isinstance(payload, dict) else None
            definitive = isinstance(error, dict) and error.get('code') == 'maxlag' and 'warnings' not in payload
            raise SourcePageError('source returned error or warning', delay, definitive_retry=definitive)
        try:
            events = payload['query']['recentchanges']
            if not isinstance(events, list):
                raise ValueError('not a list')
            continuation = payload.get('continue')
            if continuation is not None:
                continuation = _continuation(continuation)
                if continuation == previous:
                    raise ValueError('unchanged continuation')
            rows, missing = [], 0
            matches = []
            for event in events:
                stamp = _utc(datetime.fromisoformat(event['timestamp'].replace('Z', '+00:00')))
                if not start <= stamp < end:
                    continue
                kind, revision = event['type'], event.get('revid')
                if kind not in {'edit', 'new'}:
                    raise ValueError('unexpected type')
                if change is not None:
                    if type(event.get('rcid')) is not int:
                        raise ValueError('invalid recent change ID')
                    if event['rcid'] != change['rcid']:
                        continue
                    from ingestion.collector.app.history_pg_invalid import title_hash

                    if (kind != change['kind'] or event.get('ns') != change['namespace']
                            or not isinstance(event.get('title'), str)
                            or title_hash(event['title']) != change['title_hash']):
                        continue
                if type(revision) is not int or not 0 < revision < 2**63:
                    missing += 1
                else:
                    if include_page_ids:
                        page_id = event.get('pageid')
                        if page_id is not None and (type(page_id) is not int or not 0 < page_id < 2**63):
                            raise ValueError('invalid page id')
                        rows.append((revision, stamp.timestamp(), kind, page_id))
                        if change is not None:
                            matches.append(rows[-1])
                    else:
                        rows.append((revision, stamp.timestamp(), kind))
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            raise SourcePageError('invalid source page') from None
        result = {'cursor': json.dumps(continuation, sort_keys=True, separators=(',', ':')) if continuation else None,
                  'complete': continuation is None, 'missing': missing, 'observations': rows}
        if change is not None:
            result['matches'] = matches
        return result
