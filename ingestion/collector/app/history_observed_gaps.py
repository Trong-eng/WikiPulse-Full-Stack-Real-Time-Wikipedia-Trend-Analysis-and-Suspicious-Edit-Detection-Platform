"""Persist observed SSE interruptions without changing the continuity frontier."""
from datetime import datetime, timezone

from ingestion.collector.app.history_continuity import ContinuityStore


def record_observed_gaps(store, wiki, snapshot, *, observed_at=None):
    if (not isinstance(store, ContinuityStore) or store.readonly or wiki not in {'enwiki', 'viwiki'}
            or type(snapshot) is not dict or set(snapshot) != {'gaps', 'source_proven'}
            or snapshot['source_proven'] is not False or type(snapshot['gaps']) is not list
            or len(snapshot['gaps']) > 100_000):
        raise ValueError('invalid observed gap snapshot')

    def stamp(value):
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError('invalid observation timestamp')
        return parsed.timestamp()

    if observed_at is None:
        observed_at = datetime.now(timezone.utc)
    if (not isinstance(observed_at, datetime) or observed_at.tzinfo is None
            or observed_at.utcoffset() != timezone.utc.utcoffset(None)):
        raise ValueError('invalid observation time')
    observed_seconds = observed_at.timestamp()

    intervals = []
    try:
        for item in snapshot['gaps']:
            if (type(item) is not dict or set(item) != {'cause', 'start', 'end'}
                    or item['cause'] not in {'sse_eof', 'sse_transport_error', 'collector_stopped'}):
                raise ValueError('invalid observation')
            start = stamp(item['start'])
            end = stamp(item['end']) if item['end'] is not None else None
            if (end is not None and end <= start) or (intervals and
                    (intervals[-1][1] is None or start < intervals[-1][1])):
                raise ValueError('invalid observation bounds')
            intervals.append((start, end, item['cause']))
    except (AttributeError, TypeError, OverflowError):
        raise ValueError('invalid observed gap snapshot') from None

    changed = 0
    with store._transaction():
        store._state(wiki)
        store.db.execute('CREATE TABLE IF NOT EXISTS policy2_observed_sse_gaps '
                         '(wiki TEXT NOT NULL, start REAL NOT NULL, end REAL, cause TEXT NOT NULL, '
                         'PRIMARY KEY(wiki,start)) WITHOUT ROWID')
        store.db.execute('CREATE TABLE IF NOT EXISTS policy2_observed_sse_sync '
                         '(wiki TEXT PRIMARY KEY, observed_at REAL NOT NULL)')
        last = store.db.execute('SELECT observed_at FROM policy2_observed_sse_sync WHERE wiki=?',
                                (wiki,)).fetchone()
        if last is not None and last[0] > observed_seconds:
            raise ValueError('observation clock moved backwards')
        existing = {row[0] for row in store.db.execute(
            'SELECT start FROM policy2_observed_sse_gaps WHERE wiki=?', (wiki,))}
        if not existing.issubset({start for start, _, _ in intervals}):
            raise ValueError('recorded SSE observations disappeared')
        for start, end, cause in intervals:
            old = store.db.execute('SELECT end,cause FROM policy2_observed_sse_gaps WHERE wiki=? AND start=?',
                                   (wiki, start)).fetchone()
            if old is None:
                store.db.execute('INSERT INTO policy2_observed_sse_gaps VALUES(?,?,?,?)', (wiki, start, end, cause))
                changed += 1
            elif old[1] != cause or (old[0] is not None and old[0] != end):
                raise ValueError('recorded SSE gap changed')
            elif old[0] is None and end is not None:
                store.db.execute('UPDATE policy2_observed_sse_gaps SET end=? WHERE wiki=? AND start=?',
                                 (end, wiki, start))
                changed += 1
        if changed:
            store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', (wiki,))
        store.db.execute('INSERT INTO policy2_observed_sse_sync VALUES(?,?) '
                         'ON CONFLICT(wiki) DO UPDATE SET observed_at=excluded.observed_at',
                         (wiki, observed_seconds))
    return changed
