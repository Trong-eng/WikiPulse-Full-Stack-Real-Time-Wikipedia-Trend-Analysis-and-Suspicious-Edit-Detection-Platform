"""Repair reported SSE gaps while a historical gap holds the frontier."""

import math
import time
from datetime import datetime, timezone

from psycopg.types.json import Jsonb

from ingestion.collector.app.history_pg_eks_shadow_repair import checkpoint_reaches_barrier
from ingestion.collector.app.history_pg_source import SourcePageError

COOLDOWN = 12


def retained_gap_tables(wiki):
    if wiki not in {'viwiki', 'enwiki'}:
        raise ValueError('unsupported retained-gap wiki')
    return f'{wiki}_retained_gap', f'{wiki}_gap_request'


def configure_retained_gap(db, *, live_start, wiki='viwiki'):
    """Keep the historical fence and record where eligible Ohio SSE gaps begin."""
    history, requests = retained_gap_tables(wiki)
    with db.transaction():
        tx, = db.execute('SELECT tx FROM state WHERE wiki=%s FOR UPDATE', (wiki,)).fetchone()
        if (not math.isfinite(live_start) or not tx < live_start
                or db.execute('SELECT frontier FROM reconciliation_fences WHERE wiki=%s',
                              (wiki,)).fetchone() != (tx,)):
            raise ValueError('invalid retained historical gap')
        db.execute(f'''CREATE TABLE IF NOT EXISTS {history} (
            wiki text PRIMARY KEY CHECK(wiki='{wiki}'), start_time double precision NOT NULL,
            end_time double precision NOT NULL, CHECK(start_time<end_time))''')
        db.execute(f'''CREATE TABLE IF NOT EXISTS {requests} (
            singleton boolean PRIMARY KEY CHECK(singleton),
            gap_start double precision NOT NULL, gap_end double precision NOT NULL,
            start_time double precision NOT NULL, end_time double precision NOT NULL,
            vector jsonb NOT NULL, next_request timestamptz NOT NULL DEFAULT '-infinity',
            CHECK(gap_start<=start_time AND start_time<end_time AND end_time<=gap_end))''')
        db.execute('''CREATE TABLE IF NOT EXISTS policy2_shadow_gap_resolutions (
            wiki text NOT NULL, start_time double precision NOT NULL, end_time double precision NOT NULL,
            resolved_until double precision NOT NULL, PRIMARY KEY(wiki,start_time),
            CHECK(start_time<end_time AND start_time<=resolved_until AND resolved_until<=end_time))''')
        db.execute(f'INSERT INTO {history} VALUES(%s,%s,%s) ON CONFLICT(wiki) DO NOTHING', (wiki, tx, live_start))
        if db.execute(f'SELECT start_time,end_time FROM {history} WHERE wiki=%s',
                      (wiki,)).fetchone() != (tx, live_start):
            raise ValueError('retained historical gap cannot change')


def _resume_vector(db, wiki, start, end):
    return db.execute('''SELECT r.vector,
          (r.source,r.instance,r.cluster,r.topic_id,r.topic)=
          (c.identity,k.instance_id,k.cluster_id,k.topic_id,k.topic_name)
        FROM policy2_sse_resumes r LEFT JOIN policy2_collector_source c USING(wiki)
        LEFT JOIN policy2_kafka_streams k USING(wiki)
        WHERE (r.wiki,r.start_time,r.end_time)=(%s,%s,%s)''', (wiki, start, end)).fetchone()


def _pick_gap(db, wiki, history, requests, *, auto_recovery):
    with db.transaction():
        db.execute('SELECT tx FROM state WHERE wiki=%s FOR UPDATE', (wiki,))
        lower = float('-inf')
        if auto_recovery:
            if db.execute("SELECT to_regclass('policy2_gap_recovery_config')").fetchone() == (None,):
                return 'waiting_for_gap_ack', None
            boundary = db.execute('SELECT extract(epoch FROM since)::double precision '
                                  'FROM policy2_gap_recovery_config WHERE wiki=%s', (wiki,)).fetchone()
            if not boundary:
                return 'waiting_for_gap_ack', None
            lower = boundary[0]
        job = db.execute(f'''SELECT gap_start,gap_end,start_time,end_time,vector,
            next_request<=clock_timestamp() FROM {requests} WHERE singleton''').fetchone()
        if job:
            if not db.execute(f'''SELECT 1 FROM policy2_observed_gaps g JOIN {history} h USING(wiki)
                WHERE g.wiki=%s AND g.start_time=%s AND g.end_time=%s AND g.start_time>=h.end_time
                  AND g.start_time>=%s AND g.cause IN ('sse_eof','sse_transport_error','collector_stopped')''',
                              (wiki, *job[:2], lower)).fetchone():
                return 'fenced', None
            proof = _resume_vector(db, wiki, *job[:2]) if auto_recovery else None
            if proof:
                if not proof[1] or proof[0] != job[4]:
                    return 'fenced', None
                return 'resumed', job[:-1]
            return ('ready' if job[-1] else 'cooldown'), job[:-1]
        gap = db.execute(f'''SELECT g.start_time,g.end_time,coalesce(x.resolved_until,g.start_time)
            FROM policy2_observed_gaps g JOIN {history} h USING(wiki)
            LEFT JOIN policy2_shadow_gap_resolutions x
              ON (x.wiki,x.start_time,x.end_time)=(g.wiki,g.start_time,g.end_time)
            WHERE g.wiki=%s AND g.start_time>=h.end_time AND g.start_time>=%s
              AND g.cause IN ('sse_eof','sse_transport_error','collector_stopped')
              AND g.start_time>extract(epoch FROM clock_timestamp()-interval '29 days')
              AND g.end_time<=extract(epoch FROM clock_timestamp()-interval '120 seconds')
              AND coalesce(x.resolved_until,g.start_time)<g.end_time
            ORDER BY g.start_time LIMIT 1''', (wiki, lower)).fetchone()
        if gap is None:
            return 'waiting_for_gap', None
        gap_start, gap_end, start = gap
        proof = _resume_vector(db, wiki, gap_start, gap_end) if auto_recovery else None
        if proof and not proof[1]:
            return 'fenced', None
        ack = proof or db.execute('''SELECT a.vector FROM policy2_collector_ack a
            WHERE wiki=%s AND status='observed' AND connected_at>=to_timestamp(%s)
              AND connected_at<=marker_at AND marker_at<=recorded_at
              AND recorded_at<=clock_timestamp()
              AND clock_timestamp()-recorded_at<=interval '120 seconds'
              AND clock_timestamp()-imported_at<=interval '120 seconds' ''', (wiki, gap_end)).fetchone()
        if not ack or not ack[0]:
            return 'waiting_for_gap_ack', None
        end = min(start + 300, gap_end)
        db.execute(f'INSERT INTO {requests}(singleton,gap_start,gap_end,start_time,end_time,vector) '
                   'VALUES(true,%s,%s,%s,%s,%s)', (gap_start, gap_end, start, end, Jsonb(ack[0])))
        return ('resumed' if proof else 'ready'), (gap_start, gap_end, start, end, ack[0])


def _defer(db, requests, seconds):
    db.execute(f"UPDATE {requests} SET next_request=clock_timestamp()+(%s*interval '1 second') "
               'WHERE singleton', (seconds,))


def _read_pages(db, client, wiki, requests, start, end):
    rows, seen, cursor = {}, set(), None
    first, last = (datetime.fromtimestamp(value, timezone.utc) for value in (start, end))
    for index in range(100):
        if index:
            time.sleep(COOLDOWN)
        # A stopped process can repeat only its current, uncommitted interval.
        _defer(db, requests, 45)
        page = client.fetch_with_page_ids(wiki, first, last, cursor)
        if page['missing']:
            raise SourcePageError('a source revision has no usable ID')
        for revision, stamp, kind, page_id in page['observations']:
            if not start <= stamp < end:
                raise SourcePageError('source revision is outside the gap')
            prior = rows.setdefault(revision, (stamp, kind, page_id))
            if prior != (stamp, kind, page_id):
                raise SourcePageError('source returned conflicting revisions')
        cursor = page['cursor']
        if page['complete'] and cursor is None:
            return rows
        if cursor is None or cursor in seen:
            raise SourcePageError('source cursor did not advance')
        seen.add(cursor)
    raise SourcePageError('source pagination limit reached')


def _merge(db, wiki, requests, job, rows):
    gap_start, gap_end, start, end, vector = job
    with db.transaction():
        frontier, = db.execute('SELECT tx FROM state WHERE wiki=%s FOR UPDATE', (wiki,)).fetchone()
        saved = db.execute(f'SELECT gap_start,gap_end,start_time,end_time,vector FROM {requests} '
                           'WHERE singleton FOR UPDATE').fetchone()
        if (saved != job or frontier > start or not checkpoint_reaches_barrier(db, wiki, vector)
                or not db.execute('SELECT 1 FROM policy2_observed_gaps WHERE wiki=%s '
                                  'AND start_time=%s AND end_time=%s', (wiki, gap_start, gap_end)).fetchone()):
            raise ValueError('gap proof changed before commit')
        merge_recentchanges_rows(db, wiki, rows)
        db.execute('''INSERT INTO policy2_shadow_gap_resolutions VALUES(%s,%s,%s,%s)
            ON CONFLICT(wiki,start_time) DO UPDATE SET resolved_until=excluded.resolved_until''',
                   (wiki, gap_start, gap_end, end))
        db.execute('UPDATE state SET generation=generation+1 WHERE wiki=%s', (wiki,))
        db.execute(f'DELETE FROM {requests} WHERE singleton')


def merge_recentchanges_rows(db, wiki, rows):
    """Merge under the same state lock used by the Kafka writer."""
    for revision, (stamp, kind, page_id) in rows.items():
        known = db.execute('''SELECT r.event_time,r.page_id,k.event_type FROM revisions r
              LEFT JOIN policy2_kafka_types k USING(wiki,revision_id)
              WHERE r.wiki=%s AND r.revision_id=%s''', (wiki, revision)).fetchone()
        if known and (known[0] != stamp or (known[1] is not None and page_id is not None and known[1] != page_id)
                      or (known[2] is not None and known[2] != kind)):
            raise ValueError('RecentChanges conflicts with canonical revision')
        if known:
            db.execute('UPDATE revisions SET sources=sources|2,page_id=coalesce(page_id,%s) '
                       'WHERE wiki=%s AND revision_id=%s', (page_id, wiki, revision))
        else:
            db.execute('INSERT INTO revisions VALUES(%s,%s,%s,%s,2)', (wiki, revision, stamp, page_id))
            db.execute('INSERT INTO minutes VALUES(%s,%s,1) ON CONFLICT(wiki,minute) '
                       'DO UPDATE SET count=minutes.count+1', (wiki, math.floor(stamp / 60) * 60))
        db.execute('INSERT INTO policy2_kafka_types VALUES(%s,%s,%s) ON CONFLICT DO NOTHING', (wiki, revision, kind))


def repair_once(db, client, *, wiki='viwiki', auto_recovery=False, paused=False):
    if paused:
        return 'paused'
    history, requests = retained_gap_tables(wiki)
    if any(db.execute(f'SELECT 1 FROM {table} WHERE wiki=%s LIMIT 1', (wiki,)).fetchone()
           for table in ('conflicts', 'policy2_issues', 'policy2_legacy_evidence')):
        return 'fenced'
    status, job = _pick_gap(db, wiki, history, requests, auto_recovery=auto_recovery)
    if status not in {'ready', 'resumed'}:
        return status
    if not checkpoint_reaches_barrier(db, wiki, job[4]):
        return 'backlog'
    if status == 'resumed':
        _merge(db, wiki, requests, job, {})
        return 'gap_resumed'
    try:
        rows = _read_pages(db, client, wiki, requests, job[2], job[3])
    except SourcePageError as exc:
        _defer(db, requests, max(60, exc.retry_after or 0))
        return 'source_error'
    _merge(db, wiki, requests, job, rows)
    return 'gap_committed'
