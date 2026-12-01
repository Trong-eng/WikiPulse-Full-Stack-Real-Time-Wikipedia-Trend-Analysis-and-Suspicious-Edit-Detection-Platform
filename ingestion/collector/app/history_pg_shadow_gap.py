"""Merge a completed gap batch into an isolated shadow store; never advance T_x."""

import hashlib
import json
import math
import re

from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator


def merge_shadow_gap(db, wiki, *, allow_fixture=False):
    """Atomically merge staged revisions while retaining the gap fence.

    The caller's database credentials and source receipts are not authenticated
    by this prototype. This method must not be used for a production cutover.
    """
    if not db.autocommit or wiki not in {'enwiki', 'viwiki'} or type(allow_fixture) is not bool:
        raise ValueError('invalid shadow gap configuration')
    with db.transaction():
        schema = db.execute('SELECT current_schema()').fetchone()[0]
        if not isinstance(schema, str) or not re.fullmatch(r'wp_shadow_[a-z0-9_]{1,53}', schema):
            raise ValueError('shadow schema required')
        MonotonicCoordinator(db).initialize()
        state = db.execute('SELECT tx,coverage_epoch FROM state WHERE wiki=%s FOR UPDATE', (wiki,)).fetchone()
        fence = db.execute('''SELECT frontier,query_start,query_end,batch_id FROM reconciliation_fences
                              WHERE wiki=%s FOR UPDATE''', (wiki,)).fetchone()
        if (not state or not fence or fence[0] != state[0] or fence[1] < state[0]
                or fence[1] >= fence[2] or not fence[3]):
            raise ValueError('gap fence unavailable')
        if not db.execute('''SELECT 1 FROM policy2_observed_gaps WHERE wiki=%s
                             AND start_time<=%s AND end_time>=%s''', (wiki, fence[1], fence[2])).fetchone():
            raise ValueError('gap observation unavailable')
        if any(db.execute(f'SELECT 1 FROM {table} WHERE wiki=%s LIMIT 1', (wiki,)).fetchone()
               for table in ('conflicts', 'policy2_issues', 'policy2_legacy_evidence')):
            raise ValueError('unresolved conflict or issue')
        batch = db.execute('''SELECT status FROM egress_batches WHERE wiki=%s AND coverage_epoch=%s
                              AND batch_id=%s FOR UPDATE''', (wiki, state[1], fence[3])).fetchone()
        accepted = {'closed', 'closed_fixture'} if allow_fixture else {'closed'}
        if not batch or batch[0] not in accepted:
            raise ValueError('batch is not closed')
        kind = 'fixture' if batch[0] == 'closed_fixture' else 'recentchanges'
        jobs = db.execute('''SELECT id,start_time,end_time,query_start,status,cursor FROM backfill_jobs
                             WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s ORDER BY start_time,id FOR UPDATE''',
                          (wiki, state[1], fence[3])).fetchall()
        position = fence[1]
        receipt_chains = []
        for job, start, end, query_start, status, cursor in jobs:
            if start != position or query_start != start or end <= start or end > fence[2] or status != 'complete' or cursor is not None:
                raise ValueError('batch jobs incomplete')
            receipts = db.execute('''SELECT cursor_in,cursor_out,complete,source_kind FROM egress_page_receipts
                WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s AND job_id=%s ORDER BY sequence''',
                                  (wiki, state[1], fence[3], job)).fetchall()
            expected, seen = None, set()
            for index, (cursor_in, cursor_out, complete, source_kind) in enumerate(receipts):
                if (cursor_in != expected or source_kind != kind or complete != (index == len(receipts)-1)
                        or (not complete and cursor_out is None) or (cursor_out is not None and cursor_out in seen)):
                    raise ValueError('batch receipts incomplete')
                if cursor_out is not None:
                    seen.add(cursor_out)
                expected = cursor_out
            if not receipts or expected is not None:
                raise ValueError('batch receipts incomplete')
            receipt_chains.append((job, receipts))
            position = end
        if not jobs or position != fence[2]:
            raise ValueError('batch jobs incomplete')
        ids = [row[0] for row in jobs]
        if (db.execute('SELECT 1 FROM backfill_conflicts WHERE job_id=ANY(%s) LIMIT 1', (ids,)).fetchone()
                or db.execute('SELECT 1 FROM policy2_backfill_page_conflicts WHERE job_id=ANY(%s) LIMIT 1', (ids,)).fetchone()):
            raise ValueError('source conflict')
        staged = db.execute('''SELECT o.revision_id,o.event_time,o.event_type,p.page_id,j.start_time,j.end_time,
                                      p.revision_id IS NOT NULL
            FROM backfill_observations o JOIN backfill_jobs j ON j.id=o.job_id
            LEFT JOIN policy2_backfill_page_ids p ON p.job_id=o.job_id AND p.revision_id=o.revision_id
            WHERE o.job_id=ANY(%s) ORDER BY o.revision_id,o.job_id''', (ids,)).fetchall()
        values = {}
        for rid, stamp, event_type, page, start, end, has_page_row in staged:
            if (not has_page_row or not math.isfinite(stamp) or not start <= stamp < end or event_type not in {'edit', 'new'}
                    or rid <= 0 or (page is not None and page <= 0)):
                raise ValueError('invalid staged revision')
            item = (stamp, event_type, page)
            if rid in values and values[rid] != item:
                raise ValueError('source conflict')
            values[rid] = item
        evidence = json.dumps([wiki, state[1], fence[1:], kind, jobs, receipt_chains, staged],
                              separators=(',', ':'), allow_nan=False).encode()
        digest = hashlib.sha256(evidence).hexdigest()
        db.execute('''CREATE TABLE IF NOT EXISTS policy2_shadow_gap_merges (
            wiki TEXT NOT NULL,coverage_epoch BIGINT NOT NULL,batch_id TEXT NOT NULL,digest TEXT NOT NULL,
            PRIMARY KEY(wiki,coverage_epoch,batch_id))''')
        previous = db.execute('SELECT digest FROM policy2_shadow_gap_merges WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s',
                              (wiki, state[1], fence[3])).fetchone()
        if previous:
            if previous[0] != digest:
                raise ValueError('merged batch evidence changed')
            return 0
        inserted = 0
        for rid, (stamp, event_type, page) in values.items():
            old = db.execute('SELECT event_time,page_id,sources FROM revisions WHERE wiki=%s AND revision_id=%s',
                             (wiki, rid)).fetchone()
            old_kind = db.execute('SELECT event_type FROM policy2_kafka_types WHERE wiki=%s AND revision_id=%s',
                                  (wiki, rid)).fetchone()
            if (old and (old[0] != stamp or old[1] is not None and page is not None and old[1] != page
                         or old[2] & 4 and old_kind is None)
                    or old_kind and old_kind[0] != event_type):
                raise ValueError('canonical conflict')
            if old is None:
                db.execute('INSERT INTO revisions VALUES(%s,%s,%s,%s,2)', (wiki, rid, stamp, page))
                db.execute('''INSERT INTO minutes VALUES(%s,%s,1)
                    ON CONFLICT(wiki,minute) DO UPDATE SET count=minutes.count+1''',
                           (wiki, math.floor(stamp / 60) * 60))
                inserted += 1
            else:
                db.execute('UPDATE revisions SET sources=sources|2,page_id=coalesce(page_id,%s) WHERE wiki=%s AND revision_id=%s',
                           (page, wiki, rid))
            db.execute('INSERT INTO policy2_kafka_types VALUES(%s,%s,%s) ON CONFLICT DO NOTHING', (wiki, rid, event_type))
        db.execute('INSERT INTO policy2_shadow_gap_merges VALUES(%s,%s,%s,%s)', (wiki, state[1], fence[3], digest))
        db.execute('UPDATE state SET generation=generation+1 WHERE wiki=%s', (wiki,))
        return inserted


def _barrier(db, wiki):
    """Persist a fixed ACK boundary before waiting for Kafka; never move T_x."""
    from psycopg.types.json import Jsonb

    with db.transaction():
        schema = db.execute('SELECT current_schema()').fetchone()[0]
        if not isinstance(schema, str) or not re.fullmatch(r'wp_shadow_[a-z0-9_]{1,53}', schema):
            raise ValueError('shadow schema required')
        MonotonicCoordinator(db).initialize()
        state = db.execute('SELECT tx FROM state WHERE wiki=%s FOR UPDATE', (wiki,)).fetchone()
        fence = db.execute('''SELECT frontier,query_start,query_end,batch_id FROM reconciliation_fences
                              WHERE wiki=%s FOR UPDATE''', (wiki,)).fetchone()
        if (not state or not fence or fence[0] != state[0] or fence[1] != state[0]
                or not state[0] < fence[2] <= state[0] + 300 or not fence[3]):
            raise ValueError('gap batch must begin at T_x and span at most five minutes')
        gaps = db.execute('''SELECT start_time,end_time,cause FROM policy2_observed_gaps
            WHERE wiki=%s AND start_time<%s AND end_time>%s ORDER BY start_time FOR UPDATE''',
                          (wiki, fence[2], state[0])).fetchall()
        if len(gaps) != 1 or not gaps[0][0] <= state[0] < fence[2] <= gaps[0][1]:
            raise ValueError('gap evidence is missing or overlaps')
        source = db.execute('SELECT identity FROM policy2_collector_source WHERE wiki=%s', (wiki,)).fetchone()
        stream = db.execute('''SELECT instance_id,cluster_id,topic_id,topic_name FROM policy2_kafka_streams
                               WHERE wiki=%s''', (wiki,)).fetchone()
        if not source or not stream:
            raise ValueError('ACK source identity unavailable')
        existing = db.execute('''SELECT frontier,gap_end,observation_start,observation_end,cause,
                                      source,instance,cluster,topic_id,topic,vector
            FROM policy2_shadow_gap_barriers WHERE wiki=%s AND batch_id=%s FOR UPDATE''',
                              (wiki, fence[3])).fetchone()
        if existing:
            if existing[:10] != (state[0], fence[2], *gaps[0], source[0], *stream):
                raise ValueError('ACK barrier identity changed')
            return existing[10]
        ack = db.execute('''SELECT a.epoch,a.vector FROM policy2_collector_ack a
            WHERE a.wiki=%s AND a.status='observed' AND a.epoch IS NOT NULL
              AND a.connected_at>=to_timestamp(%s) AND a.connected_at<=a.marker_at
              AND a.marker_at<=a.recorded_at AND a.recorded_at<=clock_timestamp()
              AND clock_timestamp()-a.recorded_at<=interval '120 seconds'
              AND a.imported_at<=clock_timestamp() AND clock_timestamp()-a.imported_at<=interval '120 seconds'
              AND EXISTS (SELECT 1 FROM policy2_collector_ack_epochs e WHERE e.wiki=a.wiki
                  AND e.epoch=a.epoch AND NOT e.closed AND
                  (e.connected_at,e.marker_at,e.recorded_at,e.vector)=(a.connected_at,a.marker_at,a.recorded_at,a.vector))''',
                         (wiki, gaps[0][1])).fetchone()
        checkpoints = dict(db.execute('SELECT partition,next_offset FROM policy2_kafka_checkpoints WHERE wiki=%s',
                                      (wiki,)).fetchall())
        if (not ack or type(ack[1]) is not dict or not ack[1]
                or any(type(key) is not str or not key.isascii() or not key.isdecimal() or str(int(key)) != key
                       or int(key) >= 2**31 or type(offset) is not int or not 0 <= offset < 2**63
                       for key, offset in ack[1].items())
                or {int(key) for key in ack[1]} != set(checkpoints)):
            raise ValueError('ACK barrier unavailable')
        db.execute('''INSERT INTO policy2_shadow_gap_barriers VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
                   (wiki, fence[3], state[0], fence[2], *gaps[0], source[0], *stream, ack[0], Jsonb(ack[1])))
        return ack[1]


def commit_shadow_gap(db, wiki, *, allow_fixture=False):
    """Commit at most five minutes of a closed, merged gap in a disposable schema.

    This shadow-only path relies on the trusted lab database owner and does not
    authenticate the source or authorize use on production canonical data.
    """
    from psycopg import sql

    if not db.autocommit or wiki not in {'enwiki', 'viwiki'} or type(allow_fixture) is not bool:
        raise ValueError('invalid shadow gap configuration')
    _barrier(db, wiki)
    with db.transaction():
        schema = db.execute('SELECT current_schema()').fetchone()[0]
        if not isinstance(schema, str) or not re.fullmatch(r'wp_shadow_[a-z0-9_]{1,53}', schema):
            raise ValueError('shadow schema required')
        MonotonicCoordinator(db).initialize()
        state = db.execute('SELECT tx FROM state WHERE wiki=%s FOR UPDATE', (wiki,)).fetchone()
        fence = db.execute('''SELECT frontier,query_start,query_end FROM reconciliation_fences
                              WHERE wiki=%s FOR UPDATE''', (wiki,)).fetchone()
        if (not state or not fence or fence[0] != state[0] or fence[1] != state[0]
                or not state[0] < fence[2] <= state[0] + 300
                or fence[2] > db.execute('SELECT extract(epoch FROM clock_timestamp())').fetchone()[0]):
            raise ValueError('gap batch must begin at T_x and span at most five minutes')
        pinned = db.execute('''SELECT b.vector FROM policy2_shadow_gap_barriers b
            JOIN reconciliation_fences f ON f.wiki=b.wiki AND f.batch_id=b.batch_id
            JOIN policy2_collector_source s ON s.wiki=b.wiki AND s.identity=b.source
            JOIN policy2_kafka_streams k ON k.wiki=b.wiki AND
              (k.instance_id,k.cluster_id,k.topic_id,k.topic_name)=(b.instance,b.cluster,b.topic_id,b.topic)
            JOIN policy2_observed_gaps g ON g.wiki=b.wiki AND
              (g.start_time,g.end_time,g.cause)=(b.observation_start,b.observation_end,b.cause)
            WHERE b.wiki=%s AND b.frontier=%s AND b.gap_end=%s''', (wiki, state[0], fence[2])).fetchone()
        checkpoints = dict(db.execute('SELECT partition,next_offset FROM policy2_kafka_checkpoints WHERE wiki=%s',
                                      (wiki,)).fetchall())
        if not pinned or type(pinned[0]) is not dict or {int(key) for key in pinned[0]} != set(checkpoints):
            raise ValueError('ACK barrier unavailable')
        if any(checkpoints[int(key)] < offset for key, offset in pinned[0].items()):
            raise ValueError('Kafka backlog before ACK barrier')
        gaps = db.execute('''SELECT start_time,end_time FROM policy2_observed_gaps
            WHERE wiki=%s AND start_time<%s AND end_time>%s ORDER BY start_time FOR UPDATE''',
                          (wiki, fence[2], state[0])).fetchall()
        if len(gaps) != 1 or not gaps[0][0] <= state[0] < fence[2] <= gaps[0][1]:
            raise ValueError('gap evidence is missing or overlaps')
        prior = db.execute('''SELECT end_time,resolved_until FROM policy2_shadow_gap_resolutions
                              WHERE wiki=%s AND start_time=%s FOR UPDATE''', (wiki, gaps[0][0])).fetchone()
        if (prior is None and gaps[0][0] != state[0]) or (prior is not None and prior != (gaps[0][1], state[0])):
            raise ValueError('gap resolution is not contiguous')
        merge_shadow_gap(db, wiki, allow_fixture=allow_fixture)
        role = db.execute('SELECT role_name FROM policy2_shadow_advancer WHERE singleton=true').fetchone()
        if not role or not re.fullmatch(r'wp_tx_[0-9a-f]{32}', role[0]):
            raise ValueError('shadow advancer unavailable')
        db.execute(sql.SQL('SET LOCAL ROLE {}').format(sql.Identifier(role[0])))
        db.execute('UPDATE state SET tx=%s,generation=generation+1 WHERE wiki=%s', (fence[2], wiki))
        db.execute('''INSERT INTO policy2_shadow_gap_resolutions VALUES(%s,%s,%s,%s)
            ON CONFLICT(wiki,start_time) DO UPDATE SET resolved_until=excluded.resolved_until''',
                   (wiki, gaps[0][0], gaps[0][1], fence[2]))
        db.execute('DELETE FROM reconciliation_fences WHERE wiki=%s', (wiki,))
        db.execute('RESET ROLE')
        MonotonicCoordinator(db).initialize()
        return fence[2]
