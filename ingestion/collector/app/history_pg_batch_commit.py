"""Inspect a PostgreSQL batch while publication remains deliberately disabled.

This is not a canonical committer. A completed job does not prove that a stale
egress process has stopped issuing requests; advancing T_x requires a durable
dispatcher/quiescence protocol that is not implemented yet.
"""

import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone


class UnsafeBatch(ValueError):
    """Canonical publication cannot be proven safe."""


@dataclass(frozen=True)
class BatchInspection:
    ready: bool
    reason: str


@dataclass(frozen=True)
class LiveAdvanceProposal:
    status: str
    target: datetime | None = None
    commit_allowed: bool = field(default=False, init=False)


def assess_live_advance(*, tx, now, ack, checkpoints, gaps, gaps_complete, blocked, fence):
    """Calculate a candidate boundary only; caller-supplied evidence is not proof."""
    def unknown():
        return LiveAdvanceProposal('unknown')

    def utc(value):
        if (not isinstance(value, datetime) or value.tzinfo is None
                or value.utcoffset() != timedelta(0)):
            raise ValueError('UTC timestamp required')
        return value.astimezone(timezone.utc)

    try:
        tx, now = utc(tx), utc(now)
        if (now < tx or gaps_complete is not True or blocked is not False
                or type(ack) is not dict or ack.get('status') != 'observed'
                or not isinstance(ack.get('epoch'), str)
                or not re.fullmatch(r'[0-9a-f]{32}', ack['epoch'])
                or type(checkpoints) is not dict or not checkpoints or type(gaps) is not list):
            return unknown()
        connected, marker, recorded = (utc(ack[key]) for key in ('connected_at', 'marker_at', 'recorded_at'))
        vector = ack['vector']
        if (connected > tx or connected > marker or marker > recorded or recorded > now
                or now - recorded > timedelta(seconds=120) or type(vector) is not dict or not vector
                or any(type(p) is not int or not 0 <= p < 2**31 or type(v) is not int
                       or not 0 <= v < 2**63 for p, v in checkpoints.items())
                or any(type(p) is not str or not p.isascii() or not p.isdecimal() or str(int(p)) != p
                       or int(p) >= 2**31 or type(v) is not int or not 0 <= v < 2**63
                       for p, v in vector.items())
                or {int(p) for p in vector} != set(checkpoints)):
            return unknown()
        if any(checkpoints[int(part)] < offset for part, offset in vector.items()):
            return LiveAdvanceProposal('backlog')
        intervals = []
        for pair in gaps:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                return unknown()
            start, end = utc(pair[0]), utc(pair[1]) if pair[1] is not None else None
            if end is not None and start >= end:
                return unknown()
            intervals.append((start, end))
        if fence is not None:
            if not isinstance(fence, (tuple, list)) or len(fence) != 3:
                return unknown()
            frontier, start, end = map(utc, fence)
            if (frontier != tx or start < tx or start >= end
                    or not any(gap_start <= start and gap_end is not None and gap_end >= end
                               for gap_start, gap_end in intervals)):
                return unknown()
        future_starts = []
        for start, end in intervals:
            if end is not None and end <= tx:
                continue
            if start <= tx:
                return LiveAdvanceProposal('gap')
            future_starts.append(start)
        target = min(marker, now, tx + timedelta(minutes=5), *future_starts)
        if target <= tx:
            return LiveAdvanceProposal('wait')
        return LiveAdvanceProposal('ready', target)
    except (KeyError, TypeError, ValueError, OverflowError):
        return unknown()


def inspect_live_advance(db, wiki, source_identity, kafka_identity):
    """Read one coherent policy-2 snapshot; never grant permission to advance T_x."""
    from ingestion.collector.app.history_pg_monotonic import GUARD_BODY

    unknown = LiveAdvanceProposal('unknown')
    if (not db.autocommit or wiki not in {'enwiki', 'viwiki'}
            or not isinstance(source_identity, str) or not re.fullmatch(r'[0-9a-f]{64}', source_identity)
            or not isinstance(kafka_identity, tuple) or len(kafka_identity) != 4):
        raise ValueError('invalid live inspection configuration')
    with db.transaction():
        db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        schema, now = db.execute('SELECT current_schema(),clock_timestamp()').fetchone()
        if not schema or schema in {'public', 'pg_catalog', 'information_schema'}:
            return unknown
        required = ('continuity_schema_meta', 'state', 'policy2_collector_source', 'policy2_collector_ack',
                    'policy2_collector_ack_epochs',
                    'policy2_collector_open_gap', 'policy2_kafka_streams', 'policy2_kafka_checkpoints',
                    'policy2_observed_gaps', 'reconciliation_fences', 'conflicts', 'policy2_issues',
                    'policy2_legacy_evidence')
        present = db.execute('SELECT to_regclass(name) FROM unnest(%s::text[]) AS name', (list(required),)).fetchall()
        if any(row[0] is None for row in present):
            return unknown
        identity = db.execute('SELECT application,schema_version FROM continuity_schema_meta WHERE singleton=true').fetchone()
        guard = db.execute('''SELECT t.tgenabled,t.tgtype,p.proname,p.prosrc FROM pg_trigger t
            JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace
            JOIN pg_proc p ON p.oid=t.tgfoid WHERE n.nspname=current_schema() AND c.relname='state'
            AND p.pronamespace=n.oid AND t.tgname='policy2_state_guard' AND NOT t.tgisinternal''').fetchone()
        guard_ok = guard == ('O', 27, 'policy2_guard_state', GUARD_BODY)
        if not guard_ok:
            from ingestion.collector.app.history_pg_shadow_advance import shadow_guard_is_valid
            guard_ok = shadow_guard_is_valid(db, schema, guard)
        if identity != ('wikipulse-continuity', 3) or not guard_ok:
            return unknown
        state = db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone()
        source = db.execute('SELECT identity FROM policy2_collector_source WHERE wiki=%s', (wiki,)).fetchone()
        stream = db.execute('''SELECT instance_id,cluster_id,topic_id,topic_name FROM policy2_kafka_streams
            WHERE wiki=%s''', (wiki,)).fetchone()
        row = db.execute('''SELECT status,epoch,connected_at,marker_at,recorded_at,vector,imported_at
            FROM policy2_collector_ack WHERE wiki=%s''', (wiki,)).fetchone()
        if not state or source != (source_identity,) or stream != kafka_identity or not row or row[0] != 'observed':
            return unknown
        from psycopg.types.json import Jsonb

        if not db.execute('''SELECT 1 FROM policy2_collector_ack_epochs e
            WHERE e.wiki=%s AND e.epoch=%s AND NOT e.closed
              AND (e.connected_at,e.marker_at,e.recorded_at,e.vector)=(%s,%s,%s,%s)''',
                          (wiki, row[1], row[2], row[3], row[4], Jsonb(row[5]))).fetchone():
            return unknown
        if row[6] > now or now - row[6] > timedelta(seconds=120):
            return unknown
        blocked = any(db.execute(f'SELECT 1 FROM {table} WHERE wiki=%s LIMIT 1', (wiki,)).fetchone()
                      for table in ('conflicts', 'policy2_issues', 'policy2_legacy_evidence'))
        try:
            tx = datetime.fromtimestamp(state[0], timezone.utc)
            checkpoint = dict(db.execute('SELECT partition,next_offset FROM policy2_kafka_checkpoints WHERE wiki=%s',
                                         (wiki,)).fetchall())
            gaps = [(datetime.fromtimestamp(start, timezone.utc), datetime.fromtimestamp(end, timezone.utc))
                    for start, end in db.execute('SELECT start_time,end_time FROM policy2_observed_gaps WHERE wiki=%s',
                                                 (wiki,)).fetchall()]
            open_gap = db.execute('SELECT start_time FROM policy2_collector_open_gap WHERE wiki=%s',
                                  (wiki,)).fetchone()
            if open_gap:
                gaps.append((datetime.fromtimestamp(open_gap[0], timezone.utc), None))
            fence_row = db.execute('''SELECT frontier,query_start,query_end FROM reconciliation_fences
                WHERE wiki=%s''', (wiki,)).fetchone()
            fence = tuple(datetime.fromtimestamp(value, timezone.utc) for value in fence_row) if fence_row else None
        except (TypeError, ValueError, OverflowError, OSError):
            return unknown
        ack = dict(zip(('status', 'epoch', 'connected_at', 'marker_at', 'recorded_at', 'vector'), row[:6], strict=True))
        return assess_live_advance(tx=tx, now=now, ack=ack, checkpoints=checkpoint, gaps=gaps,
                                   gaps_complete=True, blocked=bool(blocked), fence=fence)


class BatchCommitter:
    """Read-only preflight; the public commit operation always fails closed."""

    def __init__(self, db):
        if not db.autocommit:
            raise ValueError("preflight requires an autocommit connection")
        self.db = db

    def inspect(self, wiki):
        if wiki not in {"enwiki", "viwiki"}:
            raise ValueError("unsupported wiki")
        with self.db.transaction():
            self.db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            row = self.db.execute("""SELECT s.tx,s.coverage_epoch,f.frontier,f.query_start,f.query_end,s.scope_start,f.batch_id
                FROM state s LEFT JOIN reconciliation_fences f ON f.wiki=s.wiki WHERE s.wiki=%s""",
                                  (wiki,)).fetchone()
            if not row or row[2] is None or row[0] != row[2] or row[3] > row[0] or row[4] <= row[0]:
                return BatchInspection(False, "invalid_fence")
            tx, epoch, _, floor, end, scope, batch_id = row
            if batch_id is None:
                return BatchInspection(False, "invalid_fence")
            if self.db.execute("SELECT 1 FROM conflicts WHERE wiki=%s LIMIT 1", (wiki,)).fetchone():
                return BatchInspection(False, "canonical_conflict")
            jobs = self.db.execute("""SELECT id,start_time,end_time,query_start,status,cursor
                FROM backfill_jobs WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s
                ORDER BY start_time,id""", (wiki, epoch, batch_id)).fetchall()
            if not jobs or len(jobs) > 3:
                return BatchInspection(False, "invalid_jobs")
            position = tx
            for _, start, stop, query_start, status, cursor in jobs:
                if (start != position or stop <= start or stop > end or query_start > max(scope, start-300)
                        or query_start < floor):
                    return BatchInspection(False, "invalid_jobs")
                if status != "complete" or cursor is not None:
                    return BatchInspection(False, "incomplete_jobs")
                position = stop
            if position != end:
                return BatchInspection(False, "invalid_jobs")
            ids = [job[0] for job in jobs]
            if self.db.execute("SELECT 1 FROM backfill_conflicts WHERE job_id=ANY(%s) LIMIT 1", (ids,)).fetchone():
                return BatchInspection(False, "source_conflict")
            if self.db.execute("""SELECT 1 FROM backfill_observations WHERE job_id=ANY(%s)
                GROUP BY revision_id HAVING count(DISTINCT (event_time,event_type))>1 LIMIT 1""",
                               (ids,)).fetchone():
                return BatchInspection(False, "source_conflict")
            if self.db.execute("""SELECT 1 FROM backfill_observations o JOIN revisions r
                ON r.wiki=%s AND r.revision_id=o.revision_id
                WHERE o.job_id=ANY(%s) AND o.event_time<>r.event_time LIMIT 1""", (wiki, ids)).fetchone():
                return BatchInspection(False, "canonical_conflict")
            if self.db.execute("""SELECT 1 FROM backfill_observations o LEFT JOIN revisions r
                ON r.wiki=%s AND r.revision_id=o.revision_id WHERE o.job_id=ANY(%s)
                AND o.event_time<%s AND r.revision_id IS NULL LIMIT 1""", (wiki, ids, tx)).fetchone():
                return BatchInspection(False, "requires_rewind")
            # The canonical schema does not preserve SSE event_type. Matching
            # timestamps do not prove that the RC and SSE types agree.
            if self.db.execute("""SELECT 1 FROM backfill_observations o JOIN revisions r
                ON r.wiki=%s AND r.revision_id=o.revision_id
                WHERE o.job_id=ANY(%s) AND (r.sources & 4) <> 0 LIMIT 1""", (wiki, ids)).fetchone():
                return BatchInspection(False, "event_type_unverified")
            tables = self.db.execute("SELECT to_regclass('egress_batches'),to_regclass('egress_page_receipts')").fetchone()
            if not all(tables):
                return BatchInspection(False, "missing_egress")
            batch = self.db.execute("SELECT status FROM egress_batches WHERE wiki=%s AND coverage_epoch=%s AND batch_id=%s",
                                    (wiki, epoch, batch_id)).fetchone()
            if not batch:
                return BatchInspection(False, "missing_egress")
            if batch[0] != "closed":
                return BatchInspection(False, "invalid_egress")
            receipts = self.db.execute("""SELECT wiki,coverage_epoch,batch_id,job_id,cursor_in,cursor_out,complete,source_kind
                FROM egress_page_receipts WHERE job_id=ANY(%s) OR (wiki=%s AND coverage_epoch=%s AND batch_id=%s)
                ORDER BY sequence""", (ids, wiki, epoch, batch_id)).fetchall()
            chains = {job_id: [] for job_id in ids}
            for receipt_wiki, receipt_epoch, receipt_batch, job_id, cursor_in, cursor_out, complete, kind in receipts:
                if (receipt_wiki, receipt_epoch, receipt_batch) != (wiki, epoch, batch_id) or job_id not in chains or kind != 'recentchanges':
                    return BatchInspection(False, "invalid_egress")
                chains[job_id].append((cursor_in, cursor_out, complete))
            for pages in chains.values():
                if not pages:
                    return BatchInspection(False, "missing_egress")
                expected, seen = None, set()
                for index, (cursor_in, cursor_out, complete) in enumerate(pages):
                    if (cursor_in != expected or complete != (index == len(pages)-1)
                            or (not complete and cursor_out is None)
                            or (cursor_out is not None and cursor_out in seen)):
                        return BatchInspection(False, "invalid_egress")
                    if cursor_out is not None:
                        seen.add(cursor_out)
                    expected = cursor_out
                if expected is not None:
                    return BatchInspection(False, "invalid_egress")
            # Shape is not source proof: roles, actual source provenance and
            # physical dispatcher quiescence remain unverified.
            return BatchInspection(False, "awaiting_quiescence")

    def commit(self, wiki):
        if wiki not in {"enwiki", "viwiki"}:
            raise ValueError("unsupported wiki")
        raise UnsafeBatch("dispatcher quiescence is not yet verifiable; publication is disabled")
