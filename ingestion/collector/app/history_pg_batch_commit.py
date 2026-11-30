"""Inspect a PostgreSQL batch while publication remains deliberately disabled.

This is not a canonical committer. A completed job does not prove that a stale
egress process has stopped issuing requests; advancing T_x requires a durable
dispatcher/quiescence protocol that is not implemented yet.
"""

from dataclasses import dataclass


class UnsafeBatch(ValueError):
    """Canonical publication cannot be proven safe."""


@dataclass(frozen=True)
class BatchInspection:
    ready: bool
    reason: str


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
