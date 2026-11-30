"""Checkpoint bounded snapshot candidates into an isolated lookup queue.

Candidate insertion and cursor advancement are committed together, or neither
is committed. Fetch is explicit and never applies results to canonical.
"""
import hashlib
import json
from datetime import timezone

from ingestion.collector.app.history_pageid_lookup import _id
from ingestion.collector.app.history_pageid_snapshot_scan import ScanError


class SnapshotQueueCheckpoint:
    def __init__(self, scanner, queue):
        self.scanner, self.queue = scanner, queue
        if scanner.wiki != queue.wiki:
            raise ScanError("wiki mismatch")
        scanner._unchanged()
        with queue.db:
            queue.db.execute("BEGIN IMMEDIATE")
            exists = queue.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                      "AND name='snapshot_scan_checkpoint'").fetchone()
            if not exists:
                if queue.db.execute("SELECT 1 FROM revisions LIMIT 1").fetchone():
                    raise ScanError("snapshot queue must initially be empty")
                queue.db.execute("""CREATE TABLE snapshot_scan_checkpoint (
                    id INTEGER PRIMARY KEY CHECK(id=1), wiki TEXT NOT NULL, snapshot_sha256 TEXT NOT NULL,
                    snapshot_receipt_sha256 TEXT NOT NULL,
                    cursor INTEGER NOT NULL, scanned INTEGER NOT NULL, missing INTEGER NOT NULL,
                    complete INTEGER NOT NULL CHECK(complete IN (0,1)))""")
                queue.db.execute("INSERT INTO snapshot_scan_checkpoint VALUES(1,?,?,?,0,0,0,0)",
                                 (scanner.wiki, scanner.snapshot_sha256, scanner.receipt_sha256))
            columns = [row[1] for row in queue.db.execute('PRAGMA table_info(snapshot_scan_checkpoint)')]
            if columns != ['id', 'wiki', 'snapshot_sha256', 'snapshot_receipt_sha256',
                           'cursor', 'scanned', 'missing', 'complete']:
                raise ScanError('invalid scan checkpoint schema')
            row = queue.db.execute("SELECT wiki,snapshot_sha256,snapshot_receipt_sha256 "
                                   "FROM snapshot_scan_checkpoint WHERE id=1").fetchone()
            if row != (scanner.wiki, scanner.snapshot_sha256, scanner.receipt_sha256):
                raise ScanError("queue snapshot identity mismatch")
            queue.db.execute("""CREATE TABLE IF NOT EXISTS snapshot_fetch_observations (
                id INTEGER PRIMARY KEY, wiki TEXT NOT NULL, snapshot_sha256 TEXT NOT NULL,
                receipt_sha256 TEXT NOT NULL, observed_at TEXT NOT NULL, source TEXT NOT NULL,
                request_sha256 TEXT NOT NULL, response_sha256 TEXT NOT NULL,
                requested_count INTEGER NOT NULL, matched_count INTEGER NOT NULL)""")
            columns = [row[1] for row in queue.db.execute('PRAGMA table_info(snapshot_fetch_observations)')]
            if columns != ['id', 'wiki', 'snapshot_sha256', 'receipt_sha256', 'observed_at', 'source',
                           'request_sha256', 'response_sha256', 'requested_count', 'matched_count']:
                raise ScanError('invalid observation schema')

    def status(self):
        row = self.queue.db.execute("SELECT cursor,scanned,missing,complete FROM snapshot_scan_checkpoint "
                                    "WHERE id=1 AND wiki=? AND snapshot_sha256=? AND snapshot_receipt_sha256=?",
                                    (self.scanner.wiki, self.scanner.snapshot_sha256,
                                     self.scanner.receipt_sha256)).fetchone()
        if not row or any(type(value) is not int or value < 0 for value in row) or row[3] not in (0, 1):
            raise ScanError("invalid scan checkpoint")
        return {"after": row[0], "scanned": row[1], "missing": row[2],
                "complete": bool(row[3]), "coverage_proven": False}

    def step(self, *, limit=1000):
        self.scanner._unchanged()
        before = self.status()
        if before["complete"]:
            return before
        batch = self.scanner.batch(after=before["after"], limit=limit)
        with self.queue.db:
            self.queue._add_rows(batch["ids"])
            self.scanner._unchanged()
            self._checkpoint(before, batch)
        return self.status()

    def _checkpoint(self, before, batch):
        update = self.queue.db.execute("""UPDATE snapshot_scan_checkpoint SET cursor=?,scanned=?,missing=?,complete=?
            WHERE id=1 AND wiki=? AND snapshot_sha256=? AND snapshot_receipt_sha256=?
            AND cursor=? AND scanned=? AND missing=? AND complete=0""",
            (batch["after"], before["scanned"] + batch["scanned"], before["missing"] + batch["missing"],
             int(batch["end"]), self.scanner.wiki, self.scanner.snapshot_sha256,
             self.scanner.receipt_sha256, before["after"], before["scanned"], before["missing"]))
        if update.rowcount != 1:
            raise ScanError("scan checkpoint changed")

    def fetch(self, *, limit=10):
        """One explicit small batch; results remain isolated from canonical."""
        if type(limit) is not int or not 1 <= limit <= 10:
            raise ScanError('invalid fetch limit')
        self.scanner._unchanged()
        checkpoint = self.queue.db.execute(
            'SELECT wiki,snapshot_sha256,snapshot_receipt_sha256,complete FROM snapshot_scan_checkpoint WHERE id=1').fetchone()
        if checkpoint != (self.scanner.wiki, self.scanner.snapshot_sha256, self.scanner.receipt_sha256, 1):
            raise ScanError('scan is incomplete or identity changed')
        ids = [row[0] for row in self.queue.db.execute(
            "SELECT revision_id FROM revisions WHERE status='pending' ORDER BY attempts,revision_id LIMIT ?", (limit,))]
        if not ids:
            return 'empty'
        placeholders = ','.join('?' for _ in ids)
        rows = self.scanner.db.execute(
            f'SELECT revision_id,page_id FROM revisions WHERE wiki=? AND revision_id IN ({placeholders})',
            (self.scanner.wiki, *ids)).fetchall()
        if len(rows) != len(ids) or {rid for rid, page in rows if page is None} != set(ids):
            raise ScanError('queue candidates do not match snapshot')
        self.scanner._unchanged()
        result = self.queue._request(ids)
        if result is None:
            return 'retry'
        self.scanner._unchanged()
        if (not isinstance(result, dict) or any(not _id(rid) or rid not in ids or not _id(page)
                                                for rid, page in result.items())):
            raise ScanError('invalid observation')
        now = self.queue.clock()
        if now.tzinfo is None or now.utcoffset() is None:
            raise ScanError('invalid observation clock')
        def encode(obj):
            return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        request_hash = encode({'wiki': self.scanner.wiki, 'snapshot_sha256': self.scanner.snapshot_sha256, 'ids': ids})
        response_hash = encode(sorted(result.items()))
        with self.queue.db:
            self.queue.db.execute('BEGIN IMMEDIATE')
            current = self.queue.db.execute(
                'SELECT wiki,snapshot_sha256,snapshot_receipt_sha256,complete FROM snapshot_scan_checkpoint WHERE id=1').fetchone()
            if current != checkpoint:
                raise ScanError('scan checkpoint changed')
            pending = self.queue.db.execute(
                f"SELECT revision_id FROM revisions WHERE status='pending' AND revision_id IN ({placeholders})", ids).fetchall()
            if {row[0] for row in pending} != set(ids):
                raise ScanError('queue candidates changed')
            self.scanner._unchanged()
            self.queue._apply_results(ids, result, snapshot_sha256=self.scanner.snapshot_sha256,
                                      snapshot_receipt_sha256=self.scanner.receipt_sha256)
            self.queue.db.execute('INSERT INTO snapshot_fetch_observations VALUES (NULL,?,?,?,?,?,?,?,?,?)',
                                  (self.scanner.wiki, self.scanner.snapshot_sha256, self.scanner.receipt_sha256,
                                   now.astimezone(timezone.utc).isoformat(), 'mediawiki-revisions', request_hash,
                                   response_hash, len(ids), len(result)))
            self.scanner._unchanged()
        return 'complete' if len(result) == len(ids) else 'partial'
