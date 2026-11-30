"""Experimental enrichment on an owned temporary copy, never a LIVE writer.

Receipt checks bind the result to stored observations, not Wikimedia origin or
historical page identity. This module does not publish data or expose a CLI.
"""
import hashlib
import math
import shutil
import tempfile
from pathlib import Path

from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_pageid_lookup import LookupQueue
from ingestion.collector.app.history_pageid_snapshot_scan import SnapshotScan


class CopyConflict(ValueError):
    """A conflict on the disposable copy requires reconciliation."""


class CopyEnricher:
    """Own a fresh temporary copy; no caller-specified output path is accepted."""

    def __init__(self, scanner, queue):
        if type(scanner) is not SnapshotScan or type(queue) is not LookupQueue:
            raise ValueError('requires snapshot scanner and lookup queue')
        if scanner.db is None or queue.db is None or scanner.wiki != queue.wiki:
            raise ValueError('source unavailable or wiki mismatch')
        if queue._snapshot_identity() != (scanner.snapshot_sha256, scanner.receipt_sha256):
            raise ValueError('snapshot identity mismatch')
        checkpoint = queue.db.execute('SELECT complete FROM snapshot_scan_checkpoint WHERE id=1').fetchone()
        if checkpoint != (1,):
            raise ValueError('snapshot scan incomplete')
        if (scanner.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() != (0,)
                or scanner.db.execute('SELECT count(*) FROM conflicts').fetchone() != (0,)):
            raise ValueError('snapshot is fenced or conflicted')
        self.scanner, self.queue = scanner, queue
        self.temp = tempfile.TemporaryDirectory(prefix='wikipulse-pageid-copy-')
        self.store = None
        try:
            scanner._unchanged()
            destination = Path(self.temp.name) / 'canonical.sqlite'
            with scanner.path.open('rb') as source, destination.open('xb') as output:
                shutil.copyfileobj(source, output)
            scanner._unchanged()
            with destination.open('rb') as copied:
                if hashlib.file_digest(copied, 'sha256').hexdigest() != scanner.snapshot_sha256:
                    raise ValueError('copy digest mismatch')
            self.store = ContinuityStore(destination, experimental_metadata_only_page_id=True)
            with self.store._transaction():
                self.store.db.execute('CREATE TABLE copy_pageid_audit ('
                                      'wiki TEXT NOT NULL, revision_id INTEGER NOT NULL, '
                                      'event_time REAL NOT NULL, page_id INTEGER NOT NULL, '
                                      'snapshot_sha256 TEXT NOT NULL, snapshot_receipt_sha256 TEXT NOT NULL, '
                                      'lookup_receipt_sha256 TEXT NOT NULL, PRIMARY KEY(wiki,revision_id))')
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.store is not None:
            self.store.close()
            self.store = None
        self.temp.cleanup()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def apply(self, ids):
        if (type(ids) not in (tuple, list) or not 1 <= len(ids) <= 10
                or any(type(rid) is not int or not 0 < rid < 2**63 for rid in ids)
                or len(set(ids)) != len(ids)):
            raise ValueError('invalid revision batch')
        if self.queue.db.in_transaction:
            raise ValueError('queue connection must be idle')
        self.scanner._unchanged()
        try:
            self.queue.db.execute('BEGIN')
            if self.queue._snapshot_identity() != (self.scanner.snapshot_sha256, self.scanner.receipt_sha256):
                raise ValueError('snapshot identity mismatch')
            observations = []
            for rid in ids:
                checked = self.queue.checked_results(after=rid - 1, limit=1)
                if len(checked) != 1 or checked[0][0] != rid or checked[0][2] != 'integrity_checked':
                    raise ValueError('mapping has no valid receipt')
                proof = self.queue.db.execute('SELECT digest FROM lookup_proofs WHERE revision_id=?', (rid,)).fetchone()
                source = self.scanner.db.execute('SELECT event_time,page_id FROM revisions WHERE wiki=? AND revision_id=?',
                                                 (self.scanner.wiki, rid)).fetchone()
                if not proof or not source or source[1] is not None or not math.isfinite(source[0]):
                    raise ValueError('revision is not an eligible snapshot candidate')
                observations.append((rid, source[0], checked[0][1], proof[0]))
            self.scanner._unchanged()
            return self._apply_checked(observations)
        finally:
            if self.queue.db.in_transaction:
                self.queue.db.rollback()

    def _apply_checked(self, observations):
        db, wiki = self.store.db, self.scanner.wiki
        conflict = None
        changed = 0
        with self.store._transaction():
            scope, tx, _ = self.store._state(wiki)
            if (db.execute('SELECT 1 FROM reconciliation_fences WHERE wiki=?', (wiki,)).fetchone()
                    or db.execute('SELECT 1 FROM conflicts WHERE wiki=?', (wiki,)).fetchone()):
                raise CopyConflict('copy already fenced or conflicted')
            db.execute('SAVEPOINT pageid_batch')
            for rid, stamp, page, receipt in observations:
                current = db.execute('SELECT event_time,page_id FROM revisions WHERE wiki=? AND revision_id=?',
                                     (wiki, rid)).fetchone()
                audit = db.execute('SELECT event_time,page_id,lookup_receipt_sha256 FROM copy_pageid_audit '
                                   'WHERE wiki=? AND revision_id=?', (wiki, rid)).fetchone()
                if current == (stamp, page) and audit == (stamp, page, receipt):
                    continue
                if current != (stamp, None) or audit is not None:
                    incoming = current[0] if current is not None else stamp
                    if type(incoming) not in (int, float) or not math.isfinite(incoming):
                        incoming = stamp
                    conflict = (rid, stamp, incoming)
                    break
                db.execute('UPDATE revisions SET page_id=? WHERE wiki=? AND revision_id=?', (page, wiki, rid))
                db.execute('INSERT INTO copy_pageid_audit VALUES(?,?,?,?,?,?,?)',
                           (wiki, rid, stamp, page, self.scanner.snapshot_sha256,
                            self.scanner.receipt_sha256, receipt))
                changed += 1
            if conflict is not None:
                db.execute('ROLLBACK TO pageid_batch')
                db.execute('RELEASE pageid_batch')
                rid, stamp, incoming = conflict
                rewind = max(scope, min(tx, math.floor(min(stamp, incoming) / 60) * 60))
                db.execute('INSERT OR REPLACE INTO conflicts VALUES(?,?,?,?)', (wiki, rid, stamp, incoming))
                db.execute('UPDATE state SET tx=?,generation=generation+1 WHERE wiki=?', (rewind, wiki))
                db.execute('INSERT INTO reconciliation_fences VALUES(?,?,?,?)', (wiki, rewind, scope, tx))
            else:
                db.execute('RELEASE pageid_batch')
                if changed:
                    db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', (wiki,))
            self.scanner._unchanged()
        if conflict is not None:
            raise CopyConflict('copy revision metadata conflict')
        return changed
