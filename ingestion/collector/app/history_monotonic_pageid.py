"""Apply source-observed page IDs as metadata without moving T_x."""
from ingestion.collector.app.history_continuity import ContinuityConflict
from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter
from ingestion.collector.app.history_pageid_lookup import LookupError, LookupQueue


class PageIdWorker:
    """Resume bounded missing-ID scans and Wikipedia lookup from a durable queue."""

    def __init__(self, writer, queue):
        if (not isinstance(writer, MonotonicKafkaWriter) or not isinstance(queue, LookupQueue)
                or queue.wiki != writer.wiki or queue.db is None or queue._snapshot_linked()):
            raise ValueError('invalid page ID worker')
        self.writer, self.queue = writer, queue
        self._source_busy = False
        with queue.db:
            queue.db.execute('CREATE TABLE IF NOT EXISTS policy2_pageid_scan '
                             '(id INTEGER PRIMARY KEY CHECK(id=1), cursor INTEGER NOT NULL)')
            queue.db.execute('INSERT OR IGNORE INTO policy2_pageid_scan VALUES(1,0)')
            queue.db.execute('CREATE TABLE IF NOT EXISTS policy2_pageid_applied '
                             '(revision_id INTEGER PRIMARY KEY)')
            state = queue.db.execute('SELECT id,cursor FROM policy2_pageid_scan').fetchall()
            if (len(state) != 1 or state[0][0] != 1 or type(state[0][1]) is not int or state[0][1] < 0
                    or [r[1] for r in queue.db.execute('PRAGMA table_info(policy2_pageid_applied)')]
                    != ['revision_id']):
                raise ValueError('invalid page ID queue state')

    def _apply_ready(self, limit):
        db = self.queue.db
        ids = [row[0] for row in db.execute(
            "SELECT r.revision_id FROM revisions r LEFT JOIN policy2_pageid_applied a "
            "ON r.revision_id=a.revision_id WHERE r.status='resolved' AND a.revision_id IS NULL "
            'ORDER BY r.revision_id LIMIT ?', (limit,))]
        if not ids:
            return 0
        changed = apply_page_ids(self.writer, self.queue, ids)
        with db:
            db.executemany('INSERT OR IGNORE INTO policy2_pageid_applied VALUES(?)', ((rid,) for rid in ids))
        return changed

    def step(self, *, limit=50):
        if type(limit) is not int or not 1 <= limit <= 50:
            raise ValueError('invalid page ID batch size')
        ready = self._apply_ready(limit)
        if ready:
            return {'status': 'applied', 'applied': ready}
        if not self._source_busy:
            cursor = self.queue.db.execute('SELECT cursor FROM policy2_pageid_scan WHERE id=1').fetchone()[0]
            ids = [row[0] for row in self.writer.store.db.execute(
                'SELECT revision_id FROM revisions WHERE wiki=? AND revision_id>? AND page_id IS NULL '
                'ORDER BY revision_id LIMIT ?', (self.writer.wiki, cursor, limit))]
            with self.queue.db:
                if ids:
                    self.queue._add_rows(ids)
                self.queue.db.execute('UPDATE policy2_pageid_scan SET cursor=? WHERE id=1', (ids[-1] if ids else 0,))
        try:
            status = self.queue.step(limit=limit)
        except LookupError:
            self._source_busy = True
            raise
        self._source_busy = status == 'retry'
        return {'status': status, 'applied': self._apply_ready(limit)}


def apply_page_ids(writer, queue, revision_ids):
    """Apply a bounded, receipt-checked batch; source is the same wiki's API."""
    if (not isinstance(writer, MonotonicKafkaWriter) or not isinstance(queue, LookupQueue)
            or queue.wiki != writer.wiki or queue.db is None or queue._snapshot_linked()
            or type(revision_ids) not in (tuple, list) or not 1 <= len(revision_ids) <= 50
            or any(type(rid) is not int or not 0 < rid < 2**63 for rid in revision_ids)
            or len(set(revision_ids)) != len(revision_ids) or queue.db.in_transaction):
        raise ValueError('invalid page ID lookup batch')
    queue.db.execute('BEGIN')
    try:
        observations = []
        for rid in revision_ids:
            rows = queue.checked_results(after=rid - 1, limit=1)
            if len(rows) != 1 or rows[0][0] != rid or rows[0][2] != 'integrity_checked':
                raise ValueError('page ID has no checked receipt')
            receipt = queue.db.execute('SELECT digest FROM lookup_proofs WHERE revision_id=?', (rid,)).fetchone()
            if not receipt:
                raise ValueError('page ID receipt unavailable')
            observations.append((rid, rows[0][1], receipt[0]))
        store, wiki = writer.store, writer.wiki
        conflict, updates = None, []
        with store._transaction():
            if store.db.execute('SELECT 1 FROM conflicts WHERE wiki=?', (wiki,)).fetchone():
                raise ContinuityConflict('unresolved revision conflict')
            scope, tx, _ = store._state(wiki)
            store.db.execute('CREATE TABLE IF NOT EXISTS policy2_pageid_audit '
                             '(wiki TEXT NOT NULL, revision_id INTEGER NOT NULL, page_id INTEGER NOT NULL, '
                             'receipt TEXT NOT NULL, PRIMARY KEY(wiki,revision_id))')
            for rid, page, receipt in observations:
                current = store.db.execute('SELECT event_time,page_id FROM revisions '
                                           'WHERE wiki=? AND revision_id=?', (wiki, rid)).fetchone()
                if current is None:
                    raise ValueError('revision unavailable in canonical')
                audit = store.db.execute('SELECT page_id FROM policy2_pageid_audit '
                                         'WHERE wiki=? AND revision_id=?', (wiki, rid)).fetchone()
                if audit is not None and (audit[0] != page or current[1] != page):
                    raise ValueError('page ID audit mismatch')
                if current[1] is not None and current[1] != page:
                    conflict = (rid, current[0], current[1], page, receipt)
                    break
                updates.append((rid, page, receipt, current[1] is None))
            if conflict:
                rid, stamp, old_page, new_page, receipt = conflict
                store.db.execute('CREATE TABLE IF NOT EXISTS policy2_pageid_conflicts '
                                 '(wiki TEXT NOT NULL, revision_id INTEGER NOT NULL, old_page INTEGER NOT NULL, '
                                 'new_page INTEGER NOT NULL, receipt TEXT NOT NULL, PRIMARY KEY(wiki,revision_id))')
                store.db.execute('INSERT OR REPLACE INTO policy2_pageid_conflicts VALUES(?,?,?,?,?)',
                                 (wiki, rid, old_page, new_page, receipt))
                store.db.execute('INSERT OR REPLACE INTO conflicts VALUES(?,?,?,?)', (wiki, rid, stamp, stamp))
                store.db.execute('INSERT OR IGNORE INTO policy2_blocks VALUES(?,?)', (wiki, 'page_id_conflict'))
                store.db.execute('INSERT OR IGNORE INTO reconciliation_fences VALUES(?,?,?,?)', (wiki, tx, scope, tx))
                store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', (wiki,))
            else:
                for rid, page, receipt, changed in updates:
                    if changed:
                        store.db.execute('UPDATE revisions SET page_id=? WHERE wiki=? AND revision_id=?',
                                         (page, wiki, rid))
                    store.db.execute('INSERT OR IGNORE INTO policy2_pageid_audit VALUES(?,?,?,?)',
                                     (wiki, rid, page, receipt))
                if any(item[3] for item in updates):
                    store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', (wiki,))
        if conflict:
            raise ContinuityConflict('page ID source conflict')
        return sum(item[3] for item in updates)
    finally:
        queue.db.rollback()
