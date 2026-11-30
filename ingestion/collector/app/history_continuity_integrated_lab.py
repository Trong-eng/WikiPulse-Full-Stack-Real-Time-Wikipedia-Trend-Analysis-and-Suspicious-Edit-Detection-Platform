"""Owned temporary ContinuityStore exercise, never an operational writer.

No source, broker, runtime migration or caller-provided database is accepted.
The receipt and `complete` flag are synthetic and prove no Wikimedia coverage.
"""
import tempfile
from pathlib import Path

from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore, _seconds


class IntegratedLab:
    def __init__(self, *, scope, tx):
        self._temp = tempfile.TemporaryDirectory(prefix='wikipulse-integrated-lab-')
        self.store = ContinuityStore(Path(self._temp.name) / 'canonical.sqlite')
        self.store.bootstrap('enwiki', scope, tx, [])
        self.store.db.executescript('''
            CREATE TABLE lab_gaps (start REAL PRIMARY KEY, end REAL NOT NULL);
            CREATE TABLE lab_receipts (start REAL NOT NULL, end REAL NOT NULL, row_count INTEGER NOT NULL);
        ''')

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.store.close()
        self._temp.cleanup()

    def initialize_offset(self, topic, partition, offset):
        self.store.initialize_kafka_offsets(topic, {partition: (None, offset)})

    def kafka_offset(self, topic, partition):
        return self.store.kafka_offset(topic, partition)

    def kafka_offsets(self, topic):
        return self.store.kafka_offsets(topic)

    def initialize_kafka_offsets(self, topic, checkpoints):
        return self.store.initialize_kafka_offsets(topic, checkpoints)

    def _check(self):
        if self.store.db.execute('SELECT 1 FROM conflicts WHERE wiki=? LIMIT 1', ('enwiki',)).fetchone():
            raise ContinuityConflict('synthetic conflict')

    def _preflight(self, rows):
        if not isinstance(rows, (list, tuple)):
            raise ValueError('invalid synthetic rows')
        scope, _, _ = self.store._state('enwiki')
        seen = {}
        for row in rows:
            revision, stamp, page = self.store._row('enwiki', row)
            if stamp < scope:
                raise ValueError('revision before scope')
            previous = self.store.db.execute('SELECT event_time,page_id FROM revisions '
                                             'WHERE wiki=? AND revision_id=?', ('enwiki', revision)).fetchone()
            previous = seen.get(revision, previous)
            if previous is not None and (previous[0] != stamp or
                    (previous[1] is not None and page is not None and previous[1] != page)):
                return revision, min(previous[0], stamp), stamp
            seen[revision] = (stamp, page if page is not None else previous[1] if previous else None)
        return None

    def _mark_conflict(self, record):
        revision, stamp, incoming = record
        self.store.db.execute('INSERT OR IGNORE INTO conflicts VALUES(?,?,?,?)',
                              ('enwiki', revision, stamp, incoming))
        self.store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', ('enwiki',))

    def _merge(self, rows, source):
        changed = False
        for row in rows:
            revision, stamp, page = self.store._row('enwiki', row)
            old = self.store.db.execute('SELECT page_id,sources FROM revisions WHERE wiki=? AND revision_id=?',
                                        ('enwiki', revision)).fetchone()
            if old is None:
                self.store.db.execute('INSERT INTO revisions VALUES(?,?,?,?,?)',
                                      ('enwiki', revision, stamp, page, source))
                minute = int(stamp // 60) * 60
                self.store.db.execute('INSERT INTO minutes VALUES(?,?,1) ON CONFLICT(wiki,minute) '
                                      'DO UPDATE SET count=count+1', ('enwiki', minute))
                changed = True
            else:
                self.store.db.execute('UPDATE revisions SET sources=sources|?, page_id=coalesce(page_id,?) '
                                      'WHERE wiki=? AND revision_id=?', (source, page, 'enwiki', revision))
                changed |= (old[0] is None and page is not None) or (old[1] & source != source)
        return changed

    def apply_kafka(self, rows, *, topic, partition, start_offset, end_offset):
        if (not isinstance(topic, str) or not topic or type(partition) is not int or partition < 0
                or type(start_offset) is not int or type(end_offset) is not int
                or not 0 <= start_offset <= end_offset):
            raise ValueError('invalid synthetic checkpoint')
        record = None
        with self.store._transaction():
            self._check()
            if self.store.kafka_offset(topic, partition) != start_offset:
                raise ValueError('synthetic checkpoint mismatch')
            record = self._preflight(rows)
            if record:
                self._mark_conflict(record)
            else:
                if self._merge(rows, 4):
                    self.store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', ('enwiki',))
                self.store.db.execute('UPDATE offsets SET next_offset=? WHERE topic=? AND partition=?',
                                      (end_offset, topic, partition))
        if record:
            raise ContinuityConflict('synthetic conflict')

    def open_gap(self, start, end):
        start, end = _seconds(start), _seconds(end)
        with self.store._transaction():
            self._check()
            if start != self.store._state('enwiki')[1] or start >= end:
                raise ValueError('invalid synthetic gap')
            if self.store.db.execute('SELECT 1 FROM lab_gaps LIMIT 1').fetchone():
                raise ValueError('synthetic gap exists')
            self.store.db.execute('INSERT INTO lab_gaps VALUES(?,?)', (start, end))
            self.store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', ('enwiki',))

    def repair(self, start, end, rows, *, complete, attempt_id=None):
        start, end = _seconds(start), _seconds(end)
        if complete is not True or not isinstance(rows, (tuple, list)):
            raise ValueError('synthetic source incomplete')
        record = None
        with self.store._transaction():
            self._check()
            gaps = self.store.db.execute('SELECT start,end FROM lab_gaps').fetchall()
            if (self.store._state('enwiki')[1] != start or len(gaps) != 1 or gaps[0][0] != start
                    or not start < end <= min(gaps[0][1], start + 300)):
                raise ValueError('synthetic gap mismatch')
            if attempt_id is not None and self.store.db.execute(
                    "SELECT start,end FROM lab_attempts WHERE attempt=? AND status='active'",
                    (attempt_id,)).fetchall() != [(start, end)]:
                raise ValueError('synthetic attempt mismatch')
            if any(not start <= self.store._row('enwiki', row)[1] < end for row in rows):
                raise ValueError('revision outside synthetic gap')
            record = self._preflight(rows)
            if record:
                self._mark_conflict(record)
            else:
                self._merge(rows, 2)
                self.store.db.execute('INSERT INTO lab_receipts VALUES(?,?,?)', (start, end, len(rows)))
                if attempt_id is not None:
                    self.store.db.execute("UPDATE lab_attempts SET status='committed' WHERE attempt=?",
                                          (attempt_id,))
                if end == gaps[0][1]:
                    self.store.db.execute('DELETE FROM lab_gaps WHERE start=? AND end=?', gaps[0])
                else:
                    self.store.db.execute('UPDATE lab_gaps SET start=? WHERE start=? AND end=?',
                                          (end, *gaps[0]))
                self.store.db.execute('UPDATE state SET tx=?,generation=generation+1 WHERE wiki=?',
                                      (end, 'enwiki'))
        if record:
            raise ContinuityConflict('synthetic conflict')

    def diagnostic_snapshot(self):
        _, tx, generation = self.store._state('enwiki')
        count = self.store.db.execute('SELECT count(*) FROM revisions WHERE wiki=?', ('enwiki',)).fetchone()[0]
        offset = self.store.kafka_offset('raw', 0)
        return self.store.frontier('enwiki')[1], generation, count, offset

    def snapshot(self):
        with self.store.db:
            self.store.db.execute('BEGIN')
            self._check()
            return self.diagnostic_snapshot()

    def gaps(self):
        from datetime import datetime, timezone
        return [(datetime.fromtimestamp(start, timezone.utc), datetime.fromtimestamp(end, timezone.utc))
                for start, end in self.store.db.execute('SELECT start,end FROM lab_gaps ORDER BY start')]

    def receipts(self):
        from datetime import datetime, timezone
        return [(datetime.fromtimestamp(start, timezone.utc), datetime.fromtimestamp(end, timezone.utc), count)
                for start, end, count in self.store.db.execute('SELECT start,end,row_count FROM lab_receipts')]
