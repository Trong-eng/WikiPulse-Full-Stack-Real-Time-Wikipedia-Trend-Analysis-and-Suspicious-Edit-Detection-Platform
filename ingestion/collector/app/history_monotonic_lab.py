"""Synthetic monotonic continuity lab on a freshly owned temporary database.

This is not a canonical store, migration or operational source contract. The
`complete` flag simulates a source result and is not evidence of source coverage.
No method accepts a caller-supplied path or connects to Wikimedia, Kafka or LIVE.
"""

import sqlite3
import tempfile
from contextlib import contextmanager
from pathlib import Path


class LabConflict(ValueError):
    """A synthetic conflicting identity blocks lab publication."""

    def __init__(self, record=None):
        super().__init__('synthetic revision conflict')
        self.record = record


def _integer(value):
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError('invalid synthetic integer')
    return value


class MonotonicLab:
    def __init__(self, *, tx, scope=0):
        _integer(tx)
        _integer(scope)
        if scope >= tx:
            raise ValueError('invalid synthetic bootstrap scope')
        self._temporary = tempfile.TemporaryDirectory(prefix='wikipulse-monotonic-lab-')
        self.path = Path(self._temporary.name) / 'lab.sqlite'
        self.db = sqlite3.connect(self.path, isolation_level=None)
        self.db.executescript('''
            CREATE TABLE state (scope INTEGER NOT NULL, tx INTEGER NOT NULL, generation INTEGER NOT NULL);
            CREATE TABLE revisions (revision INTEGER PRIMARY KEY, event_time INTEGER NOT NULL);
            CREATE TABLE minutes (minute INTEGER PRIMARY KEY, count INTEGER NOT NULL);
            CREATE TABLE gaps (start INTEGER PRIMARY KEY, end INTEGER NOT NULL);
            CREATE TABLE conflicts (revision INTEGER PRIMARY KEY, existing_time INTEGER NOT NULL,
                                    incoming_time INTEGER NOT NULL);
        ''')
        self.db.execute('INSERT INTO state VALUES(?,?,1)', (scope, tx))

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()
        self._temporary.cleanup()

    def reopen(self):
        """Reopen only this lab's own database; not a LIVE recovery procedure."""
        self.db.close()
        self.db = sqlite3.connect(self.path, isolation_level=None)

    @contextmanager
    def _transaction(self):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def _check(self):
        if self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone():
            raise LabConflict()

    def raw_state(self):
        tx, generation = self.db.execute('SELECT tx,generation FROM state').fetchone()
        count = self.db.execute('SELECT count(*) FROM revisions').fetchone()[0]
        return tx, generation, count

    def state(self):
        with self._read_snapshot():
            self._check()
            return self.raw_state()

    def conflicts(self):
        return self.db.execute('SELECT revision,existing_time,incoming_time FROM conflicts').fetchall()

    def gaps(self):
        return self.db.execute('SELECT start,end FROM gaps ORDER BY start').fetchall()

    def minutes(self):
        with self._read_snapshot():
            self._check()
            return self.db.execute('SELECT minute,count FROM minutes ORDER BY minute').fetchall()

    @contextmanager
    def _read_snapshot(self):
        self.db.execute('BEGIN')
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def _find_conflict(self, rows):
        if not isinstance(rows, (list, tuple)):
            raise ValueError('invalid synthetic rows')
        scope = self.db.execute('SELECT scope FROM state').fetchone()[0]
        seen = {}
        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) != 2:
                raise ValueError('invalid synthetic row')
            revision, stamp = map(_integer, row)
            if not revision or stamp < scope:
                raise ValueError('invalid synthetic revision')
            existing = self.db.execute('SELECT event_time FROM revisions WHERE revision=?', (revision,)).fetchone()
            previous = existing[0] if existing else seen.get(revision)
            if previous is not None and previous != stamp:
                return (revision, previous, stamp)
            seen[revision] = stamp
        return None

    def _record_conflict(self, record):
        self.db.execute('INSERT OR IGNORE INTO conflicts VALUES(?,?,?)', record)
        self.db.execute('UPDATE state SET generation=generation+1')

    def _merge(self, rows):
        if not isinstance(rows, (list, tuple)):
            raise ValueError('invalid synthetic rows')
        inserted = 0
        scope = self.db.execute('SELECT scope FROM state').fetchone()[0]
        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) != 2:
                raise ValueError('invalid synthetic row')
            revision, stamp = map(_integer, row)
            if not revision or stamp < scope:
                raise ValueError('invalid synthetic revision')
            existing = self.db.execute('SELECT event_time FROM revisions WHERE revision=?', (revision,)).fetchone()
            if existing:
                if existing[0] != stamp:
                    raise LabConflict((revision, existing[0], stamp))
                continue
            self.db.execute('INSERT INTO revisions VALUES(?,?)', (revision, stamp))
            self.db.execute('INSERT INTO minutes VALUES(?,1) ON CONFLICT(minute) '
                            'DO UPDATE SET count=count+1', (stamp // 60 * 60,))
            inserted += 1
        return inserted

    def observe(self, rows):
        record = None
        with self._transaction():
            self._check()
            record = self._find_conflict(rows)
            if record:
                self._record_conflict(record)
            else:
                if self._merge(rows):
                    self.db.execute('UPDATE state SET generation=generation+1')
        if record:
            raise LabConflict(record)

    def open_gap(self, start, end):
        start, end = _integer(start), _integer(end)
        with self._transaction():
            self._check()
            tx = self.raw_state()[0]
            if start < tx or end <= start or self.db.execute(
                    'SELECT 1 FROM gaps WHERE start<? AND end>?', (end, start)).fetchone():
                raise ValueError('invalid synthetic gap')
            self.db.execute('INSERT INTO gaps VALUES(?,?)', (start, end))
            self.db.execute('UPDATE state SET generation=generation+1')

    def advance(self, end):
        end = _integer(end)
        with self._transaction():
            self._check()
            tx = self.raw_state()[0]
            if end < tx or self.db.execute('SELECT 1 FROM gaps WHERE start<? AND end>?',
                                           (end, tx)).fetchone():
                raise ValueError('cannot advance through a gap or rewind')
            if end > tx:
                self.db.execute('UPDATE state SET tx=?,generation=generation+1', (end,))

    def repair(self, start, end, rows, *, complete):
        start, end = _integer(start), _integer(end)
        if complete is not True:
            raise ValueError('synthetic interval is incomplete')
        record = None
        with self._transaction():
            self._check()
            if self.raw_state()[0] != start or (start, end) not in self.gaps():
                raise ValueError('synthetic gap does not match frontier')
            if not isinstance(rows, (list, tuple)) or any(
                    not isinstance(row, (list, tuple)) or len(row) != 2
                    or type(row[1]) is not int or not start <= row[1] < end for row in rows):
                raise ValueError('row outside synthetic interval')
            record = self._find_conflict(rows)
            if record:
                self._record_conflict(record)
            else:
                self._merge(rows)
                self.db.execute('DELETE FROM gaps WHERE start=? AND end=?', (start, end))
                self.db.execute('UPDATE state SET tx=?,generation=generation+1', (end,))
        if record:
            raise LabConflict(record)
