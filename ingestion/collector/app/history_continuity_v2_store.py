"""Isolated policy-2 SQLite prototype; no source proof or LIVE migration."""
import os
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import monotonic as _monotonic

from ingestion.collector.app.history_bridge import _lock_writer
from ingestion.collector.app.history_continuity import APPLICATION_ID


class Conflict(ValueError):
    """Conflicting revision identities block publication."""


class PendingInvalidation(ValueError):
    """Late revisions require consumer invalidation before publication."""


class PendingDispatch(ValueError):
    """An unresolved source gap or dispatch blocks publication."""


def _check_dispatch_fence(db):
    version = db.execute('PRAGMA user_version').fetchone()[0]
    if version in (12, 13, 14):
        raise PendingDispatch('Kafka source identity proof unavailable')
    if version == 11:
        if (any(db.execute(f'SELECT 1 FROM {table} LIMIT 1').fetchone()
                for table in ('dispatch_source', 'dispatch_job', 'dispatch_flight'))
                or db.execute('SELECT 1 FROM dispatch_abandoned WHERE replanned_to IS NULL LIMIT 1').fetchone()):
            raise PendingDispatch('unresolved dispatch')


def _number(value, *, positive=False):
    if type(value) is not int or not (1 if positive else 0) <= value < 2**63:
        raise ValueError('invalid integer')
    return value


def _timestamp(value):
    """Return UTC epoch microseconds without converting through floating point."""
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError('timestamp requires timezone')
        value = (value.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)
    return _number(value)


def _verify_database(db):
    version = db.execute('PRAGMA user_version').fetchone()[0]
    if (db.execute('PRAGMA application_id').fetchone() != (APPLICATION_ID,) or version not in (3, 4, 11, 12, 13, 14)):
        raise ValueError('unsupported policy-2 database')
    schema = {'state': ['wiki', 'scope', 'tx', 'generation'],
              'identity': ['token'], 'revisions': ['revision_id', 'event_time', 'page_id', 'event_type'],
              'minutes': ['minute', 'count'], 'offsets': ['topic', 'partition', 'next_offset'],
              'invalidations': ['revision_id', 'event_time'],
              'conflicts': ['revision_id', 'existing_time', 'incoming_time']}
    if version == 4:
        schema.update({'fixture_source': ['id', 'epoch', 'source', 'kafka', 'gap_start', 'gap_end'],
                       'fixture_job': ['id', 'attempt', 'epoch', 'frontier', 'gap_start', 'gap_end',
                                       'start', 'end', 'lease_until', 'started'],
                       'fixture_receipt': ['attempt', 'epoch', 'start', 'end', 'rows']})
    if version in (11, 12, 13, 14):
        schema.update({'dispatch_source': ['id', 'wiki', 'source', 'epoch', 'gap_start', 'gap_end', 'proof',
                                           'cause', 'kafka', 'retention_start'],
                       'dispatch_job': ['id', 'attempt', 'epoch', 'frontier', 'start', 'end', 'cursor', 'lease_until'],
                       'dispatch_flight': ['id', 'token', 'attempt', 'epoch', 'frontier', 'start', 'end', 'proof',
                                           'cursor', 'lease_until', 'reserved_at', 'source', 'gap_end', 'cause',
                                           'kafka', 'retention_start'],
                       'dispatch_pages': ['attempt', 'input_cursor', 'next_cursor', 'digest'],
                       'dispatch_stage': ['attempt', 'revision_id', 'event_time', 'event_type'],
                       'dispatch_page_rows': ['attempt', 'input_cursor', 'ordinal', 'revision_id', 'event_time',
                                              'event_type'],
                       'dispatch_commits': ['attempt', 'epoch', 'start', 'end', 'chain_digest', 'row_count'],
                       'dispatch_abandoned': ['attempt', 'epoch', 'token', 'flight_digest', 'stop_proof', 'replanned_to',
                                              'source', 'gap_start', 'gap_end']})
        if version in (13, 14):
            schema['dispatch_stage'].append('page_id')
            schema['dispatch_page_rows'].append('page_id')
    if version in (12, 14):
        schema.update({'kafka_binding': ['id', 'cluster_fingerprint', 'topic_fingerprint', 'topic', 'partitions']})
    for table, columns in schema.items():
        if [row[1] for row in db.execute(f'PRAGMA table_info({table})')] != columns:
            raise ValueError('invalid policy-2 schema')
    indexes = [row for row in db.execute('PRAGMA index_list(revisions)') if row[1] == 'revision_time']
    if (len(indexes) != 1 or indexes[0][2] != 0 or indexes[0][4] != 0
            or [row[2] for row in db.execute('PRAGMA index_info(revision_time)')] != ['event_time']):
        raise ValueError('invalid policy-2 event-time index')
    rows = db.execute('SELECT wiki,scope,tx,generation FROM state').fetchall()
    tokens = db.execute('SELECT token FROM identity').fetchall()
    if (len(rows) != 1 or rows[0][0] not in {'enwiki', 'viwiki'}
            or any(type(value) is not int for value in rows[0][1:])
            or not 0 <= rows[0][1] < rows[0][2] or rows[0][3] < 1):
        raise ValueError('invalid policy-2 state')
    if (len(tokens) != 1 or not isinstance(tokens[0][0], str) or len(tokens[0][0]) != 32
            or any(char not in '0123456789abcdef' for char in tokens[0][0])):
        raise ValueError('invalid policy-2 identity')
    return rows[0], tokens[0][0]


class Policy2Store:
    """One writer; offset and revision mutations share one transaction."""

    def __init__(self, path):
        self.path = Path(path).resolve()
        self.lock = _lock_writer(self.path)
        self.db = None
        try:
            self.db = sqlite3.connect(self.path.as_uri() + '?mode=rw', uri=True, isolation_level=None)
            state, self.identity = _verify_database(self.db)
            self.wiki = state[0]
            self.db.execute('PRAGMA synchronous=FULL')
        except BaseException:
            if self.db is not None:
                self.db.close()
            self.lock.close()
            raise

    @classmethod
    def create(cls, path, *, wiki, scope, tx):
        scope, tx = _timestamp(scope), _timestamp(tx)
        if wiki not in {'enwiki', 'viwiki'} or scope >= tx:
            raise ValueError('invalid initial state')
        path = Path(path).absolute()
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
        try:
            with sqlite3.connect(path) as db:
                db.executescript('''
                    CREATE TABLE state(wiki TEXT PRIMARY KEY,scope INTEGER NOT NULL,tx INTEGER NOT NULL,
                                       generation INTEGER NOT NULL);
                    CREATE TABLE identity(token TEXT NOT NULL);
                    CREATE TABLE revisions(revision_id INTEGER PRIMARY KEY,event_time INTEGER NOT NULL,
                                           page_id INTEGER,event_type TEXT NOT NULL);
                    CREATE INDEX revision_time ON revisions(event_time);
                    CREATE TABLE minutes(minute INTEGER PRIMARY KEY,count INTEGER NOT NULL);
                    CREATE TABLE offsets(topic TEXT NOT NULL,partition INTEGER NOT NULL,next_offset INTEGER NOT NULL,
                                         PRIMARY KEY(topic,partition));
                    CREATE TABLE invalidations(revision_id INTEGER PRIMARY KEY,event_time INTEGER NOT NULL);
                    CREATE TABLE conflicts(revision_id INTEGER PRIMARY KEY,existing_time INTEGER NOT NULL,
                                           incoming_time INTEGER NOT NULL);
                ''')
                db.execute('INSERT INTO state VALUES(?,?,?,1)', (wiki, scope, tx))
                db.execute('INSERT INTO identity VALUES(?)', (uuid.uuid4().hex,))
                db.execute(f'PRAGMA application_id={APPLICATION_ID}')
                db.execute('PRAGMA user_version=3')
            return cls(path)
        except BaseException:
            path.unlink(missing_ok=True)
            raise

    @classmethod
    def open(cls, path):
        return cls(path)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()
        self.lock.close()

    def initialize_offset(self, topic, partition, offset):
        if self.db.execute('PRAGMA user_version').fetchone() != (3,):
            raise ValueError('fixture jobs require a fenced writer')
        if not isinstance(topic, str) or not topic:
            raise ValueError('invalid topic')
        _number(partition)
        _number(offset)
        self.db.execute('INSERT INTO offsets VALUES(?,?,?)', (topic, partition, offset))

    def snapshot(self):
        self.db.execute('BEGIN')
        try:
            if self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone():
                raise Conflict('unresolved revision conflict')
            _check_dispatch_fence(self.db)
            if self.db.execute('SELECT 1 FROM invalidations LIMIT 1').fetchone():
                raise PendingInvalidation('unresolved invalidation')
            wiki, scope, tx, generation = self.db.execute('SELECT * FROM state').fetchone()
            result = {'wiki': wiki, 'scope': scope, 'tx': tx, 'generation': generation,
                      'count': self.db.execute('SELECT count(*) FROM revisions').fetchone()[0],
                      'invalidations': self.db.execute('SELECT count(*) FROM invalidations').fetchone()[0],
                      'offsets': self.db.execute('SELECT * FROM offsets ORDER BY topic,partition').fetchall()}
            self.db.commit()
            return result
        except BaseException:
            self.db.rollback()
            raise

    def observed_count(self, start, end):
        start, end = _timestamp(start), _timestamp(end)
        if start >= end:
            raise ValueError('invalid interval')
        self.db.execute('BEGIN')
        try:
            if self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone():
                raise Conflict('unresolved revision conflict')
            _check_dispatch_fence(self.db)
            if self.db.execute('SELECT 1 FROM invalidations LIMIT 1').fetchone():
                raise PendingInvalidation('unresolved invalidation')
            if start < self.db.execute('SELECT scope FROM state').fetchone()[0]:
                raise ValueError('interval before scope')
            count = self.db.execute('SELECT count(*) FROM revisions WHERE event_time>=? AND event_time<?',
                                    (start, end)).fetchone()[0]
            self.db.commit()
            return count
        except BaseException:
            self.db.rollback()
            raise

    def read_observed(self, start, end):
        """Count canonical revisions only; no coverage or materialized data."""
        start, end = _timestamp(start), _timestamp(end)
        if start >= end:
            raise ValueError('invalid interval')
        deadline = _monotonic() + 5
        db = sqlite3.connect(self.path.as_uri() + '?mode=ro', uri=True, isolation_level=None, timeout=1)
        try:
            db.set_progress_handler(lambda: int(_monotonic() >= deadline), 1000)
            db.execute('BEGIN')
            state, token = _verify_database(db)
            if token != self.identity or state[0] != self.wiki:
                raise ValueError('policy-2 identity mismatch')
            if db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone():
                raise Conflict('unresolved revision conflict')
            _check_dispatch_fence(db)
            wiki, scope, tx, generation = state
            if start < scope:
                raise ValueError('interval before scope')
            count = db.execute('SELECT count(*) FROM revisions WHERE event_time>=? AND event_time<?',
                               (start, end)).fetchone()[0]
            invalidations = db.execute('SELECT count(*) FROM invalidations').fetchone()[0]
            if _monotonic() >= deadline:
                raise TimeoutError('observed query deadline exceeded')
            db.commit()
            return {'wiki': wiki, 'scope': scope, 'tx': tx, 'generation': generation,
                    'observed_revision_count': count, 'invalidations': invalidations}
        except sqlite3.OperationalError as exc:
            db.rollback()
            if 'interrupted' in str(exc):
                raise TimeoutError('observed query deadline exceeded') from None
            raise
        except BaseException:
            db.rollback()
            raise
        finally:
            db.set_progress_handler(None, 0)
            db.close()

    def apply_kafka(self, rows, *, topic, partition, start_offset, end_offset):
        if self.db.execute('PRAGMA user_version').fetchone() != (3,):
            raise ValueError('fixture jobs require a fenced writer')
        if (not isinstance(topic, str) or not topic or not isinstance(rows, (tuple, list))
                or _number(partition) != partition or _number(start_offset) != start_offset
                or _number(end_offset) != end_offset or end_offset < start_offset
                or len(rows) > end_offset - start_offset):
            raise ValueError('invalid batch')
        self.db.execute('BEGIN IMMEDIATE')
        conflict = None
        try:
            if self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone():
                raise Conflict('unresolved revision conflict')
            if self.db.execute('SELECT next_offset FROM offsets WHERE topic=? AND partition=?',
                               (topic, partition)).fetchone() != (start_offset,):
                raise ValueError('offset mismatch')
            wiki, scope, tx = self.db.execute('SELECT wiki,scope,tx FROM state').fetchone()
            seen = {}
            for row in rows:
                if not isinstance(row, dict) or row.get('wiki') != wiki:
                    raise ValueError('wiki does not match store')
                rid, stamp = _number(row['revision_id'], positive=True), _timestamp(row['event_time'])
                page, typ = row.get('page_id'), row.get('event_type')
                if stamp < scope or typ not in {'edit', 'new'}:
                    raise ValueError('invalid revision')
                if page is not None:
                    _number(page, positive=True)
                previous = seen.get(rid)
                if previous is None:
                    previous = self.db.execute('SELECT event_time,page_id,event_type FROM revisions '
                                               'WHERE revision_id=?', (rid,)).fetchone()
                if previous and (previous[0] != stamp or previous[2] != typ or
                                 (previous[1] is not None and page is not None and previous[1] != page)):
                    conflict = (rid, previous[0], stamp)
                    break
                seen[rid] = (stamp, page if page is not None else previous[1] if previous else None, typ)
            if conflict:
                self.db.execute('INSERT INTO conflicts VALUES(?,?,?)', conflict)
                self.db.execute('UPDATE state SET generation=generation+1')
            else:
                for rid, (stamp, page, typ) in seen.items():
                    old = self.db.execute('SELECT page_id FROM revisions WHERE revision_id=?', (rid,)).fetchone()
                    if old is None:
                        self.db.execute('INSERT INTO revisions VALUES(?,?,?,?)', (rid, stamp, page, typ))
                        self.db.execute('INSERT INTO minutes VALUES(?,1) ON CONFLICT(minute) '
                                        'DO UPDATE SET count=count+1', (stamp // 60_000_000 * 60_000_000,))
                    elif old[0] is None and page is not None:
                        self.db.execute('UPDATE revisions SET page_id=? WHERE revision_id=?', (page, rid))
                    if stamp < tx and (old is None or (old[0] is None and page is not None)):
                        self.db.execute('INSERT OR IGNORE INTO invalidations VALUES(?,?)', (rid, stamp))
                self.db.execute('UPDATE offsets SET next_offset=? WHERE topic=? AND partition=?',
                                (end_offset, topic, partition))
                self.db.execute('UPDATE state SET generation=generation+1')
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        if conflict:
            raise Conflict('revision identity mismatch')
