"""Private, single-writer collector state; observations do not establish coverage."""

import hashlib
import json
import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path


class CheckpointError(Exception):
    """State cannot safely be used; never fall back to the current stream."""


def utc_now():
    return datetime.now(timezone.utc).isoformat()


class Checkpoint:
    def __init__(self, path, *, source, broker, topic, run_id):
        self.lock = threading.RLock()
        self.failed = False
        self.connection = None
        identity = hashlib.sha256(json.dumps(
            [source, broker, topic, run_id], ensure_ascii=True).encode()).hexdigest()
        path = Path(path)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            if path.is_symlink():
                raise CheckpointError('Invalid checkpoint file')
            try:
                descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                created = False
            else:
                os.close(descriptor)
                created = True
            self.connection = sqlite3.connect(path, timeout=0, check_same_thread=False)
            self.connection.execute('PRAGMA locking_mode=EXCLUSIVE')
            self.connection.execute('PRAGMA synchronous=FULL')
            if self.connection.execute('PRAGMA journal_mode').fetchone() != ('delete',):
                raise CheckpointError('Unsupported checkpoint journal mode')
            self.connection.execute('BEGIN EXCLUSIVE')
            if created:
                self.connection.execute('PRAGMA user_version=1')
                self.connection.execute('CREATE TABLE state (id INTEGER PRIMARY KEY CHECK(id=1), '
                                        'identity TEXT NOT NULL, cursor TEXT, acked_at TEXT, '
                                        'heartbeat_at TEXT NOT NULL)')
                self.connection.execute('CREATE TABLE observations (id INTEGER PRIMARY KEY, '
                                        'kind TEXT NOT NULL, observed_at TEXT NOT NULL, '
                                        'previous_heartbeat_at TEXT NOT NULL)')
                self.connection.execute('INSERT INTO state VALUES (1, ?, NULL, NULL, ?)',
                                        (identity, utc_now()))
            if self.connection.execute('PRAGMA user_version').fetchone() != (1,):
                raise CheckpointError('Unsupported checkpoint version')
            rows = self.connection.execute(
                'SELECT id, identity, cursor, heartbeat_at, acked_at FROM state').fetchall()
            if len(rows) != 1 or rows[0][:2] != (1, identity):
                raise CheckpointError('Checkpoint identity mismatch')
            self.cursor = rows[0][2]
            self._validate_cursor(self.cursor)
            try:
                for timestamp in (rows[0][3], rows[0][4]):
                    if timestamp is not None and datetime.fromisoformat(timestamp).utcoffset() != (
                            timezone.utc.utcoffset(None)):
                        raise ValueError
            except (TypeError, ValueError, OverflowError):
                raise CheckpointError('Invalid checkpoint timestamp') from None
            self.connection.execute('SELECT kind, observed_at, previous_heartbeat_at '
                                    'FROM observations LIMIT 0')
            self.connection.commit()
            self.observe('start' if created else 'restart')
        except (OSError, sqlite3.Error, CheckpointError):
            if self.connection is not None:
                self.connection.close()
            raise CheckpointError('Checkpoint unavailable or invalid') from None

    @staticmethod
    def _validate_cursor(cursor):
        if cursor is not None and (not isinstance(cursor, str) or len(cursor) > 65536
                                   or any(char in cursor for char in '\r\n\x00')):
            raise CheckpointError('Invalid checkpoint cursor')

    def check(self):
        if self.failed:
            raise CheckpointError('Checkpoint failed')

    def _write(self, statements):
        with self.lock:
            self.check()
            try:
                with self.connection:
                    for statement, parameters in statements:
                        self.connection.execute(statement, parameters)
            except sqlite3.Error:
                self.failed = True
                raise CheckpointError('Checkpoint write failed') from None

    def save(self, cursor, *, acked=True):
        with self.lock:
            try:
                self._validate_cursor(cursor)
            except CheckpointError:
                self.failed = True
                raise
            now = utc_now()
            self._write([('UPDATE state SET cursor=?, acked_at=CASE WHEN ? THEN ? ELSE acked_at END, '
                          'heartbeat_at=? WHERE id=1', (cursor, acked, now, now))])
            self.cursor = cursor

    def heartbeat(self):
        with self.lock:
            self._write([('UPDATE state SET heartbeat_at=? WHERE id=1', (utc_now(),))])

    def observe(self, kind):
        with self.lock:
            now = utc_now()
            self._write([
                ('INSERT INTO observations (kind, observed_at, previous_heartbeat_at) '
                 'SELECT ?, ?, heartbeat_at FROM state WHERE id=1', (kind, now)),
                ('UPDATE state SET heartbeat_at=? WHERE id=1', (now,)),
            ])

    def close(self):
        with self.lock:
            self.connection.close()
