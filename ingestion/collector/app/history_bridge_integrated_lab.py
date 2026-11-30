"""Synthetic Bridge/ContinuityStore exercise with owned files and fake pages only.

No caller-provided paths, sessions or Wikimedia calls are accepted. Attempt IDs
and receipts test crash-safe transaction shape, not authenticity or coverage.
"""
import sqlite3
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from ingestion.collector.app.history_bridge import Bridge, _iso, _lock_writer
from ingestion.collector.app.history_continuity import _seconds
from ingestion.collector.app.history_continuity_integrated_lab import IntegratedLab


class SyntheticSession:
    def __init__(self, pages):
        if not isinstance(pages, (tuple, list)):
            raise ValueError('synthetic pages required')
        self.pages = iter(pages)
        self.requests = []

    def get(self, _url, **kwargs):
        self.requests.append(kwargs)
        return _SyntheticResponse(next(self.pages))


class _SyntheticResponse:
    def __init__(self, data):
        self._data = data

    def raise_for_status(self):
        pass

    def json(self):
        return self._data


class BridgeLab:
    def __init__(self, lab):
        if type(lab) is not IntegratedLab:
            raise ValueError('owned integrated lab required')
        self.lab = lab
        self._coordinator_path = Path(self.lab._temp.name) / 'attempt-coordinator'
        self.lab.store.db.execute('CREATE TABLE IF NOT EXISTS lab_attempts ('
                                  'attempt TEXT PRIMARY KEY, start REAL NOT NULL, end REAL NOT NULL, '
                                  'status TEXT NOT NULL, started INTEGER NOT NULL CHECK(started IN (0,1)))')
        self.lab.store.db.commit()

    def _path(self, attempt):
        if not isinstance(attempt, str) or len(attempt) != 32 or any(c not in '0123456789abcdef' for c in attempt):
            raise ValueError('invalid synthetic attempt')
        return Path(self.lab._temp.name) / ('stage-' + attempt + '.sqlite')

    def _bounds(self, attempt):
        self._path(attempt)
        row = self.lab.store.db.execute("SELECT start,end FROM lab_attempts WHERE attempt=? AND status='active'",
                                       (attempt,)).fetchone()
        if row is None:
            raise ValueError('inactive synthetic attempt')
        return tuple(datetime.fromtimestamp(value, timezone.utc) for value in row)

    def _check_old_conflicts(self):
        attempts = self.lab.store.db.execute('SELECT attempt,started FROM lab_attempts').fetchall()
        for attempt, started in attempts:
            path = self._path(attempt)
            if not path.exists():
                if started:
                    raise ValueError('synthetic stage missing')
                continue
            try:
                with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)) as db:
                    exists = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                        "AND name='bridge_conflict'").fetchone()
                    if not exists or db.execute('SELECT 1 FROM bridge_conflict LIMIT 1').fetchone():
                        raise ValueError('synthetic source conflict or stage invalid')
            except sqlite3.Error:
                raise ValueError('synthetic stage unavailable') from None

    def new_attempt(self, start, end):
        with closing(_lock_writer(self._coordinator_path)):
            return self._new_attempt(start, end)

    def _new_attempt(self, start, end):
        start_seconds, end_seconds = _seconds(start), _seconds(end)
        self._check_old_conflicts()
        with self.lab.store._transaction():
            self.lab._check()
            gaps = self.lab.store.db.execute('SELECT start,end FROM lab_gaps').fetchall()
            if (len(gaps) != 1 or gaps[0][0] != start_seconds
                    or self.lab.store._state('enwiki')[1] != start_seconds
                    or not start_seconds < end_seconds <= min(gaps[0][1], start_seconds + 300)):
                raise ValueError('invalid synthetic attempt interval')
            attempt = uuid.uuid4().hex
            self.lab.store.db.execute("UPDATE lab_attempts SET status='superseded' WHERE status='active'")
            self.lab.store.db.execute('INSERT INTO lab_attempts VALUES(?,?,?,?,0)',
                                      (attempt, start_seconds, end_seconds, 'active'))
        return attempt

    def fetch_page(self, attempt, session):
        if type(session) is not SyntheticSession:
            raise ValueError('synthetic session required')
        with closing(_lock_writer(self._coordinator_path)):
            return self._fetch_page(attempt, session)

    def _fetch_page(self, attempt, session):
        start, end = self._bounds(attempt)
        path = self._path(attempt)
        started = self.lab.store.db.execute('SELECT started FROM lab_attempts WHERE attempt=?', (attempt,)).fetchone()[0]
        if started and not path.is_file():
            raise ValueError('synthetic stage missing')
        if not started:
            with self.lab.store._transaction():
                self.lab.store.db.execute('UPDATE lab_attempts SET started=1 WHERE attempt=?', (attempt,))
        with Bridge(path, 'enwiki', start, end, session, track_conflicts=True) as bridge:
            return bridge.step()

    def commit(self, attempt):
        with closing(_lock_writer(self._coordinator_path)):
            return self._commit(attempt)

    def _commit(self, attempt):
        start, end = self._bounds(attempt)
        path = self._path(attempt)
        if not path.is_file():
            raise ValueError('synthetic stage missing')
        with Bridge(path, 'enwiki', start, end, SyntheticSession([]), track_conflicts=True) as bridge:
            bridge.db.execute('BEGIN')
            try:
                run = bridge.db.execute('SELECT wiki,start,end,cursor,complete,missing FROM run').fetchall()
                if (run != [('enwiki', _iso(start), _iso(end), None, 1, 0)]
                        or bridge.db.execute('SELECT 1 FROM bridge_conflict LIMIT 1').fetchone()):
                    raise ValueError('synthetic stage incomplete or conflicted')
                rows = []
                for wiki, revision, timestamp, event_type in bridge.db.execute(
                        'SELECT wiki,revision_id,event_time,event_type FROM revisions ORDER BY revision_id'):
                    if wiki != 'enwiki' or event_type not in {'edit', 'new'}:
                        raise ValueError('invalid synthetic stage row')
                    rows.append({'wiki': wiki, 'revision_id': revision,
                                 'event_time': datetime.fromisoformat(timestamp.replace('Z', '+00:00')),
                                 'page_id': None})
                self.lab.repair(start, end, rows, complete=True, attempt_id=attempt)
            finally:
                bridge.db.rollback()
