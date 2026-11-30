"""Incrementally bridge RecentChanges into a separate continuity store."""

import hashlib
import os
import re
import sqlite3
import tempfile
import uuid
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

from ingestion.collector.app.history_bridge import (
    Bridge,
    BridgeConflict,
    BridgeError,
    _iso,
    _lock_writer,
    _publish_database,
    _utc,
    acquire_api_lock,
    defer_api,
    retry_delay,
)
from ingestion.collector.app.history_continuity import ContinuityConflict

APPLICATION_ID = 1464875859


def utc_now():
    return datetime.now(timezone.utc)


def _stamp(value):
    if not isinstance(value, (str, datetime)):
        raise ValueError('timestamp requires a UTC-compatible datetime')
    return _utc(datetime.fromisoformat(value.replace('Z', '+00:00')) if isinstance(value, str) else value)


def _initialize(path):
    fd, name = tempfile.mkstemp(prefix='.continuity-worker-', suffix='.sqlite', dir=path.parent)
    os.close(fd)
    try:
        with closing(sqlite3.connect(name)) as db:
            db.executescript(f'''
                PRAGMA application_id={APPLICATION_ID};
                PRAGMA user_version=2;
                CREATE TABLE pending (
                    wiki TEXT PRIMARY KEY, scope_start TEXT NOT NULL,
                    frontier TEXT NOT NULL, query_start TEXT NOT NULL,
                    query_end TEXT NOT NULL, next_attempt TEXT
                );
                CREATE TABLE blocked (wiki TEXT PRIMARY KEY, reason TEXT NOT NULL);
            ''')
            db.commit()
        _publish_database(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


class ContinuityWorker:
    """One writer; each step requests at most one page and persists its checkpoint."""

    def __init__(self, directory, store, session, *, clock=utc_now, interval_minutes=5,
                 overlap_minutes=5, settle_minutes=2, api_lock_dir=None, page_ids=False, drain=False,
                 attempt_ids=False):
        if type(page_ids) is not bool or type(drain) is not bool or type(attempt_ids) is not bool:
            raise ValueError('page_ids must be boolean')
        if attempt_ids and page_ids:
            raise ValueError('attempt mode with page IDs is not supported')
        self.attempt_ids = attempt_ids
        self._attempt_ids_mode = attempt_ids
        self.drain = drain
        metadata_only = getattr(store, 'experimental_metadata_only_page_id', None if page_ids else False)
        if type(metadata_only) is not bool or (metadata_only and not page_ids):
            raise ValueError('invalid metadata policy for worker mode')
        metadata_policy_version = 1 if metadata_only else 0
        self._metadata_only_page_id = metadata_only
        self._page_ids_mode = page_ids
        for value in (interval_minutes, overlap_minutes, settle_minutes):
            if type(value) is not int or value < 1:
                raise ValueError('interval settings must be positive integers')
        self.directory = Path(directory).resolve()
        self.directory.mkdir(parents=True, exist_ok=True)
        self.api_lock_dir = Path(api_lock_dir).resolve() if api_lock_dir else self.directory
        self.api_lock_dir.mkdir(parents=True, exist_ok=True)
        self.store, self.session, self.clock, self.page_ids = store, session, clock, page_ids
        self.counters = {'api_pages': 0, 'bridge_rows': 0}
        self.interval = timedelta(minutes=interval_minutes)
        self.overlap = timedelta(minutes=overlap_minutes)
        self.settle = timedelta(minutes=settle_minutes)
        self.lock = _lock_writer(self.directory / 'continuity-worker')
        self.db = None
        try:
            path = self.directory / 'worker.sqlite'
            if not path.exists():
                _initialize(path)
            self.db = sqlite3.connect(path.as_uri() + '?mode=rw', uri=True)
            version = self.db.execute('PRAGMA user_version').fetchone()[0]
            if (self.db.execute('PRAGMA application_id').fetchone()[0] != APPLICATION_ID
                    or version not in {1, 2, 3, 4, 5}
                    or [row[1] for row in self.db.execute('PRAGMA table_info(pending)')]
                    != ['wiki', 'scope_start', 'frontier', 'query_start', 'query_end', 'next_attempt']):
                raise ValueError('invalid worker state')
            # Refuse mode switches before restoring fences, migrating worker
            # metadata, or changing the canonical store.
            if version == 3:
                raise ValueError('worker metadata policy is unknown')
            if version == 5 and not attempt_ids:
                raise ValueError('worker requires attempt ID mode')
            if attempt_ids and version in {3, 4}:
                raise ValueError('incompatible worker mode')
            if attempt_ids and version in {1, 2} and self.db.execute('SELECT 1 FROM pending LIMIT 1').fetchone():
                raise ValueError('legacy pending interval blocks attempt mode')
            if attempt_ids and version != 5:
                canonical = getattr(self.store, 'db', None)
                if (canonical is None or canonical.execute('PRAGMA user_version').fetchone() != (2,)
                        or canonical.execute('SELECT 1 FROM reconciliation_fences LIMIT 1').fetchone()
                        or canonical.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone()):
                    raise ValueError('canonical state blocks attempt mode')
            if version == 5 and ([row[1] for row in self.db.execute('PRAGMA table_info(attempts)')]
                                 != ['wiki', 'attempt_id', 'started']):
                raise ValueError('invalid attempt state')
            if version == 5:
                attempts = self.db.execute('SELECT wiki,attempt_id,started FROM attempts').fetchall()
                pending_wikis = {row[0] for row in self.db.execute('SELECT wiki FROM pending')}
                if (len(attempts) != len(pending_wikis) or {row[0] for row in attempts} != pending_wikis
                        or any(not isinstance(row[1], str) or not re.fullmatch(r'[0-9a-f]{32}', row[1])
                               or row[2] not in (0, 1)
                               for row in attempts)):
                    raise ValueError('invalid pending attempt identity')
            if version == 4 and (not page_ids or
                    [row[1] for row in self.db.execute('PRAGMA table_info(page_id_mode)')]
                    != ['enabled', 'metadata_policy_version'] or self.db.execute(
                        'SELECT enabled,metadata_policy_version FROM page_id_mode').fetchall()
                    != [(1, metadata_policy_version)]):
                raise ValueError('worker page ID mode or metadata policy mismatch')
            if version in {1, 2} and page_ids and self.db.execute('SELECT 1 FROM pending LIMIT 1').fetchone():
                raise ValueError('legacy pending interval blocks page ID mode')
            if self.db.execute('PRAGMA journal_mode=WAL').fetchone()[0].lower() != 'wal':
                raise ValueError('worker state requires WAL')
            self.db.execute('PRAGMA synchronous=FULL')
            if version == 1:
                with self.db:
                    self.db.execute('BEGIN IMMEDIATE')
                    self.db.execute('CREATE TABLE blocked (wiki TEXT PRIMARY KEY, reason TEXT NOT NULL)')
                    self.db.execute('PRAGMA user_version=2')
                version = 2
            if [row[1] for row in self.db.execute('PRAGMA table_info(blocked)')] != ['wiki', 'reason']:
                raise ValueError('invalid worker block state')
            if attempt_ids and version != 5:
                with self.db:
                    self.db.execute('BEGIN IMMEDIATE')
                    if (self.db.execute('SELECT 1 FROM pending LIMIT 1').fetchone()
                            or self.db.execute('SELECT 1 FROM blocked LIMIT 1').fetchone()):
                        raise ValueError('legacy worker is not ready for attempt mode')
                    self.db.execute('CREATE TABLE attempts (wiki TEXT PRIMARY KEY, attempt_id TEXT NOT NULL UNIQUE, '
                                    'started INTEGER NOT NULL CHECK(started IN (0,1)))')
                    self.db.execute('PRAGMA user_version=5')
                version = 5
            if version != 4 and page_ids:
                with self.db:
                    self.db.execute('BEGIN IMMEDIATE')
                    if self.db.execute('SELECT 1 FROM pending LIMIT 1').fetchone():
                        raise ValueError('legacy pending interval blocks page ID mode')
                    self.db.execute('CREATE TABLE page_id_mode (enabled INTEGER NOT NULL CHECK(enabled=1), '
                                    'metadata_policy_version INTEGER NOT NULL CHECK(metadata_policy_version IN (0,1)))')
                    self.db.execute('INSERT INTO page_id_mode VALUES (1,?)', (metadata_policy_version,))
                    self.db.execute('PRAGMA user_version=4')
            self._restore_pending_fences()
        except BaseException:
            if self.db is not None:
                self.db.close()
            self.lock.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        try:
            self.db.close()
        finally:
            self.lock.close()

    def _check_metadata_policy(self):
        if type(self.attempt_ids) is not bool or self.attempt_ids != self._attempt_ids_mode:
            raise ValueError('worker attempt ID mode changed')
        if type(self.page_ids) is not bool or self.page_ids != self._page_ids_mode:
            raise ValueError('worker page ID mode changed')
        current = getattr(self.store, 'experimental_metadata_only_page_id', None if self._page_ids_mode else False)
        if type(current) is not bool or current != self._metadata_only_page_id:
            raise ValueError('worker metadata policy changed')

    def _pending(self, wiki, scope, tx, now):
        self._check_metadata_policy()
        current = self.db.execute('SELECT scope_start,frontier,query_start,query_end,next_attempt '
                                  'FROM pending WHERE wiki=?', (wiki,)).fetchone()
        if current and (_stamp(current[0]), _stamp(current[1])) != (scope, tx):
            with self.db:
                self.db.execute('DELETE FROM pending WHERE wiki=?', (wiki,))
                if self.attempt_ids:
                    self.db.execute('DELETE FROM attempts WHERE wiki=?', (wiki,))
            current = None
        if current is None:
            end = min(tx + self.interval, now - self.settle)
            if end <= tx:
                return None
            start = max(scope, tx - self.overlap)
            with self.db:
                self.db.execute('INSERT INTO pending VALUES(?,?,?,?,?,NULL)',
                                (wiki, _iso(scope), _iso(tx), _iso(start), _iso(end)))
                if self.attempt_ids:
                    self.db.execute('INSERT INTO attempts VALUES(?,?,0)', (wiki, uuid.uuid4().hex))
            current = (_iso(scope), _iso(tx), _iso(start), _iso(end), None)
        return current

    def _stale_pending_fenced(self, wiki, scope, tx):
        """Do not replace a stale checkpoint if its fence blocks the new interval."""
        pending = self.db.execute('SELECT scope_start,frontier,query_end FROM pending WHERE wiki=?', (wiki,)).fetchone()
        store_db = getattr(self.store, 'db', None)
        if not pending or (_stamp(pending[0]), _stamp(pending[1])) == (scope, tx) or store_db is None:
            return False
        fence = store_db.execute('SELECT frontier,query_start,query_end FROM reconciliation_fences '
                                 'WHERE wiki=?', (wiki,)).fetchone()
        if not fence:
            # A frontier past a stale interval end does not prove its commit:
            # preserve the checkpoint until the overlap can be reconciled.
            if tx >= _stamp(pending[2]):
                self.store.hold_reconciliation(wiki)
                return True
            return False
        frontier, start, end = fence
        tx_seconds = tx.timestamp()
        query_start = max(scope, tx - self.overlap).timestamp()
        return (query_start > start or (frontier != tx_seconds and tx_seconds > frontier)
                or (frontier == tx_seconds and end != frontier))

    def retry_seconds(self, wiki):
        row = self.db.execute('SELECT next_attempt FROM pending WHERE wiki=?', (wiki,)).fetchone()
        if not row or not row[0]:
            return 0
        return max(0, (_stamp(row[0]) - _utc(self.clock())).total_seconds())

    def drain_state(self, wiki):
        """Inspect readiness without creating or discarding a pending interval."""
        self._check_metadata_policy()
        if wiki not in {'enwiki', 'viwiki'}:
            raise ValueError('unsupported wiki')
        if (self.db.execute('SELECT 1 FROM blocked WHERE wiki=?', (wiki,)).fetchone()
                or self._recover_pending_block(wiki)
                or self.store.db.execute('SELECT 1 FROM conflicts WHERE wiki=? LIMIT 1', (wiki,)).fetchone()):
            return 'drain_blocked'
        pending = self.db.execute('SELECT scope_start,frontier FROM pending WHERE wiki=?', (wiki,)).fetchone()
        if pending:
            scope, tx = map(_stamp, self.store.frontier(wiki))
            if (_stamp(pending[0]), _stamp(pending[1])) != (scope, tx):
                return 'drain_blocked'
            return 'drain_pending'
        if self.store.db.execute('SELECT 1 FROM reconciliation_fences WHERE wiki=? LIMIT 1', (wiki,)).fetchone():
            return 'drain_blocked'
        return 'drain_ready'

    def _mark_blocked(self, wiki):
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO blocked VALUES(?,?)', (wiki, 'source_conflict'))

    def _stage_path(self, wiki, start_text, end_text, *, legacy=False, page_ids=None):
        self._check_metadata_policy()
        if self.attempt_ids and not legacy and page_ids is None:
            row = self.db.execute('SELECT attempt_id FROM attempts WHERE wiki=?', (wiki,)).fetchone()
            if not row or not re.fullmatch(r'[0-9a-f]{32}', row[0]):
                raise ValueError('missing or invalid attempt identity')
            return self.directory / ('attempt-v1-' + row[0] + '.sqlite')
        identity = '\0'.join((wiki, start_text, end_text)).encode()
        use_page_ids = self.page_ids if page_ids is None else page_ids
        prefix = '' if legacy else 'tracked-pageid-v1-' if use_page_ids else 'tracked-v2-'
        return self.directory / (prefix + hashlib.sha256(identity).hexdigest() + '.sqlite')

    def _recover_pending_block(self, wiki):
        self._check_metadata_policy()
        pending = self.db.execute('SELECT query_start,query_end FROM pending WHERE wiki=?',
                                  (wiki,)).fetchone()
        if not pending:
            return False
        stages = [self._stage_path(wiki, *pending, legacy=legacy, page_ids=page_ids)
                  for legacy, page_ids in ((True, False), (False, False), (False, True))]
        if self.attempt_ids:
            stages.append(self._stage_path(wiki, *pending))
        for stage in stages:
            if not stage.is_file():
                continue
            with closing(sqlite3.connect(stage.as_uri() + '?mode=ro', uri=True)) as db:
                db.execute('PRAGMA query_only=ON')
                present = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                     "AND name='bridge_conflict'").fetchone()
                if present and db.execute('SELECT 1 FROM bridge_conflict WHERE id=1').fetchone():
                    self.store.hold_reconciliation(wiki)
                    self._mark_blocked(wiki)
                    return True
        return False

    def _restore_pending_fences(self):
        self._check_metadata_policy()
        # Old worker states may predate canonical fencing. Recover before serving.
        blocked = {row[0] for row in self.db.execute('SELECT wiki FROM blocked')}
        for wiki in blocked:
            self.store.hold_reconciliation(wiki)
        pending = list(self.db.execute('SELECT wiki,scope_start,frontier,query_start,query_end FROM pending'))
        for wiki, scope_text, frontier_text, start_text, end_text in pending:
            if self._recover_pending_block(wiki) or wiki in blocked:
                self.store.hold_reconciliation(wiki)
                continue
            scope, tx = map(_stamp, self.store.frontier(wiki))
            start, end = _stamp(start_text), _stamp(end_text)
            if self.drain and (_stamp(scope_text), _stamp(frontier_text)) != (scope, tx):
                self.store.hold_reconciliation(wiki)
                continue
            if (_stamp(scope_text), _stamp(frontier_text)) != (scope, tx) and tx >= end:
                if self._stale_pending_fenced(wiki, scope, tx):
                    continue
            if (_stamp(scope_text), _stamp(frontier_text)) != (scope, tx) and tx < end:
                if self._stale_pending_fenced(wiki, scope, tx):
                    continue
                replacement = self._pending(wiki, scope, tx, _utc(self.clock()))
                if replacement is None:
                    self.store.hold_reconciliation(wiki)
                    continue
                start, end = _stamp(replacement[2]), _stamp(replacement[3])
            if end > tx:
                self.store.begin_reconciliation(wiki, frontier=tx,
                                                query_start=max(scope, min(start, tx)), query_end=end)

    def reuse_bridge(self, wiki, path, *, receipt=None):
        self._check_metadata_policy()
        if self.page_ids:
            raise ValueError('legacy bridge receipt does not bind page IDs')
        if wiki not in {'enwiki', 'viwiki'}:
            raise ValueError('unsupported wiki')
        if (self.db.execute('SELECT 1 FROM blocked WHERE wiki=?', (wiki,)).fetchone()
                or self._recover_pending_block(wiki)):
            return 'reconciliation'
        pending = self.db.execute('SELECT query_start,query_end FROM pending WHERE wiki=?', (wiki,)).fetchone()
        if pending and self._stage_path(wiki, *pending, legacy=True).is_file():
            return 'pending'
        scope, tx = map(_stamp, self.store.frontier(wiki))
        now = _utc(self.clock())
        path = Path(path).resolve()
        if not path.is_file() or now < tx or tx < scope:
            raise ValueError('invalid bridge source or continuity frontier')
        with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as source:
            source.execute('PRAGMA query_only=ON')
            source.execute('BEGIN')
            runs = source.execute('SELECT id,wiki,start,end,complete,missing FROM run').fetchall()
            if len(runs) != 1:
                raise ValueError('bridge must have exactly one run')
            identity, source_wiki, start_text, end_text, complete, missing = runs[0]
            start, end = _stamp(start_text), _stamp(end_text)
            if (identity != 1 or source_wiki != wiki or complete != 1 or missing != 0
                    or start >= end or start > tx or end > now):
                raise ValueError('bridge is not a complete contiguous source')
            if (not isinstance(receipt, dict) or receipt.get('wiki') != wiki
                    or _stamp(receipt.get('start')) != start or _stamp(receipt.get('end')) != end
                    or type(receipt.get('rows')) is not int or receipt['rows'] < 0
                    or not isinstance(receipt.get('logical_sha256'), str)
                    or not re.fullmatch(r'[0-9a-f]{64}', receipt['logical_sha256'])):
                raise ValueError('bridge has no matching passing audit receipt')
            if end <= tx:
                return 'bridge_current'

            self.store.begin_reconciliation(wiki, frontier=tx, query_start=max(scope, start), query_end=end)

            digest, count, previous = hashlib.sha256(), 0, None
            for row_wiki, revision, stamp_text, event_type in source.execute(
                    'SELECT wiki,revision_id,event_time,event_type FROM revisions ORDER BY wiki,revision_id'):
                stamp = _stamp(stamp_text)
                key = row_wiki, revision
                if (row_wiki != wiki or event_type not in {'edit', 'new'}
                        or type(revision) is not int or not 0 < revision < 2**63
                        or not start <= stamp < end or (previous is not None and key <= previous)):
                    raise ValueError('invalid bridge revision')
                digest.update(f'{wiki}\t{revision}\t{stamp.isoformat(timespec="microseconds")}\n'.encode('ascii'))
                count += 1
                previous = key
            if count != receipt['rows'] or digest.hexdigest() != receipt['logical_sha256']:
                raise ValueError('bridge does not match audit receipt')

            def rows():
                for row_wiki, revision, stamp_text, event_type in source.execute(
                        'SELECT wiki,revision_id,event_time,event_type FROM revisions'):
                    stamp = _stamp(stamp_text)
                    if (row_wiki != wiki or event_type not in {'edit', 'new'}
                            or type(revision) is not int or not 0 < revision < 2**63
                            or not start <= stamp < end):
                        raise ValueError('invalid bridge revision')
                    if stamp >= scope:
                        self.counters['bridge_rows'] += 1
                        yield {'wiki': wiki, 'revision_id': revision,
                               'event_time': stamp, 'page_id': None}

            try:
                self._check_metadata_policy()
                self.store.commit_interval(wiki, tx, end, rows(), missing=0, complete=True)
            except ContinuityConflict:
                return 'reconciliation'
        return 'bridge_advanced'

    def step(self, wiki):
        self._check_metadata_policy()
        if wiki not in {'enwiki', 'viwiki'}:
            raise ValueError('unsupported wiki')
        if self.db.execute('SELECT 1 FROM blocked WHERE wiki=?', (wiki,)).fetchone():
            return 'reconciliation'
        if self._recover_pending_block(wiki):
            return 'reconciliation'
        scope, tx = map(_stamp, self.store.frontier(wiki))
        now = _utc(self.clock())
        if now < tx or tx < scope:
            raise ValueError('invalid continuity clock or frontier')
        if self._stale_pending_fenced(wiki, scope, tx):
            return 'reconciliation'
        pending = self._pending(wiki, scope, tx, now)
        if pending is None:
            return 'waiting'
        _, _, start_text, end_text, next_attempt = pending
        start, end = _stamp(start_text), _stamp(end_text)
        self.store.begin_reconciliation(wiki, frontier=tx, query_start=start, query_end=end)
        if next_attempt and now < _stamp(next_attempt):
            return 'retry'
        stage = self._stage_path(wiki, start_text, end_text)
        if self.attempt_ids:
            started = self.db.execute('SELECT started FROM attempts WHERE wiki=?', (wiki,)).fetchone()
            if not started or (started[0] and not stage.is_file()) or (not started[0] and stage.exists()):
                self.store.hold_reconciliation(wiki)
                raise ValueError('missing or unexpected attempt stage')
            if not started[0]:
                with self.db:
                    self.db.execute('UPDATE attempts SET started=1 WHERE wiki=?', (wiki,))
        with Bridge(stage, wiki, start, end, self.session, track_conflicts=True, page_ids=self.page_ids) as bridge:
            if bridge.conflicted:
                self._mark_blocked(wiki)
                return 'reconciliation'
            if not bridge.complete:
                if start <= now - timedelta(days=29):
                    return 'snapshot_required'
                try:
                    try:
                        lock = acquire_api_lock(self.api_lock_dir / '.wikipulse-wikimedia-api',
                                                now=now)
                    except BridgeError as exc:
                        delay = exc.retry_after if exc.retry_after is not None else retry_delay(exc)
                        with self.db:
                            self.db.execute('UPDATE pending SET next_attempt=? WHERE wiki=?',
                                            (_iso(now + timedelta(seconds=float(delay))), wiki))
                        return 'retry'
                    with lock:
                        try:
                            bridge.step()
                            self.counters['api_pages'] += 1
                            defer_api(lock, _utc(self.clock()) + timedelta(seconds=12))
                        except BridgeConflict:
                            raise
                        except (BridgeError, requests.RequestException, ValueError, OSError) as exc:
                            defer_api(lock, now + timedelta(seconds=retry_delay(exc)))
                            raise
                except BridgeConflict:
                    self._mark_blocked(wiki)
                    return 'reconciliation'
                except (BridgeError, requests.RequestException, ValueError, OSError) as exc:
                    with self.db:
                        self.db.execute('UPDATE pending SET next_attempt=? WHERE wiki=?',
                                        (_iso(now + timedelta(seconds=retry_delay(exc))), wiki))
                    return 'retry'
            if not bridge.complete:
                return 'pending'
            # Pin one read snapshot covering header, conflict marker, schema and
            # all rows while the canonical transaction consumes the generator.
            bridge.db.execute('BEGIN')
            try:
                runs = bridge.db.execute('SELECT id,wiki,start,end,cursor,complete,missing FROM run').fetchall()
                expected = ['wiki', 'revision_id', 'event_time', 'event_type']
                if self.page_ids:
                    expected.append('page_id')
                if (len(runs) != 1 or runs[0][:4] != (1, wiki, _iso(start), _iso(end))
                        or runs[0][4] is not None or runs[0][5] != 1
                        or type(runs[0][6]) is not int or runs[0][6] < 0
                        or bridge.db.execute('PRAGMA user_version').fetchone()[0] != (2 if self.page_ids else 0)
                        or [row[1] for row in bridge.db.execute('PRAGMA table_info(revisions)')] != expected):
                    raise ValueError('invalid stage header or schema')
                if bridge.conflicted:
                    self._mark_blocked(wiki)
                    return 'reconciliation'
                if runs[0][6]:
                    return 'missing_revision'
                columns = 'wiki,revision_id,event_time,event_type' + (',page_id' if self.page_ids else '')
                def checked_rows():
                    for row in bridge.db.execute(f'SELECT {columns} FROM revisions ORDER BY revision_id'):
                        source_wiki, rid, stamp, event_type = row[:4]
                        page = row[4] if self.page_ids else None
                        if (source_wiki != wiki or event_type not in {'edit', 'new'}
                                or type(rid) is not int or not 0 < rid < 2**63
                                or (page is not None and (type(page) is not int or not 0 < page < 2**63))
                                or not start <= _stamp(stamp) < end):
                            raise ValueError('invalid staged revision')
                        yield {'revision_id': rid, 'event_time': stamp, 'page_id': page}
                try:
                    self._check_metadata_policy()
                    self.store.commit_interval(wiki, tx, end, checked_rows(), missing=0, complete=True)
                except ContinuityConflict:
                    return 'reconciliation'
            finally:
                bridge.db.rollback()
        with self.db:
            self.db.execute('DELETE FROM pending WHERE wiki=? AND frontier=? AND query_end=?',
                            (wiki, _iso(tx), end_text))
            if self.attempt_ids and not self.db.execute('SELECT 1 FROM pending WHERE wiki=?', (wiki,)).fetchone():
                self.db.execute('DELETE FROM attempts WHERE wiki=?', (wiki,))
        return 'advanced'
