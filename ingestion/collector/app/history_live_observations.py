"""Opt-in observations of collector transport, not evidence of coverage."""
import hashlib
import json
import sqlite3
import threading
from time import monotonic
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from ingestion.collector.app.checkpoint import CheckpointError
from ingestion.collector.app.history_bridge import BridgeError, _lock_writer


def _identity(source, broker, topic, run_id):
    if any(not isinstance(value, str) or not value for value in (source, broker, topic, run_id)):
        raise CheckpointError('invalid observations identity')
    return hashlib.sha256(json.dumps([source, broker, topic, run_id]).encode()).hexdigest()


def _valid_epoch(value):
    return value is None or (isinstance(value, str) and len(value) == 32
                             and all(char in '0123456789abcdef' for char in value))


def validate_ack_transition(previous, current):
    """Reject rollback, mutation, and reuse of an already imported ACK marker."""
    if (previous['closed'] or previous['connected_at'] != current['connected_at']
            or current['ack_id'] < previous['ack_id'] or current['marker_at'] < previous['marker_at']
            or current['recorded_at'] < previous['recorded_at']
            or not set(previous['vector']).issubset(current['vector'])
            or any(current['vector'][part] < offset for part, offset in previous['vector'].items())):
        raise ValueError('collector ACK regression')
    same_id = current['ack_id'] == previous['ack_id']
    if ((same_id and any(current[key] != previous[key] for key in
                         ('marker', 'marker_at', 'recorded_at', 'vector')))
            or (not same_id and current['marker'] == previous['marker'])):
        raise ValueError('collector ACK regression')


def validate_observation_transition(previous, current):
    """A new connected epoch requires a later durable connection observation."""
    if current['observation_id'] < previous['observation_id']:
        raise ValueError('collector observation regression')
    if (current['observation_id'] == previous['observation_id'] and previous['epoch'] is not None
            and current['epoch'] is not None and previous['epoch'] != current['epoch']):
        raise ValueError('collector epoch changed without connection observation')


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate vector partition')
        result[key] = value
    return result


def read_epoch_snapshot(path, *, source, broker, topic, run_id):
    """Read one identity/epoch snapshot; liveness and source provenance remain unknown."""
    identity = _identity(source, broker, topic, run_id)
    path = Path(path)
    if path.is_symlink() or not path.is_file():
        raise CheckpointError('observations unavailable')
    try:
        with sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=5) as db:
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            version = db.execute('PRAGMA user_version').fetchone()
            if (db.execute('PRAGMA application_id').fetchone() != (LiveObservations.APPLICATION_ID,)
                    or version not in ((2,), (3,))
                    or db.execute('SELECT id,value FROM identity').fetchall() != [(1, identity)]):
                raise CheckpointError('invalid observations identity or version')
            if version == (3,):
                db.execute('SELECT epoch,marker,marker_at,recorded_at,cursor_hash,vector FROM ack_prefix LIMIT 0')
            state = db.execute('SELECT id,current_epoch FROM epoch_state').fetchall()
            if len(state) != 1 or state[0][0] != 1 or not _valid_epoch(state[0][1]):
                raise CheckpointError('invalid epoch state')
            epoch = state[0][1]
            signals = db.execute('SELECT kind,marker_id FROM epoch_signals WHERE epoch=? ORDER BY id',
                                 (epoch,)).fetchall() if epoch else []
            return {'epoch': epoch, 'signals': signals, 'liveness_proven': False}
    except (OSError, sqlite3.Error):
        raise CheckpointError('observations unavailable') from None


def read_ack_snapshot(path, *, source, broker, topic, run_id):
    """Read current ACK offsets together with the epoch, without claiming liveness."""
    identity = _identity(source, broker, topic, run_id)
    path = Path(path)
    if path.is_symlink() or not path.is_file():
        raise CheckpointError('observations unavailable')
    try:
        with sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=5) as db:
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            if (db.execute('PRAGMA application_id').fetchone() != (LiveObservations.APPLICATION_ID,)
                    or db.execute('PRAGMA user_version').fetchone() != (3,)
                    or db.execute('SELECT id,value FROM identity').fetchall() != [(1, identity)]):
                raise CheckpointError('invalid observations identity or version')
            db.execute('SELECT epoch,marker,marker_at,recorded_at,cursor_hash,vector FROM ack_prefix LIMIT 0')
            state = db.execute('SELECT id,current_epoch FROM epoch_state').fetchall()
            if len(state) != 1 or state[0][0] != 1 or not _valid_epoch(state[0][1]):
                raise CheckpointError('invalid epoch state')
            epoch = state[0][1]
            row = db.execute('SELECT marker_at,recorded_at,vector FROM ack_prefix '
                             'WHERE epoch=? ORDER BY rowid DESC LIMIT 1', (epoch,)).fetchone() if epoch else None
            signal = db.execute('SELECT kind,observed_at FROM observations ORDER BY id DESC LIMIT 1').fetchone()
            connected_at = signal[1] if epoch and signal and signal[0] == 'sse_connected' else None
            offsets = None
            if row is not None:
                for timestamp in row[:2]:
                    parsed = datetime.fromisoformat(timestamp)
                    if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(None):
                        raise ValueError('invalid timestamp')
                vector = json.loads(row[2])
                if (type(vector) is not dict or any(
                        type(key) is not str or not key.isascii() or not key.isdecimal()
                        or str(int(key)) != key or int(key) >= 2**31
                        or type(value) is not int or not 0 <= value < 2**63
                        for key, value in vector.items())):
                    raise ValueError('invalid offsets')
                offsets = {int(key): value for key, value in vector.items()}
            return {'epoch': epoch, 'offsets': offsets, 'marker_at': row[0] if row else None,
                    'recorded_at': row[1] if row else None, 'connected_at': connected_at,
                    'liveness_proven': False}
    except (OSError, sqlite3.Error, ValueError, TypeError, OverflowError):
        raise CheckpointError('observations unavailable') from None


def read_current_ack_snapshot(path, *, source, broker, topic, run_id, gap_recovery_since=None):
    """Read the connection and its latest ACK together; never assert completeness."""
    identity, path = _identity(source, broker, topic, run_id), Path(path)
    if path.is_symlink() or not path.is_file():
        raise CheckpointError('observations unavailable')
    try:
        def utc(value):
            stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
            if stamp.tzinfo is None or stamp.utcoffset() != timedelta(0):
                raise ValueError('invalid UTC timestamp')
            return stamp

        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=5)) as db:
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            if (db.execute('PRAGMA application_id').fetchone() != (LiveObservations.APPLICATION_ID,)
                    or db.execute('PRAGMA user_version').fetchone() != (3,)
                    or db.execute('SELECT id,value FROM identity').fetchall() != [(1, identity)]):
                raise ValueError('invalid observations identity')
            state = db.execute('SELECT id,current_epoch FROM epoch_state').fetchall()
            if len(state) != 1 or state[0][0] != 1 or not _valid_epoch(state[0][1]):
                raise ValueError('invalid epoch')
            previous, last, connected, pending, gaps = None, None, False, None, []
            observations = []
            for row in db.execute('SELECT id,kind,observed_at FROM observations ORDER BY id'):
                stamp = utc(row[2])
                if row[1] not in LiveObservations.KINDS or (previous is not None and stamp < previous):
                    raise ValueError('invalid observation chronology')
                previous, last = stamp, row
                if gap_recovery_since is not None:
                    observations.append((row[1], stamp))
                if row[1] == 'sse_connected':
                    if pending is not None:
                        if stamp <= pending['start']:
                            raise ValueError('invalid gap bounds')
                        gaps.append({**pending, 'end': stamp})
                        pending = None
                    connected = True
                elif row[1] in {'sse_eof', 'sse_transport_error', 'collector_stopped'} and connected:
                    pending, connected = {'cause': row[1], 'start': stamp}, False
                elif row[1] in {'restart', 'start', 'sse_reader_error', 'kafka_publish_failed', 'collector_error'}:
                    connected = False
            if last is None:
                raise ValueError('missing observations')
            if gap_recovery_since is not None:
                from ingestion.collector.app.history_sse_recovery import recovery_gaps

                gaps, pending = recovery_gaps(db, observations, gap_recovery_since)
            epoch = state[0][1]
            unknown = {'status': 'unknown', 'observation_id': last[0], 'identity': identity,
                       'gaps': gaps, 'open_gap': pending, 'liveness_proven': False}
            if epoch is None or last[1] != 'sse_connected':
                return unknown
            ack = db.execute('SELECT rowid,marker,marker_at,recorded_at,vector FROM ack_prefix '
                             'WHERE epoch=? ORDER BY rowid DESC LIMIT 1', (epoch,)).fetchone()
            if ack is None:
                return unknown
            connected, marker, recorded = utc(last[2]), utc(ack[2]), utc(ack[3])
            vector = json.loads(ack[4], object_pairs_hook=unique_pairs)
            if (type(ack[0]) is not int or ack[0] < 1 or not _valid_epoch(ack[1]) or ack[1] is None
                    or not connected <= marker <= recorded or type(vector) is not dict or not vector
                    or any(type(k) is not str or not k.isascii() or not k.isdecimal() or str(int(k)) != k
                           or int(k) >= 2**31 or type(v) is not int or not 0 <= v < 2**63
                           for k, v in vector.items())):
                raise ValueError('invalid ACK vector')
            return {'status': 'observed', 'observation_id': last[0], 'identity': identity,
                    'epoch': epoch, 'ack_id': ack[0], 'marker': ack[1], 'connected_at': connected, 'marker_at': marker,
                    'recorded_at': recorded, 'vector': vector, 'gaps': gaps, 'open_gap': pending,
                    'liveness_proven': False}
    except (OSError, sqlite3.Error, ValueError, TypeError, AttributeError, OverflowError):
        raise CheckpointError('observations unavailable') from None


def read_historical_ack_snapshot(path, *, source, broker, topic, run_id, after):
    """Read ACKs for an unambiguous closed SSE connection containing the frontier."""
    identity, path = _identity(source, broker, topic, run_id), Path(path)
    if path.is_symlink() or not path.is_file():
        raise CheckpointError('observations unavailable')
    try:
        def utc(value):
            stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
            if stamp.tzinfo is None or stamp.utcoffset() != timezone.utc.utcoffset(None):
                raise ValueError('invalid timestamp')
            return stamp

        frontier = utc(after)
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=5)) as db:
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            if (db.execute('PRAGMA application_id').fetchone() != (LiveObservations.APPLICATION_ID,)
                    or db.execute('PRAGMA user_version').fetchone() != (3,)
                    or db.execute('SELECT id,value FROM identity').fetchall() != [(1, identity)]):
                raise ValueError('invalid observations identity')
            opened, interval, prior = None, None, None
            observations = db.execute('SELECT kind,observed_at FROM observations ORDER BY id').fetchall()
            for index, (kind, value) in enumerate(observations):
                stamp = utc(value)
                if kind not in LiveObservations.KINDS or (prior is not None and stamp < prior):
                    raise ValueError('invalid observation chronology')
                prior = stamp
                if kind == 'sse_connected':
                    if opened is not None:
                        raise ValueError('ambiguous connection')
                    opened = stamp
                elif opened is not None:
                    if opened <= frontier < stamp:
                        next_kind = observations[index + 1][0] if index + 1 < len(observations) else None
                        interval = (opened, stamp, kind, next_kind)
                    opened = None
            if interval is None:
                return None
            start, end, end_kind, next_kind = interval
            # The timestamp index bounds the read. Sorting the selected epoch in
            # Python preserves ledger order without a SQLite temp file on EKS.
            candidates = db.execute('SELECT rowid,epoch,marker,marker_at,recorded_at,vector FROM ack_prefix '
                                    'WHERE marker_at>=? AND marker_at<?',
                                    (start.strftime('%Y-%m-%dT%H:%M:%S'),
                                     (end + timedelta(seconds=1)).strftime('%Y-%m-%dT%H:%M:%S')))
            rows = sorted((row for row in candidates if start <= utc(row[3]) < end), key=lambda row: row[0])
            if not rows:
                return None
            epochs = {row[1] for row in rows}
            if len(epochs) != 1 or not _valid_epoch(rows[0][1]) or rows[0][1] is None:
                raise ValueError('ambiguous connection epoch')
            epoch, previous, selected = rows[0][1], None, None
            for ack_id, _, marker_id, marker_text, recorded_text, vector_text in rows:
                marker, recorded = utc(marker_text), utc(recorded_text)
                if (type(ack_id) is not int or ack_id < 1 or not _valid_epoch(marker_id) or marker_id is None
                        or not start <= marker <= recorded < end
                        or (previous is not None and marker < previous
                            and (marker.microsecond == 0
                                 or marker.replace(microsecond=0) != previous.replace(microsecond=0)))):
                    raise ValueError('invalid acknowledgement chronology')
                previous = max(previous, marker) if previous is not None else marker
                selected = (ack_id, marker_id, marker_text, recorded_text, vector_text)
            if previous < frontier:
                return None
            vector = json.loads(selected[4], object_pairs_hook=unique_pairs)
            if (type(vector) is not dict or not vector or any(
                    type(key) is not str or not key.isascii() or not key.isdecimal()
                    or str(int(key)) != key or int(key) >= 2**31
                    or type(value) is not int or not 0 <= value < 2**63
                    for key, value in vector.items())):
                raise ValueError('invalid offsets')
            return {'identity': identity, 'epoch': epoch, 'ack_id': selected[0], 'marker': selected[1],
                    'offsets': {int(k): v for k, v in vector.items()},
                    'marker_at': selected[2], 'recorded_at': selected[3],
                    'connected_at': start.isoformat(), 'disconnect_at': end.isoformat(),
                    'disconnect_kind': end_kind,
                    'clean_reconnect': end_kind in {'sse_eof', 'sse_transport_error'}
                    and next_kind == 'sse_connected', 'liveness_proven': False}
    except (OSError, sqlite3.Error, ValueError, TypeError, AttributeError, OverflowError):
        raise CheckpointError('historical observations unavailable') from None


def read_observed_gaps(path, *, source, broker, topic, run_id):
    """Read recorded SSE disconnects, including an open disconnect, without coverage claims."""
    identity, path = _identity(source, broker, topic, run_id), Path(path)
    if path.is_symlink() or not path.is_file():
        raise CheckpointError('observations unavailable')
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=5)) as db:
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            if (db.execute('PRAGMA application_id').fetchone() != (LiveObservations.APPLICATION_ID,)
                    or db.execute('PRAGMA user_version').fetchone() not in ((2,), (3,))
                    or db.execute('SELECT id,value FROM identity').fetchall() != [(1, identity)]):
                raise ValueError('invalid observations identity')
            connected, pending, previous, gaps = False, None, None, []
            for kind, value in db.execute('SELECT kind,observed_at FROM observations ORDER BY id'):
                stamp = datetime.fromisoformat(value)
                if (kind not in LiveObservations.KINDS or stamp.tzinfo is None
                        or stamp.utcoffset() != timezone.utc.utcoffset(None)
                        or (previous is not None and stamp < previous)):
                    raise ValueError('invalid observation chronology')
                previous = stamp
                if kind == 'sse_connected':
                    if pending is not None:
                        if stamp <= pending[2]:
                            raise ValueError('invalid gap bounds')
                        gaps.append({'cause': pending[0], 'start': pending[1], 'end': value})
                        pending = None
                    connected = True
                elif kind in {'sse_eof', 'sse_transport_error', 'collector_stopped'} and connected:
                    pending, connected = (kind, value, stamp), False
                elif kind in {'restart', 'start', 'sse_reader_error', 'kafka_publish_failed', 'collector_error'}:
                    connected = False
            if pending is not None:
                gaps.append({'cause': pending[0], 'start': pending[1], 'end': None})
            return {'gaps': gaps, 'source_proven': False}
    except (OSError, sqlite3.Error, ValueError, TypeError, AttributeError, OverflowError):
        raise CheckpointError('observations unavailable') from None


def read_gap_snapshot(path, *, source, broker, topic, run_id, after=None):
    """Return an observed SSE interruption; not a completeness proof.

    With ``after``, select the earliest closed interruption ending after that UTC
    frontier, so later reconnects cannot hide an earlier unprocessed gap.
    """
    identity = _identity(source, broker, topic, run_id)
    path = Path(path)
    if path.is_symlink() or not path.is_file():
        raise CheckpointError('observations unavailable')
    try:
        frontier = datetime.fromisoformat(after.replace('Z', '+00:00')) if after is not None else None
        if frontier is not None and (frontier.tzinfo is None or frontier.utcoffset() != timezone.utc.utcoffset(None)):
            raise ValueError('invalid frontier')
        with sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=5) as db:
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            if (db.execute('PRAGMA application_id').fetchone() != (LiveObservations.APPLICATION_ID,)
                    or db.execute('PRAGMA user_version').fetchone() not in ((2,), (3,))
                    or db.execute('SELECT id,value FROM identity').fetchall() != [(1, identity)]):
                raise CheckpointError('invalid observations identity or version')
            connected, pending, gap = False, None, None
            for kind, stamp in db.execute('SELECT kind,observed_at FROM observations ORDER BY id'):
                parsed = datetime.fromisoformat(stamp)
                if (kind not in LiveObservations.KINDS or parsed.tzinfo is None
                        or parsed.utcoffset() != timezone.utc.utcoffset(None)):
                    raise ValueError('invalid observation')
                if kind == 'sse_connected':
                    if pending is not None:
                        if parsed <= pending[2]:
                            raise ValueError('nonmonotonic observation')
                        if frontier is None or (gap is None and parsed > frontier):
                            gap = {'cause': pending[0], 'start': pending[1], 'end': stamp}
                        pending = None
                    connected = True
                elif kind in {'sse_eof', 'sse_transport_error', 'collector_stopped'} and connected:
                    pending = pending or (kind, stamp, parsed)
                    connected = False
                elif kind in {'restart', 'start', 'sse_reader_error', 'kafka_publish_failed', 'collector_error'}:
                    connected = False
            return {'gap': None if pending else gap, 'gap_open': pending is not None, 'source_proven': False}
    except (OSError, sqlite3.Error, ValueError, TypeError, AttributeError, OverflowError):
        raise CheckpointError('observations unavailable') from None


class LiveObservations:
    APPLICATION_ID = 1464880211
    KINDS = {'start', 'restart', 'sse_connected', 'sse_eof', 'sse_transport_error', 'sse_reader_error',
             'sse_connect_error', 'kafka_publish_failed', 'collector_error', 'collector_stopped'}

    def __init__(self, path, *, source, broker, topic, run_id, ack_telemetry=False,
                 ack_flush_seconds=0, clock=monotonic):
        if (type(ack_telemetry) is not bool or type(ack_flush_seconds) is not int
                or not 0 <= ack_flush_seconds <= 60 or (ack_flush_seconds and not ack_telemetry)):
            raise CheckpointError('invalid telemetry mode')
        self.ack_telemetry = ack_telemetry
        self.ack_flush_seconds = ack_flush_seconds
        self._clock = clock
        self._ack_epoch = self._pending_ack = None
        self._ack_vector = {}
        self._last_ack_flush = clock()
        self.topic = topic
        identity = _identity(source, broker, topic, run_id)
        self.identity = identity
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.is_symlink():
            raise CheckpointError('invalid observations path')
        self.db = self.lock = None
        self._mutex = threading.RLock()
        try:
            self.lock = _lock_writer(path)
            created = not path.exists()
            if not created:
                with sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True) as existing:
                    if (existing.execute('PRAGMA application_id').fetchone() != (self.APPLICATION_ID,)
                            or existing.execute('PRAGMA user_version').fetchone()[0] not in ((3,) if ack_telemetry else (1, 2))
                            or existing.execute('SELECT id,value FROM identity').fetchall() != [(1, identity)]):
                        raise CheckpointError('invalid observations database')
                    existing.execute('SELECT id,kind,observed_at FROM observations LIMIT 0')
                    existing_version = existing.execute('PRAGMA user_version').fetchone()[0]
                    if existing_version == 1 and existing.execute(
                            "SELECT 1 FROM sqlite_master WHERE name IN ('epoch_state','epoch_signals') LIMIT 1"
                    ).fetchone():
                        raise CheckpointError('unexpected epoch schema')
                    if existing_version in (2, 3):
                        state = existing.execute('SELECT id,current_epoch FROM epoch_state').fetchall()
                        if len(state) != 1 or state[0][0] != 1 or not _valid_epoch(state[0][1]):
                            raise CheckpointError('invalid epoch state')
                        existing.execute('SELECT id,epoch,kind,marker_id FROM epoch_signals LIMIT 0')
                        if existing_version == 3:
                            existing.execute('SELECT epoch,marker,marker_at,recorded_at,cursor_hash,vector FROM ack_prefix LIMIT 0')
            self.db = sqlite3.connect(path, timeout=5, check_same_thread=False)
            self.db.execute('PRAGMA journal_mode=WAL')
            self.db.execute('PRAGMA synchronous=FULL')
            version = self.db.execute('PRAGMA user_version').fetchone()[0]
            if created and version == 0:
                if self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone():
                    raise CheckpointError('invalid observations database')
                with self.db:
                    self.db.execute('BEGIN IMMEDIATE')
                    self.db.execute('CREATE TABLE observations (id INTEGER PRIMARY KEY, '
                                    'kind TEXT NOT NULL, observed_at TEXT NOT NULL)')
                    self.db.execute('CREATE TABLE identity (id INTEGER PRIMARY KEY CHECK(id=1), value TEXT NOT NULL)')
                    self.db.execute('INSERT INTO identity VALUES (1,?)', (identity,))
                    self.db.execute(f'PRAGMA application_id={self.APPLICATION_ID}')
                    self.db.execute('PRAGMA user_version=1')
                kind = 'start'
            elif version in (1, 2, 3):
                if self.db.execute('SELECT id,value FROM identity').fetchall() != [(1, identity)]:
                    raise CheckpointError('observations identity mismatch')
                self.db.execute('SELECT id,kind,observed_at FROM observations LIMIT 0')
                kind = 'restart'
            else:
                raise CheckpointError('invalid observations version')
            # Startup invalidates all previous epochs in the same transaction as
            # the durable start/restart event. A crash alone is not a liveness proof.
            with self.db:
                self.db.execute('BEGIN IMMEDIATE')
                if version in (0, 1):
                    self.db.execute('CREATE TABLE epoch_state '
                                    '(id INTEGER PRIMARY KEY CHECK(id=1), current_epoch TEXT)')
                    self.db.execute('INSERT INTO epoch_state VALUES(1,NULL)')
                    self.db.execute('CREATE TABLE epoch_signals (id INTEGER PRIMARY KEY, epoch TEXT NOT NULL, '
                                    'kind TEXT NOT NULL, marker_id TEXT NOT NULL, UNIQUE(epoch,kind,marker_id))')
                    self.db.execute('PRAGMA user_version=2')
                    if ack_telemetry:
                        self.db.execute('CREATE TABLE ack_prefix (epoch TEXT NOT NULL, marker TEXT NOT NULL UNIQUE, '
                                        'marker_at TEXT NOT NULL, recorded_at TEXT NOT NULL, cursor_hash TEXT, '
                                        'vector TEXT NOT NULL)')
                        self.db.execute('PRAGMA user_version=3')
                else:
                    self.db.execute('UPDATE epoch_state SET current_epoch=NULL WHERE id=1')
                self.db.execute('INSERT INTO observations(kind,observed_at) VALUES(?,?)',
                                (kind, datetime.now(timezone.utc).isoformat()))
        except (OSError, sqlite3.Error, BridgeError, CheckpointError):
            self.close()
            raise CheckpointError('observations unavailable') from None

    def begin_epoch(self):
        """Start an independent connection epoch; caller must authenticate the connection."""
        epoch = uuid4().hex
        with self._mutex:
            if self.db is None:
                raise CheckpointError('observations closed')
            try:
                with self.db:
                    self.db.execute('UPDATE epoch_state SET current_epoch=? WHERE id=1', (epoch,))
            except sqlite3.Error:
                raise CheckpointError('epoch write failed') from None
            self._ack_epoch = epoch
            self._ack_vector = {}
            self._pending_ack = None
            self._last_ack_flush = self._clock()
        return epoch

    def close_epoch(self, epoch):
        if not self.close_epoch_if_current(epoch):
            raise CheckpointError('stale epoch')

    def close_epoch_if_current(self, epoch, *, observation=None):
        """Close this epoch and optionally persist its confirmed prefix and terminal signal together."""
        if not isinstance(epoch, str) or not _valid_epoch(epoch):
            raise CheckpointError('invalid epoch')
        if observation is not None and observation not in self.KINDS:
            raise CheckpointError('invalid observation')
        with self._mutex:
            if self.db is None:
                raise CheckpointError('observations closed')
            try:
                with self.db:
                    changed = self.db.execute('UPDATE epoch_state SET current_epoch=NULL '
                                              'WHERE id=1 AND current_epoch=?', (epoch,)).rowcount
                    if changed != 1:
                        return False
                    if observation in {'sse_eof', 'sse_transport_error', 'collector_stopped'} and self._pending_ack:
                        self._insert_ack(self._pending_ack)
                    if observation is not None:
                        self.db.execute('INSERT INTO observations(kind,observed_at) VALUES(?,?)',
                                        (observation, datetime.now(timezone.utc).isoformat()))
                self._ack_epoch = self._pending_ack = None
                return True
            except sqlite3.Error:
                raise CheckpointError('epoch write failed') from None

    def record_epoch_signal(self, epoch, kind, marker_id):
        """Pin synthetic marker/ack to current epoch; not a source or Kafka proof."""
        if (kind not in ('marker', 'ack') or not isinstance(marker_id, str) or not marker_id
                or len(marker_id) > 128 or not marker_id.isascii()
                or any(not (c.isalnum() or c in '_-') for c in marker_id)):
            raise CheckpointError('invalid epoch signal')
        with self._mutex:
            if self.db is None:
                raise CheckpointError('observations closed')
            try:
                with self.db:
                    self.db.execute('BEGIN IMMEDIATE')
                    state = self.db.execute('SELECT current_epoch FROM epoch_state WHERE id=1').fetchone()
                    if not isinstance(epoch, str) or not epoch or state != (epoch,):
                        raise CheckpointError('stale epoch')
                    if kind == 'ack' and not self.db.execute(
                            'SELECT 1 FROM epoch_signals WHERE epoch=? AND kind=? AND marker_id=?',
                            (epoch, 'marker', marker_id)).fetchone():
                        raise CheckpointError('unknown marker')
                    self.db.execute('INSERT INTO epoch_signals(epoch,kind,marker_id) VALUES(?,?,?)',
                                    (epoch, kind, marker_id))
            except sqlite3.Error:
                raise CheckpointError('epoch signal write failed') from None

    def record_ack_prefix(self, epoch, marker, marker_at, cursor, metadata):
        """Persist observed FIFO ACK positions only; this is not a coverage proof."""
        try:
            stamp = datetime.fromisoformat(marker_at)
            if (not self.ack_telemetry or not _valid_epoch(epoch) or epoch is None
                    or not _valid_epoch(marker) or marker is None or stamp.tzinfo is None
                    or stamp.utcoffset() is None or (cursor is not None and type(cursor) is not str)):
                raise ValueError('invalid telemetry')
            if metadata is not None and (metadata.topic != self.topic or type(metadata.partition) is not int
                                         or metadata.partition < 0 or type(metadata.offset) is not int
                                         or not 0 <= metadata.offset < 2**63 - 1):
                raise ValueError('invalid metadata')
        except (ValueError, TypeError, AttributeError):
            raise CheckpointError('invalid acknowledgement telemetry') from None
        with self._mutex:
            try:
                if self.db is None:
                    raise CheckpointError('observations closed')
                digest = hashlib.sha256(cursor.encode('utf-8')).hexdigest() if cursor is not None else None
                prefix = (epoch, marker, stamp.astimezone(timezone.utc).isoformat(), digest)
                if self.ack_flush_seconds:
                    if self._ack_epoch != epoch:
                        raise CheckpointError('stale epoch')
                    self._advance_vector(self._ack_vector, metadata)
                    if self._ack_vector:
                        self._pending_ack = (*prefix, self._ack_vector)
                    return
                with self.db:
                    self.db.execute('BEGIN IMMEDIATE')
                    if self.db.execute('SELECT current_epoch FROM epoch_state WHERE id=1').fetchone() != (epoch,):
                        raise CheckpointError('stale epoch')
                    last = self.db.execute('SELECT vector FROM ack_prefix WHERE epoch=? ORDER BY rowid DESC LIMIT 1',
                                           (epoch,)).fetchone()
                    vector = json.loads(last[0]) if last else {}
                    self._advance_vector(vector, metadata)
                    self._insert_ack((*prefix, vector))
            except (sqlite3.Error, ValueError, TypeError):
                raise CheckpointError('acknowledgement telemetry unavailable') from None

    @staticmethod
    def _advance_vector(vector, metadata):
        if metadata is not None:
            partition = str(metadata.partition)
            offset = metadata.offset + 1
            if offset <= vector.get(partition, -1):
                raise CheckpointError('nonmonotonic acknowledgement')
            vector[partition] = offset

    def _insert_ack(self, pending):
        epoch, marker, marker_at, digest, vector = pending
        self.db.execute('INSERT INTO ack_prefix VALUES(?,?,?,?,?,?)',
                        (epoch, marker, marker_at, datetime.now(timezone.utc).isoformat(), digest,
                         json.dumps(vector, sort_keys=True, separators=(',', ':'))))

    def flush_ack_prefix(self):
        with self._mutex:
            now = self._clock()
            if self._pending_ack is None or now - self._last_ack_flush < self.ack_flush_seconds:
                return
            try:
                with self.db:
                    self.db.execute('BEGIN IMMEDIATE')
                    if self.db.execute('SELECT current_epoch FROM epoch_state WHERE id=1').fetchone() != (self._ack_epoch,):
                        raise CheckpointError('stale epoch')
                    self._insert_ack(self._pending_ack)
            except sqlite3.Error:
                raise CheckpointError('acknowledgement telemetry unavailable') from None
            self._last_ack_flush = now
            self._pending_ack = None

    def prune_ack_prefix(self, boundary, *, after=0):
        """Delete an already consumed prefix in a bounded batch, retaining epoch boundaries."""
        with self._mutex, self.db:
            self.db.execute('BEGIN IMMEDIATE')
            candidate = self.db.execute(
                'SELECT recorded_at FROM ack_prefix WHERE rowid>? ORDER BY rowid LIMIT 1', (after,)).fetchone()
            if candidate is None or datetime.fromisoformat(candidate[0]) >= boundary.before:
                return 0, 0, 0
            rows = self.db.execute('''
                SELECT a.rowid, a.epoch, a.recorded_at, a.vector,
                       (SELECT b.epoch FROM ack_prefix b WHERE b.rowid<a.rowid ORDER BY b.rowid DESC LIMIT 1),
                       (SELECT b.epoch FROM ack_prefix b WHERE b.rowid>a.rowid ORDER BY b.rowid LIMIT 1)
                FROM ack_prefix a WHERE a.rowid>? ORDER BY a.rowid LIMIT 5000
            ''', (after,)).fetchall()
            expired = []
            for rowid, epoch, recorded_at, raw, previous, following in rows:
                if epoch != previous or epoch != following or rowid in boundary.pinned:
                    continue
                if datetime.fromisoformat(recorded_at) >= boundary.before:
                    continue
                vector = json.loads(raw)
                if (type(vector) is dict and vector.keys() == boundary.offsets.keys()
                        and all(type(offset) is int and 0 <= offset <= boundary.offsets[part]
                                for part, offset in vector.items())):
                    expired.append((rowid,))
            if expired:
                self.db.executemany('DELETE FROM ack_prefix WHERE rowid=?', expired)
        return rows[-1][0] if rows else 0, len(rows), len(expired)

    def observe(self, kind):
        if kind not in self.KINDS:
            raise ValueError('invalid observation')
        with self._mutex:
            if self.db is None:
                raise CheckpointError('observations closed')
            try:
                with self.db:
                    self.db.execute('INSERT INTO observations(kind,observed_at) VALUES(?,?)',
                                    (kind, datetime.now(timezone.utc).isoformat()))
            except sqlite3.Error:
                raise CheckpointError('observations write failed') from None

    def close(self):
        with self._mutex:
            if self.db is not None:
                self.db.close()
                self.db = None
            if self.lock is not None:
                self.lock.close()
                self.lock = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
