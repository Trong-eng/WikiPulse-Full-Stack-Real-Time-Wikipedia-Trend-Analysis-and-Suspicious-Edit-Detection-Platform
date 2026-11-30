"""Consume Kafka into the existing canonical schema without moving T_x backwards.

This writer only processes offsets; it does not establish source continuity or
advance T_x. Use with an explicitly pinned broker and an exclusively held store.
"""
import json
import math
import re
import subprocess
import time
from datetime import datetime, timedelta, timezone

from ingestion.collector.app.history_bridge import BridgeError
from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore
from ingestion.collector.app.history_continuity_v2_recentchanges import SourceRetry
from ingestion.collector.app.history_continuity_v2_store import _timestamp

_TRIGGER = """CREATE TRIGGER policy2_tx_monotonic BEFORE UPDATE OF tx ON state
WHEN NEW.tx < OLD.tx BEGIN SELECT RAISE(ABORT, 'T_x cannot move backwards'); END"""
MAX_BACKLOG_BATCH = 20_000


def _docker_observation(container, image, reader, *, source, broker, topic, run_id, after=None):
    if (type(container) is not str or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,127}', container)
            or type(image) is not str or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:/-]{0,254}', image)
            or any(type(value) is not str or not value for value in (source, broker, topic, run_id))):
        raise ValueError('invalid collector reader configuration')
    extra = (',after=sys.argv[5]' if after is not None
             and reader in {'read_gap_snapshot', 'read_historical_ack_snapshot'} else '')
    if after is not None and (type(after) is not str or not after or not extra):
        raise ValueError('invalid collector frontier')
    program = (f"import json,sys; from ingestion.collector.app.history_live_observations import {reader}; "
               f"print(json.dumps({reader}('/var/lib/wikipulse/observations.sqlite', "
               f"source=sys.argv[1],broker=sys.argv[2],topic=sys.argv[3],run_id=sys.argv[4]{extra})))")
    command = ['docker', 'run', '--rm', '--network', 'none', '--volumes-from', f'{container}:ro',
               '--entrypoint', 'python', image, '-c', program, source, broker, topic, run_id]
    if after is not None:
        command.append(after)
    try:
        status_command = ['docker', 'inspect', '--format', '{{.Id}} {{.State.Running}} {{.State.StartedAt}}', container]
        before = subprocess.run(status_command, capture_output=True, text=True, timeout=10, check=False)
        if (before.returncode != 0 or not re.fullmatch(r'[0-9a-f]{64} true \S+\s*', before.stdout)):
            raise ValueError('collector unavailable')
        result = subprocess.run(command, capture_output=True, text=True, timeout=30, check=False)
        limit = 5_000_000 if reader == 'read_observed_gaps' else 10_000
        if result.returncode != 0 or len(result.stdout) > limit:
            raise ValueError('collector observations unavailable')
        after = subprocess.run(status_command, capture_output=True, text=True, timeout=10, check=False)
        if after.returncode != 0 or after.stdout != before.stdout:
            raise ValueError('collector restarted')
        snapshot = json.loads(result.stdout)
        if type(snapshot) is not dict and not (snapshot is None and reader == 'read_historical_ack_snapshot'):
            raise ValueError('invalid collector observations')
        return snapshot
    except (OSError, subprocess.SubprocessError, ValueError, TypeError, OverflowError):
        raise ValueError('collector observations unavailable') from None


def docker_ack_reader(container, image, *, source, broker, topic, run_id):
    """Read the collector ACK vector via a networkless, read-only container."""
    snapshot = _docker_observation(container, image, 'read_ack_snapshot',
                                   source=source, broker=broker, topic=topic, run_id=run_id)
    return _validated_ack(snapshot)


def _validated_ack(snapshot):
    try:
        if snapshot.get('liveness_proven') is not False:
            raise ValueError('invalid collector observations')
        offsets = snapshot.get('offsets')
        if offsets is not None:
            if (type(offsets) is not dict or any(
                    type(key) is not str or not key.isascii() or not key.isdecimal() or str(int(key)) != key
                    or int(key) >= 2**31 or type(value) is not int or not 0 <= value < 2**63
                    for key, value in offsets.items())):
                raise ValueError('invalid collector offsets')
            snapshot['offsets'] = {int(key): value for key, value in offsets.items()}
        return snapshot
    except (ValueError, TypeError, OverflowError):
        raise ValueError('collector observations unavailable') from None


def docker_historical_ack_reader(container, image, *, source, broker, topic, run_id, after):
    snapshot = _docker_observation(container, image, 'read_historical_ack_snapshot',
                                   source=source, broker=broker, topic=topic, run_id=run_id, after=after)
    return None if snapshot is None else _validated_ack(snapshot)


def docker_gap_reader(container, image, *, source, broker, topic, run_id, after=None):
    """Read observed disconnect intervals, without asserting source completeness."""
    snapshot = _docker_observation(container, image, 'read_gap_snapshot',
                                   source=source, broker=broker, topic=topic, run_id=run_id, after=after)
    if snapshot.get('source_proven') is not False or type(snapshot.get('gap_open')) is not bool:
        raise ValueError('collector observations unavailable')
    return snapshot


def docker_observed_gaps_reader(container, image, *, source, broker, topic, run_id):
    """Read the recorded SSE intervals through a networkless collector volume."""
    snapshot = _docker_observation(container, image, 'read_observed_gaps',
                                   source=source, broker=broker, topic=topic, run_id=run_id)
    if snapshot.get('source_proven') is not False or type(snapshot.get('gaps')) is not list:
        raise ValueError('collector observations unavailable')
    return snapshot


class BacklogWorker:
    """Process a bounded Kafka batch only when an ACK vector shows a backlog.

    This never queries RecentChanges or advances T_x. Identity observations do
    not lock the broker; a change detected after polling fences the canonical.
    """

    def __init__(self, writer, reader, *, ack_reader, check_identity):
        if not isinstance(writer, MonotonicKafkaWriter) or not callable(ack_reader) or not callable(check_identity):
            raise ValueError('invalid backlog worker')
        self.writer, self.reader = writer, reader
        self.ack_reader, self.check_identity = ack_reader, check_identity

    def step(self, *, max_records=100, follow=False):
        if type(max_records) is not int or not 0 < max_records <= MAX_BACKLOG_BATCH or type(follow) is not bool:
            raise ValueError('invalid batch size')
        self.check_identity()
        try:
            snapshot = self.ack_reader()
        except ValueError as exc:
            if str(exc) != 'collector observations unavailable':
                raise
            return 'unknown', 0
        if type(snapshot) is not dict:
            return 'unknown', 0
        epoch, offsets = snapshot.get('epoch'), snapshot.get('offsets')
        if (type(epoch) is not str or not re.fullmatch(r'[0-9a-f]{32}', epoch)
                or type(offsets) is not dict or set(offsets) != set(self.writer.partitions)
                or any(type(partition) is not int or type(offset) is not int or offset < 0
                       for partition, offset in offsets.items())):
            return 'unknown', 0
        consumed = self.writer.kafka_offsets(self.writer.topic)
        if set(consumed) != set(self.writer.partitions):
            return 'unknown', 0
        covered = all(consumed[partition] >= offset for partition, offset in offsets.items())
        if covered and not follow:
            return 'caught_up', 0
        if self.reader is None:
            return 'unknown', 0
        count = 0
        deadline = time.monotonic() + 15 if follow else None
        try:
            while count < max_records:
                if deadline is not None and time.monotonic() >= deadline:
                    break
                received = self.reader.poll_once(timeout_ms=1000, max_records=max_records - count)
                if type(received) is not int or not 0 <= received <= max_records - count:
                    raise ValueError('invalid Kafka poll count')
                count += received
                if received == 0:
                    break
        finally:
            try:
                self.check_identity()
            except Exception:
                self.writer.block('kafka_identity_changed')
                raise
        return ('processed' if count else 'caught_up' if covered else 'backlog'), count


class LiveAdvanceWorker:
    """Advance only inside the observed current SSE epoch and covered ACK prefix."""

    def __init__(self, writer, *, ack_reader, check_identity, guard_ack_reader=None, allow_closed_drain=False):
        if (not isinstance(writer, MonotonicKafkaWriter) or not callable(ack_reader) or not callable(check_identity)
                or (guard_ack_reader is not None and not callable(guard_ack_reader))
                or type(allow_closed_drain) is not bool or (allow_closed_drain and guard_ack_reader is None)):
            raise ValueError('invalid live worker')
        self.writer, self.ack_reader, self.check_identity = writer, ack_reader, check_identity
        self.guard_ack_reader = guard_ack_reader
        self.allow_closed_drain = allow_closed_drain

    def _snapshot(self):
        value = self.ack_reader()
        if type(value) is not dict:
            return None
        epoch, offsets = value.get('epoch'), value.get('offsets')
        if (type(epoch) is not str or not re.fullmatch(r'[0-9a-f]{32}', epoch)
                or type(offsets) is not dict or set(offsets) != set(self.writer.partitions)
                or any(type(p) is not int or type(o) is not int or o < 0 for p, o in offsets.items())):
            return None
        try:
            connected = _timestamp(datetime.fromisoformat(value['connected_at'].replace('Z', '+00:00')))
            marker = _timestamp(datetime.fromisoformat(value['marker_at'].replace('Z', '+00:00')))
            drain_end = None
            if self.allow_closed_drain and value.get('clean_reconnect') is True:
                if value.get('disconnect_kind') not in {'sse_eof', 'sse_transport_error'}:
                    return None
                drain_end = _timestamp(datetime.fromisoformat(value['disconnect_at'].replace('Z', '+00:00')))
                if drain_end <= marker:
                    return None
        except (KeyError, AttributeError, TypeError, ValueError, OverflowError):
            return None
        return (epoch, connected, marker, offsets, drain_end) if connected <= marker else None

    def step(self, *, now):
        now_us = _timestamp(now)
        self.check_identity()
        first = self._snapshot()
        if first is None:
            return 'unknown'
        store, wiki = self.writer.store, self.writer.wiki
        _, frontier = store.frontier(wiki)
        tx_us = _timestamp(frontier)
        epoch, connected, marker, offsets, drain_end = first
        if tx_us < connected or now_us < tx_us:
            return 'unknown'
        consumed = self.writer.kafka_offsets(self.writer.topic)
        if set(consumed) != set(self.writer.partitions):
            return 'unknown'
        if any(consumed[p] < offsets[p] for p in offsets):
            return 'backlog'
        target = min(marker, now_us)
        draining = drain_end is not None and marker == tx_us and drain_end <= now_us
        if draining:
            target = drain_end
        if target <= tx_us:
            return 'wait'
        self.check_identity()
        second = self._snapshot()
        if (second is None or second[0] != epoch or second[1] != connected or second[2] < marker
                or (draining and (second[2] != marker or second[4] != drain_end))):
            return 'unknown'
        guard_offsets = None
        if self.guard_ack_reader is not None:
            guard = self.guard_ack_reader()
            if type(guard) is not dict:
                return 'unknown'
            guard_epoch, guard_offsets = guard.get('epoch'), guard.get('offsets')
            if (type(guard_epoch) is not str or not re.fullmatch(r'[0-9a-f]{32}', guard_epoch)
                    or type(guard_offsets) is not dict or set(guard_offsets) != set(self.writer.partitions)
                    or any(type(p) is not int or type(o) is not int or o < 0 for p, o in guard_offsets.items())):
                return 'unknown'
            if draining:
                try:
                    guard_connected = _timestamp(datetime.fromisoformat(guard['connected_at'].replace('Z', '+00:00')))
                except (KeyError, AttributeError, TypeError, ValueError, OverflowError):
                    return 'unknown'
                if guard_epoch == epoch or guard_connected < drain_end:
                    return 'unknown'
        end = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=target)
        with store._transaction():
            latest = self.writer.kafka_offsets(self.writer.topic)
            if set(latest) != set(self.writer.partitions) or any(latest[p] < consumed[p] for p in consumed):
                return 'unknown'
            if (any(latest[p] < second[3][p] for p in second[3])
                    or (guard_offsets is not None and any(latest[p] < guard_offsets[p] for p in guard_offsets))):
                return 'backlog'
            if (_timestamp(store.frontier(wiki)[1]) != tx_us
                    or store.db.execute('SELECT 1 FROM reconciliation_fences WHERE wiki=?', (wiki,)).fetchone()
                    or store.db.execute('SELECT 1 FROM conflicts WHERE wiki=?', (wiki,)).fetchone()
                    or store.db.execute('SELECT 1 FROM policy2_blocks WHERE wiki=?', (wiki,)).fetchone()):
                return 'unknown'
            store.db.execute('UPDATE state SET tx=?,generation=generation+1 WHERE wiki=?',
                             (end.timestamp(), wiki))
        return 'advanced'


class GapRepairWorker:
    """Repair a closed observed SSE interruption, without requesting before T_x."""

    def __init__(self, writer, page_adapter, *, ack_reader, gap_reader, check_identity):
        if (not isinstance(writer, MonotonicKafkaWriter) or not callable(ack_reader)
                or not callable(gap_reader) or not callable(check_identity)
                or not callable(getattr(page_adapter, 'fetch', None))):
            raise ValueError('invalid gap worker')
        self.writer, self.page = writer, page_adapter
        self.ack_reader, self.gap_reader, self.check_identity = ack_reader, gap_reader, check_identity
        self._pending = None

    def _ready(self):
        snapshot = self.ack_reader()
        if type(snapshot) is not dict:
            return 'unknown', None
        epoch, offsets = snapshot.get('epoch'), snapshot.get('offsets')
        if (type(epoch) is not str or not re.fullmatch(r'[0-9a-f]{32}', epoch)
                or type(offsets) is not dict or set(offsets) != set(self.writer.partitions)
                or any(type(p) is not int or type(o) is not int or o < 0 for p, o in offsets.items())):
            return 'unknown', None
        consumed = self.writer.kafka_offsets(self.writer.topic)
        if set(consumed) != set(self.writer.partitions):
            return 'unknown', None
        return ('backlog' if any(consumed[p] < offsets[p] for p in offsets) else 'ready'), epoch

    def step(self, *, now):
        now_us = _timestamp(now)
        self.check_identity()
        if self.writer.store.db.execute('SELECT 1 FROM policy2_blocks WHERE wiki=?',
                                        (self.writer.wiki,)).fetchone():
            raise ContinuityConflict('unresolved monotonic worker block')
        readiness, epoch = self._ready()
        if readiness != 'ready':
            return readiness
        observation = self.gap_reader()
        if (type(observation) is not dict or observation.get('gap_open') is not False
                or type(observation.get('gap')) is not dict):
            return 'unknown'
        gap = observation['gap']
        if (set(gap) != {'cause', 'start', 'end'}
                or gap['cause'] not in {'collector_stopped', 'sse_eof', 'sse_transport_error',
                                        'operator_authorized_unknown'}):
            raise ValueError('invalid gap observation')
        if gap['cause'] == 'operator_authorized_unknown' and self.writer.authorized_gap() != observation:
            raise ValueError('operator gap authorization mismatch')
        try:
            gap_start, gap_end = (datetime.fromisoformat(gap[key].replace('Z', '+00:00'))
                                  for key in ('start', 'end'))
            start_us, end_us = _timestamp(gap_start), _timestamp(gap_end)
        except (AttributeError, TypeError, ValueError, OverflowError):
            raise ValueError('invalid gap bounds') from None
        store, wiki = self.writer.store, self.writer.wiki
        _, tx = store.frontier(wiki)
        tx_us = _timestamp(tx)
        if not start_us < end_us:
            raise ValueError('invalid gap bounds')
        if tx_us < start_us:
            # RC and LIVE revision timestamps have whole-second precision.
            # Bridge only when [T_x, gap_start) cannot contain such a timestamp;
            # the actual RC request then starts at or after the observed gap.
            first_revision_us = ((tx_us + 999_999) // 1_000_000) * 1_000_000
            if first_revision_us < start_us:
                return 'wait'
        if tx_us >= end_us:
            return 'no_gap'
        limit = min(end_us, now_us, tx_us + 300_000_000)
        if limit <= tx_us:
            return 'wait'
        end = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=limit)
        query_start = tx
        if (gap['cause'] == 'operator_authorized_unknown'
                and store.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                     "AND name='policy2_retired_fences'").fetchone()):
            retired = store.db.execute('SELECT frontier,old_start,adopted_end FROM policy2_retired_fences '
                                       'WHERE wiki=?', (wiki,)).fetchone()
            fence = store.db.execute('SELECT frontier,query_start,query_end FROM reconciliation_fences '
                                     'WHERE wiki=?', (wiki,)).fetchone()
            if retired is not None and fence == retired and retired[0] == tx.timestamp() and retired[2] == end.timestamp():
                query_start = datetime.fromtimestamp(retired[1], timezone.utc)
        store.begin_reconciliation(wiki, frontier=tx, query_start=query_start, query_end=end)
        key = (epoch, tx_us, limit, observation)
        if self._pending is not None and self._pending[0] == key:
            _, rows, cursor, visited = self._pending
        else:
            self._pending = None
            cursor, visited, rows = '', set(), []
        while cursor is not None:
            if cursor in visited or len(visited) >= 1000:
                self._pending = None
                raise ValueError('invalid source continuation')
            current_cursor = cursor
            try:
                page, cursor = self.page.fetch(wiki, tx_us, limit, cursor)
                if type(page) is not list or len(rows) + len(page) > 100_000:
                    raise ValueError('invalid source page')
                for row in page:
                    if (type(row) is not dict or row.get('wiki') != wiki or row.get('event_type') not in {'edit', 'new'}
                            or type(row.get('event_time')) is not int or not tx_us <= row['event_time'] < limit):
                        raise ValueError('invalid source revision')
                    stamp = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=row['event_time'])
                    record = {'wiki': wiki, 'revision_id': row['revision_id'], 'event_time': stamp,
                              'page_id': row.get('page_id')}
                    store._row(wiki, record)
                    rows.append(record)
            except (BridgeError, SourceRetry):
                self._pending = (key, rows, cursor, visited)
                raise
            except Exception:
                self._pending = None
                raise
            visited.add(current_cursor)
        self.check_identity()
        readiness, current_epoch = self._ready()
        if readiness == 'backlog' and current_epoch == epoch:
            self._pending = (key, rows, cursor, visited)
            return 'wait'
        self._pending = None
        if readiness != 'ready' or current_epoch != epoch or self.gap_reader() != observation:
            return 'wait'
        self._preflight(rows)
        self.writer.commit_gap(tx, end, rows)
        return 'repaired'

    def _preflight(self, rows):
        store, wiki = self.writer.store, self.writer.wiki
        seen, conflict = {}, None
        with store._transaction():
            if store.db.execute('SELECT 1 FROM policy2_blocks WHERE wiki=?', (wiki,)).fetchone():
                raise ContinuityConflict('unresolved monotonic worker block')
            for row in rows:
                rid, stamp, page = store._row(wiki, row)
                old = seen.get(rid)
                if old is None:
                    old = store.db.execute('SELECT event_time,page_id FROM revisions '
                                           'WHERE wiki=? AND revision_id=?', (wiki, rid)).fetchone()
                if old is not None and (old[0] != stamp or
                                        (old[1] is not None and page is not None and old[1] != page)):
                    conflict = (wiki, rid, old[0], stamp)
                    break
                seen[rid] = (stamp, page if page is not None else old[1] if old else None)
            if conflict:
                store.db.execute('INSERT OR IGNORE INTO conflicts VALUES(?,?,?,?)', conflict)
                store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', (wiki,))
        if conflict:
            raise ContinuityConflict('revision sources conflict')


class MonotonicKafkaWriter:
    def __init__(self, store, wiki, topic, partitions):
        self.store, self.wiki, self.topic, self.partitions = store, wiki, topic, partitions

    @classmethod
    def install(cls, store, wiki, *, topic, partitions):
        if (type(store) is not ContinuityStore or store.readonly or wiki not in {'enwiki', 'viwiki'}
                or type(topic) is not str or not topic or type(partitions) is not tuple or not partitions
                or any(type(p) is not int or p < 0 for p in partitions)
                or tuple(sorted(set(partitions))) != partitions):
            raise ValueError('invalid monotonic Kafka configuration')
        with store._transaction():
            if store.db.execute('SELECT wiki FROM state').fetchall() != [(wiki,)]:
                raise ValueError('canonical wiki mismatch')
            if set(store.kafka_offsets(topic)) != set(partitions):
                raise ValueError('canonical Kafka partitions mismatch')
            triggers = store.db.execute("SELECT sql FROM sqlite_master WHERE type='trigger' "
                                        "AND name='policy2_tx_monotonic'").fetchall()
            if not triggers:
                store.db.execute(_TRIGGER)
            elif triggers != [(_TRIGGER,)]:
                raise ValueError('unexpected monotonic guard')
            store.db.execute('CREATE TABLE IF NOT EXISTS policy2_blocks '
                             '(wiki TEXT PRIMARY KEY, reason TEXT NOT NULL)')
            if [row[1] for row in store.db.execute('PRAGMA table_info(policy2_blocks)')] != ['wiki', 'reason']:
                raise ValueError('invalid monotonic block table')
            store.db.execute('CREATE TABLE IF NOT EXISTS policy2_operator_gap '
                             '(wiki TEXT PRIMARY KEY, start_us INTEGER NOT NULL, end_us INTEGER NOT NULL, '
                             'authorized_us INTEGER NOT NULL, CHECK(start_us < end_us))')
        return cls(store, wiki, topic, partitions)

    def authorize_gap(self, start, end, *, now):
        """Persist the explicitly approved one-time recovery interval without changing T_x."""
        start_us, end_us, now_us = map(_timestamp, (start, end, now))
        if not start_us < end_us <= now_us or start_us <= now_us - 29 * 86400 * 1_000_000:
            raise ValueError('invalid authorized gap')
        with self.store._transaction():
            old = self.store.db.execute('SELECT start_us,end_us FROM policy2_operator_gap WHERE wiki=?',
                                        (self.wiki,)).fetchone()
            if old is not None:
                if old != (start_us, end_us):
                    raise ValueError('different operator gap already authorized')
                return
            if (_timestamp(self.store.frontier(self.wiki)[1]) != start_us
                    or self.store.db.execute('SELECT 1 FROM conflicts WHERE wiki=?', (self.wiki,)).fetchone()
                    or self.store.db.execute('SELECT 1 FROM policy2_blocks WHERE wiki=?', (self.wiki,)).fetchone()):
                raise ValueError('operator gap does not start at a safe frontier')
            self.store.db.execute('INSERT INTO policy2_operator_gap VALUES(?,?,?,?)',
                                  (self.wiki, start_us, end_us, now_us))

    def authorized_gap(self):
        row = self.store.db.execute('SELECT start_us,end_us FROM policy2_operator_gap WHERE wiki=?',
                                    (self.wiki,)).fetchone()
        if row is None:
            return None
        start, end = row
        frontier = _timestamp(self.store.frontier(self.wiki)[1])
        if frontier < start:
            raise ValueError('frontier precedes authorized gap')
        if frontier >= end:
            return None
        origin = datetime(1970, 1, 1, tzinfo=timezone.utc)
        return {'gap': {'cause': 'operator_authorized_unknown',
                        'start': (origin + timedelta(microseconds=start)).isoformat(),
                        'end': (origin + timedelta(microseconds=end)).isoformat()},
                'gap_open': False, 'source_proven': False}

    def commit_gap(self, start, end, rows):
        """Commit RC rows and frontier atomically against concurrent Kafka writers."""
        if type(rows) is not list:
            raise ValueError('invalid gap rows')
        start_us, end_us = _timestamp(start), _timestamp(end)
        if start_us >= end_us:
            raise ValueError('invalid gap bounds')
        conflict = None
        with self.store._transaction():
            _, tx, _ = self.store._state(self.wiki)
            fence = self.store.db.execute('SELECT frontier,query_end FROM reconciliation_fences WHERE wiki=?',
                                          (self.wiki,)).fetchone()
            if (_timestamp(datetime.fromtimestamp(tx, timezone.utc)) != start_us
                    or fence != (start.timestamp(), end.timestamp())):
                raise ValueError('stale gap frontier or fence')
            if (self.store.db.execute('SELECT 1 FROM conflicts WHERE wiki=?', (self.wiki,)).fetchone()
                    or self.store.db.execute('SELECT 1 FROM policy2_blocks WHERE wiki=?', (self.wiki,)).fetchone()):
                raise ContinuityConflict('unresolved monotonic worker block')
            seen = {}
            for row in rows:
                rid, stamp, page = self.store._row(self.wiki, row)
                stamp_us = _timestamp(datetime.fromtimestamp(stamp, timezone.utc))
                if not start_us <= stamp_us < end_us:
                    raise ValueError('revision outside gap')
                old = seen.get(rid)
                if old is None:
                    old = self.store.db.execute('SELECT event_time,page_id FROM revisions '
                                                'WHERE wiki=? AND revision_id=?', (self.wiki, rid)).fetchone()
                if old is not None and (old[0] != stamp or
                                        (old[1] is not None and page is not None and old[1] != page)):
                    conflict = (self.wiki, rid, old[0], stamp)
                    break
                seen[rid] = (stamp, page if page is not None else old[1] if old else None)
            if conflict:
                self.store.db.execute('INSERT OR IGNORE INTO conflicts VALUES(?,?,?,?)', conflict)
                self.store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', (self.wiki,))
            else:
                _, rewind = self.store._merge(self.wiki, rows, 'rc', metadata_only_page_id=True)
                if rewind is not None:
                    raise ContinuityConflict('gap would rewind frontier')
                self.store.db.execute('UPDATE state SET tx=?,generation=generation+1 WHERE wiki=?',
                                      (end.timestamp(), self.wiki))
                self.store.db.execute('DELETE FROM reconciliation_fences WHERE wiki=?', (self.wiki,))
        if conflict:
            raise ContinuityConflict('revision sources conflict')

    def block(self, reason):
        if reason not in {'kafka_identity_changed', 'late_revision'}:
            raise ValueError('invalid monotonic block')
        with self.store._transaction():
            scope, tx, _ = self.store._state(self.wiki)
            self.store.db.execute('INSERT OR IGNORE INTO policy2_blocks VALUES(?,?)', (self.wiki, reason))
            self.store.db.execute('INSERT OR IGNORE INTO reconciliation_fences VALUES(?,?,?,?)',
                                  (self.wiki, tx, scope, tx))
            self.store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', (self.wiki,))

    def kafka_offset(self, topic, partition):
        return self.store.kafka_offset(topic, partition)

    def kafka_offsets(self, topic):
        return self.store.kafka_offsets(topic)

    def initialize_kafka_offsets(self, topic, checkpoints):
        if (topic != self.topic or set(checkpoints) != set(self.partitions)
                or any(old is None or old != new for old, new in checkpoints.values())):
            raise ValueError('Kafka checkpoint identity mismatch')
        self.store.initialize_kafka_offsets(topic, checkpoints)

    def apply_kafka(self, rows, *, topic, partition, start_offset, end_offset):
        if (type(rows) is not list or topic != self.topic or type(partition) is not int
                or partition not in self.partitions
                or type(start_offset) is not int or type(end_offset) is not int
                or not 0 <= start_offset <= end_offset or len(rows) > end_offset - start_offset):
            raise ValueError('invalid Kafka batch')
        conflict = None
        with self.store._transaction():
            if self.store.kafka_offset(topic, partition) != start_offset:
                raise ValueError('Kafka checkpoint mismatch')
            if self.store.db.execute('SELECT 1 FROM conflicts WHERE wiki=?', (self.wiki,)).fetchone():
                raise ContinuityConflict('unresolved revision conflict')
            scope, tx, _ = self.store._state(self.wiki)
            seen = {}
            for row in rows:
                rid, stamp, page = self.store._row(self.wiki, row)
                if not math.isfinite(stamp) or stamp < scope:
                    raise ValueError('invalid revision timestamp')
                old = seen.get(rid)
                if old is None:
                    old = self.store.db.execute('SELECT event_time,page_id FROM revisions '
                                                'WHERE wiki=? AND revision_id=?', (self.wiki, rid)).fetchone()
                if old is not None and (old[0] != stamp or
                                        (old[1] is not None and page is not None and old[1] != page)):
                    conflict = (self.wiki, rid, old[0], stamp)
                    break
                seen[rid] = (stamp, page if page is not None else old[1] if old else None)
            if conflict:
                self.store.db.execute('INSERT INTO conflicts VALUES(?,?,?,?)', conflict)
                self.store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', (self.wiki,))
            else:
                for rid, (stamp, page) in seen.items():
                    old = self.store.db.execute('SELECT page_id FROM revisions WHERE wiki=? AND revision_id=?',
                                                (self.wiki, rid)).fetchone()
                    if old is None:
                        self.store.db.execute('INSERT INTO revisions VALUES(?,?,?,?,4)',
                                              (self.wiki, rid, stamp, page))
                        self.store.db.execute('INSERT INTO minutes VALUES(?,?,1) ON CONFLICT(wiki,minute) '
                                              'DO UPDATE SET count=count+1',
                                              (self.wiki, math.floor(stamp / 60) * 60))
                    else:
                        self.store.db.execute('UPDATE revisions SET sources=sources|4,page_id=coalesce(page_id,?) '
                                              'WHERE wiki=? AND revision_id=?', (page, self.wiki, rid))
                    if old is None and stamp < tx:
                        self.store.db.execute('INSERT OR REPLACE INTO corrections VALUES(?,?,?)',
                                              (self.wiki, rid, stamp))
                        self.store.db.execute('INSERT OR IGNORE INTO policy2_blocks VALUES(?,?)',
                                              (self.wiki, 'late_revision'))
                        self.store.db.execute('INSERT OR IGNORE INTO reconciliation_fences VALUES(?,?,?,?)',
                                              (self.wiki, tx, scope, tx))
                self.store.db.execute('UPDATE offsets SET next_offset=? WHERE topic=? AND partition=?',
                                      (end_offset, topic, partition))
                self.store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', (self.wiki,))
        if conflict:
            raise ContinuityConflict('revision sources conflict')
