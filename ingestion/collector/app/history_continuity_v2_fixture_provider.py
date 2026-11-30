"""Synthetic-only durable policy-2 provider; never authenticates real sources."""
import sqlite3
import uuid
from contextlib import closing
from datetime import datetime
from pathlib import Path

from ingestion.collector.app.history_bridge import _iso
from ingestion.collector.app.history_continuity_v2_store import (
    Conflict,
    Policy2Store,
    _number,
    _timestamp,
)
from ingestion.collector.app.history_continuity_v2_worker import Claim, _datetime


class FixtureProvider:
    """Tests use the same SQLite transaction for gap, job, receipts and T_x."""

    def __init__(self, store, *, fixture=False, clock, stage_root=None):
        if type(store) is not Policy2Store or fixture is not True or not callable(clock):
            raise ValueError('explicit synthetic fixture required')
        self.store, self.db, self.clock = store, store.db, clock
        root = Path(stage_root) if stage_root is not None else store.path.parent
        if any(part.is_symlink() for part in (root, *root.parents)) or not root.is_dir():
            raise ValueError('invalid synthetic stage root')
        self.stage_root = root.resolve()
        self.db.execute('BEGIN IMMEDIATE')
        try:
            version = self.db.execute('PRAGMA user_version').fetchone()[0]
            if version == 3:
                if (self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone()
                        or self.db.execute('SELECT 1 FROM invalidations LIMIT 1').fetchone()):
                    raise ValueError('unresolved store blocks fixture')
                self.db.execute('CREATE TABLE fixture_source (id INTEGER PRIMARY KEY,epoch INTEGER NOT NULL, '
                                'source TEXT NOT NULL,kafka TEXT NOT NULL,gap_start INTEGER,gap_end INTEGER)')
                self.db.execute('CREATE TABLE fixture_job (id INTEGER PRIMARY KEY,attempt TEXT NOT NULL, '
                                'epoch INTEGER NOT NULL,frontier INTEGER NOT NULL,gap_start INTEGER NOT NULL, '
                                'gap_end INTEGER NOT NULL,start INTEGER NOT NULL,end INTEGER NOT NULL, '
                                'lease_until INTEGER NOT NULL,started INTEGER NOT NULL)')
                self.db.execute('CREATE TABLE fixture_receipt (attempt TEXT PRIMARY KEY,epoch INTEGER NOT NULL, '
                                'start INTEGER NOT NULL,end INTEGER NOT NULL,rows INTEGER NOT NULL)')
                self.db.execute('INSERT INTO fixture_source VALUES(1,0,?,?,NULL,NULL)', ('unknown', 'unknown'))
                self.db.execute('PRAGMA user_version=4')
            elif version != 4:
                raise ValueError('invalid fixture store')
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def set_observation(self, *, epoch, source, kafka, gap_start=None, gap_end=None):
        _number(epoch)
        if source not in {'unknown', 'live', 'sse_gap', 'app_stop'} or kafka not in {'unknown', 'backlog', 'caught_up'}:
            raise ValueError('invalid synthetic observation')
        if source in {'sse_gap', 'app_stop'}:
            _number(gap_start)
            _number(gap_end)
            if gap_start >= gap_end:
                raise ValueError('invalid synthetic gap')
        elif gap_start is not None or gap_end is not None:
            raise ValueError('unexpected synthetic gap')
        with self.db:
            previous = self.db.execute('SELECT epoch FROM fixture_source WHERE id=1').fetchone()[0]
            if epoch < previous:
                raise ValueError('stale synthetic epoch')
            self.db.execute('UPDATE fixture_source SET epoch=?,source=?,kafka=?,gap_start=?,gap_end=? WHERE id=1',
                            (epoch, source, kafka, gap_start, gap_end))

    def _check(self, claim, now):
        if claim.start <= now - 29 * 86400 * 1_000_000:
            raise ValueError('synthetic source retention expired')
        wiki, tx = self.db.execute('SELECT wiki,tx FROM state').fetchone()
        source = self.db.execute('SELECT epoch,source,kafka,gap_start,gap_end FROM fixture_source WHERE id=1').fetchone()
        job = self.db.execute('SELECT attempt,epoch,frontier,gap_start,gap_end,start,end,lease_until,started '
                              'FROM fixture_job WHERE id=1').fetchone()
        if (not job or wiki != claim.wiki or tx != claim.tx or source !=
                (claim.epoch, 'sse_gap', 'caught_up', claim.gap_start, claim.gap_end)
                and source != (claim.epoch, 'app_stop', 'caught_up', claim.gap_start, claim.gap_end)
                or job[:7] != (claim.attempt, claim.epoch, claim.tx, claim.gap_start, claim.gap_end,
                               claim.start, claim.end) or now >= job[7]):
            raise ValueError('stale synthetic claim')
        return job

    def claim(self, wiki, now_us):
        _number(now_us)
        self.db.execute('BEGIN IMMEDIATE')
        try:
            stored_wiki, tx = self.db.execute('SELECT wiki,tx FROM state').fetchone()
            epoch, source, kafka, start, end = self.db.execute(
                'SELECT epoch,source,kafka,gap_start,gap_end FROM fixture_source WHERE id=1').fetchone()
            if wiki != stored_wiki:
                raise ValueError('wiki mismatch')
            if self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone():
                raise Conflict('unresolved revision conflict')
            if kafka == 'backlog':
                self.db.commit()
                return 'wait'
            if kafka != 'caught_up' or source not in {'sse_gap', 'app_stop'}:
                self.db.commit()
                return 'unknown'
            if start != tx or end > now_us or start < now_us - 29 * 86400 * 1_000_000:
                raise ValueError('synthetic gap bounds or retention invalid')
            row = self.db.execute('SELECT attempt,epoch,frontier,gap_start,gap_end,start,end,lease_until '
                                  'FROM fixture_job WHERE id=1').fetchone()
            if not row:
                row = (uuid.uuid4().hex, epoch, tx, start, end, start, min(end, start + 300_000_000),
                       now_us + 600_000_000)
                self.db.execute('INSERT INTO fixture_job VALUES(1,?,?,?,?,?,?,?,?,0)', row)
            claim = Claim(wiki, row[1], row[2], row[3], row[4], row[5], row[6], row[0])
            self._check(claim, now_us)
            self.db.commit()
            return claim
        except BaseException:
            self.db.rollback()
            raise

    def prepare_stage(self, claim):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            row = self._check(claim, _number(self.clock()))
            if not row[8]:
                self.db.execute('UPDATE fixture_job SET started=1 WHERE id=1')
            self.db.commit()
            return 'resume' if row[8] else 'new'
        except BaseException:
            self.db.rollback()
            raise

    def commit(self, claim, stage):
        if (not isinstance(stage, Path) or stage.name != 'policy2-' + claim.attempt + '.sqlite'
                or any(part.is_symlink() for part in (stage, *stage.parents))
                or stage.resolve().parent != self.stage_root or not stage.is_file()):
            raise ValueError('invalid synthetic stage')
        with closing(sqlite3.connect(stage.resolve().as_uri() + '?mode=ro', uri=True)) as source:
            source.execute('BEGIN')
            revisions = source.execute('PRAGMA table_info(revisions)').fetchall()
            run_columns = source.execute('PRAGMA table_info(run)').fetchall()
            conflict_columns = source.execute('PRAGMA table_info(bridge_conflict)').fetchall()
            if (source.execute('PRAGMA application_id').fetchone() != (0,)
                    or source.execute('PRAGMA user_version').fetchone() != (0,)
                    or [(row[1], row[5]) for row in revisions] != [
                        ('wiki', 1), ('revision_id', 2), ('event_time', 0), ('event_type', 0)]
                    or [row[3] for row in revisions] != [1, 1, 1, 1]
                    or [(row[1], row[5]) for row in run_columns] != [
                        ('id', 1), ('wiki', 0), ('start', 0), ('end', 0),
                        ('cursor', 0), ('complete', 0), ('missing', 0)]
                    or [(row[1], row[5]) for row in conflict_columns] != [('id', 1)]):
                raise ValueError('invalid synthetic stage schema')
            run = source.execute('SELECT wiki,start,end,cursor,complete,missing FROM run').fetchall()
            if (run != [(claim.wiki, _iso(_datetime(claim.start)), _iso(_datetime(claim.end)), None, 1, 0)]
                    or not source.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                          "AND name='bridge_conflict'").fetchone()
                    or source.execute('SELECT 1 FROM bridge_conflict LIMIT 1').fetchone()):
                raise ValueError('incomplete or conflicted synthetic stage')
            rows = [{'wiki': wiki, 'revision_id': rid,
                     'event_time': datetime.fromisoformat(stamp.replace('Z', '+00:00')),
                     'event_type': typ}
                    for wiki, rid, stamp, typ in source.execute(
                        'SELECT wiki,revision_id,event_time,event_type FROM revisions')]
            return self._commit_rows(claim, rows)

    def _commit_rows(self, claim, rows):
        self.db.execute('BEGIN IMMEDIATE')
        conflict = None
        try:
            job = self._check(claim, _number(self.clock()))
            if not job[8]:
                raise ValueError('synthetic stage was not started')
            if self.db.execute('SELECT 1 FROM conflicts LIMIT 1').fetchone():
                raise Conflict('unresolved revision conflict')
            checked = []
            seen = {}
            for row in rows:
                rid, stamp, typ = _number(row['revision_id'], positive=True), _timestamp(row['event_time']), row['event_type']
                if row['wiki'] != claim.wiki or typ not in {'edit', 'new'} or not claim.start <= stamp < claim.end:
                    raise ValueError('invalid synthetic revision')
                if rid in seen and seen[rid] != (stamp, typ):
                    raise ValueError('conflicting synthetic stage rows')
                seen[rid] = stamp, typ
                old = self.db.execute('SELECT event_time,event_type FROM revisions WHERE revision_id=?', (rid,)).fetchone()
                if old and old != (stamp, typ):
                    conflict = (rid, old[0], stamp)
                    break
                checked.append((rid, stamp, typ))
            if conflict:
                self.db.execute('INSERT INTO conflicts VALUES(?,?,?)', conflict)
                self.db.execute('UPDATE state SET generation=generation+1')
            else:
                for rid, stamp, typ in checked:
                    inserted = self.db.execute('INSERT OR IGNORE INTO revisions VALUES(?,?,NULL,?)',
                                               (rid, stamp, typ)).rowcount
                    if inserted:
                        self.db.execute('INSERT INTO minutes VALUES(?,1) ON CONFLICT(minute) '
                                        'DO UPDATE SET count=count+1', (stamp // 60_000_000 * 60_000_000,))
                self.db.execute('INSERT INTO fixture_receipt VALUES(?,?,?,?,?)',
                                (claim.attempt, claim.epoch, claim.start, claim.end, len(checked)))
                self.db.execute('UPDATE state SET tx=?,generation=generation+1', (claim.end,))
                if claim.end == claim.gap_end:
                    self.db.execute("UPDATE fixture_source SET source='unknown',gap_start=NULL,gap_end=NULL WHERE id=1")
                else:
                    self.db.execute('UPDATE fixture_source SET gap_start=? WHERE id=1', (claim.end,))
                self.db.execute('DELETE FROM fixture_job WHERE id=1')
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        if conflict:
            raise Conflict('synthetic revision conflict')
        return True
