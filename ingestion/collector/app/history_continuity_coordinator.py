"""Durable planning prototype; source claims require independent authentication.

This module does not fetch, commit repairs, advance T_x or authorize LIVE use.
The caller's observation and verifier are not themselves proof of provenance.
"""
import json
import sqlite3
import uuid
from dataclasses import asdict
from pathlib import Path

from ingestion.collector.app.history_continuity_scheduler import Gap, Observation, decide


class Coordinator:
    """Persist one source observation and reserve at most one recovery attempt."""

    def __init__(self, path, *, verify_observation):
        if not callable(verify_observation):
            raise ValueError('observation verifier required')
        self.verify_observation = verify_observation
        self.db = sqlite3.connect(Path(path), isolation_level=None)
        try:
            self.db.execute('BEGIN IMMEDIATE')
            app_id = self.db.execute('PRAGMA application_id').fetchone()[0]
            version = self.db.execute('PRAGMA user_version').fetchone()[0]
            tables = {row[0] for row in self.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if (app_id, version, tables) == (0, 0, set()):
                self.db.execute('CREATE TABLE coordinator_state ('
                                'id INTEGER PRIMARY KEY CHECK(id=1), generation INTEGER NOT NULL, '
                                'source_epoch INTEGER NOT NULL, tx INTEGER NOT NULL, observation TEXT NOT NULL)')
                self.db.execute('CREATE TABLE coordinator_attempt ('
                                'id INTEGER PRIMARY KEY CHECK(id=1), attempt TEXT NOT NULL, '
                                'epoch INTEGER NOT NULL, start INTEGER NOT NULL, end INTEGER NOT NULL)')
                self.db.execute('PRAGMA application_id=1464880451')
                self.db.execute('PRAGMA user_version=1')
            elif (app_id, version, tables) != (1464880451, 1, {'coordinator_state', 'coordinator_attempt'}):
                raise ValueError('unsupported coordinator database')
            self._validate_state()
            self.db.commit()
        except BaseException:
            self.db.rollback()
            self.db.close()
            raise

    def close(self):
        self.db.close()

    def state(self):
        return self.db.execute('SELECT generation,source_epoch,tx,observation FROM coordinator_state WHERE id=1').fetchone()

    def _validate_state(self):
        for table, columns in (('coordinator_state', ['id', 'generation', 'source_epoch', 'tx', 'observation']),
                               ('coordinator_attempt', ['id', 'attempt', 'epoch', 'start', 'end'])):
            if [row[1] for row in self.db.execute(f'PRAGMA table_info({table})')] != columns:
                raise ValueError('invalid coordinator schema')
        state = self.state()
        attempts = self.db.execute('SELECT attempt,epoch,start,end FROM coordinator_attempt').fetchall()
        if state is None:
            if attempts:
                raise ValueError('invalid coordinator state')
            return
        try:
            generation, epoch, tx, raw = state
            data = json.loads(raw)
            if data['gap'] is not None:
                data['gap'] = Gap(**data['gap'])
            observed = Observation(**data)
            decide(observed)
            if type(generation) is not int or generation < 1 or (epoch, tx) != (observed.source_epoch, observed.tx):
                raise ValueError('invalid coordinator state')
            if len(attempts) > 1:
                raise ValueError('invalid coordinator state')
            if attempts:
                attempt, attempt_epoch, start, end = attempts[0]
                if (not isinstance(attempt, str) or len(attempt) != 32
                        or any(char not in '0123456789abcdef' for char in attempt)
                        or attempt_epoch != epoch or observed.gap is None
                        or start != observed.gap.start or not start < end <= observed.gap.end
                        or end > start + 300):
                    raise ValueError('invalid coordinator state')
        except (TypeError, KeyError, json.JSONDecodeError, ValueError) as exc:
            raise ValueError('invalid coordinator state') from exc

    def plan(self, observation, *, expected_generation):
        if type(observation) is not Observation:
            raise ValueError('invalid observation')
        # Validation and verifier do not establish trusted source provenance.
        decision = decide(observation)
        if self.verify_observation(observation) is not True:
            raise ValueError('observation not authenticated')
        encoded = json.dumps(asdict(observation), sort_keys=True, separators=(',', ':'))
        self.db.execute('BEGIN IMMEDIATE')
        try:
            self._validate_state()
            current = self.state()
            actual = 0 if current is None else current[0]
            if type(expected_generation) is not int or expected_generation != actual:
                raise ValueError('stale coordinator generation')
            if current is not None and (observation.tx != current[2] or observation.source_epoch < current[1]):
                raise ValueError('frontier or epoch mismatch')
            existing = self.db.execute('SELECT attempt,epoch,start,end FROM coordinator_attempt WHERE id=1').fetchone()
            if existing:
                # Never silently reuse or redispatch an in-flight source request.
                self.db.commit()
                return {'action': 'inflight', 'attempt': existing[0], 'dispatch': False}
            self.db.execute('INSERT INTO coordinator_state VALUES(1,?,?,?,?) '
                            'ON CONFLICT(id) DO UPDATE SET generation=excluded.generation, '
                            'source_epoch=excluded.source_epoch,tx=excluded.tx,observation=excluded.observation',
                            (actual + 1, observation.source_epoch, observation.tx, encoded))
            attempt = None
            if decision.action == 'recover_gap':
                attempt = uuid.uuid4().hex
                self.db.execute('INSERT INTO coordinator_attempt VALUES(1,?,?,?,?)',
                                (attempt, observation.source_epoch, *decision.interval))
            self.db.commit()
            return {'action': decision.action, 'attempt': attempt, 'interval': decision.interval, 'dispatch': False}
        except BaseException:
            self.db.rollback()
            raise
