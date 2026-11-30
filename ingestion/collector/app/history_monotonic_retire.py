"""Retire an obsolete overlap attempt without changing the canonical frontier."""
import hashlib
import json
import sqlite3
from contextlib import ExitStack, closing
from pathlib import Path

from ingestion.collector.app.history_bridge import BridgeError, _lock_writer
from ingestion.collector.app.history_continuity import ContinuityStore, _seconds
from ingestion.collector.app.history_continuity_worker import APPLICATION_ID


def retire_legacy_idle(store, worker_path, *, wiki):
    """Block an idle v1 worker from starting again without changing T_x."""
    path = Path(worker_path)
    if (type(store) is not ContinuityStore or store.readonly or wiki not in {'enwiki', 'viwiki'}
            or path.name != 'worker.sqlite' or path.is_symlink() or not path.is_file()):
        raise ValueError('invalid legacy worker state')
    path = path.resolve()
    with ExitStack() as stack:
        try:
            stack.enter_context(_lock_writer(path))
        except BridgeError:
            raise ValueError('legacy worker is active') from None
        db = stack.enter_context(closing(sqlite3.connect(path.as_uri() + '?mode=rw', uri=True)))
        db.execute('BEGIN IMMEDIATE')
        try:
            if (db.execute('PRAGMA application_id').fetchone() != (APPLICATION_ID,)
                    or db.execute('PRAGMA user_version').fetchone() != (2,)
                    or db.execute('SELECT 1 FROM pending LIMIT 1').fetchone()
                    or db.execute('SELECT 1 FROM blocked LIMIT 1').fetchone()
                    or store.db.execute('SELECT 1 FROM conflicts WHERE wiki=?', (wiki,)).fetchone()
                    or store.db.execute('SELECT 1 FROM reconciliation_fences WHERE wiki=?', (wiki,)).fetchone()):
                raise ValueError('legacy worker is not idle')
            scope, tx, _ = store._state(wiki)
            db.execute('CREATE TABLE retired_idle (wiki TEXT PRIMARY KEY, scope_start REAL NOT NULL, tx REAL NOT NULL)')
            db.execute('INSERT INTO retired_idle VALUES(?,?,?)', (wiki, scope, tx))
            db.execute('PRAGMA user_version=6')
            db.commit()
        except BaseException:
            db.rollback()
            raise


def adopt_legacy_fence(store, worker_path, *, wiki, end):
    """Widen an audited retired fence for the first approved monotonic interval."""
    path = Path(worker_path)
    if (type(store) is not ContinuityStore or store.readonly or wiki not in {'enwiki', 'viwiki'}
            or path.name != 'worker.sqlite' or path.is_symlink() or not path.is_file()):
        raise ValueError('invalid retired worker state')
    path, new_end = path.resolve(), _seconds(end)
    with ExitStack() as stack:
        try:
            stack.enter_context(_lock_writer(path))
        except BridgeError:
            raise ValueError('retired worker is active') from None
        db = stack.enter_context(closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)))
        db.execute('BEGIN')
        if (db.execute('PRAGMA application_id').fetchone() != (APPLICATION_ID,)
                or db.execute('PRAGMA user_version').fetchone() != (6,)
                or db.execute('SELECT 1 FROM pending LIMIT 1').fetchone()
                or db.execute('SELECT 1 FROM blocked LIMIT 1').fetchone()):
            raise ValueError('worker is not retired')
        rows = db.execute('SELECT wiki,scope_start,frontier,query_start,query_end,next_attempt,stages_json '
                          'FROM retired_pending').fetchall()
        if len(rows) != 1 or rows[0][0] != wiki:
            raise ValueError('retired pending identity mismatch')
        pending = rows[0]
        scope, frontier, start, old_end = map(_seconds, pending[1:5])
        try:
            manifests = json.loads(pending[6])
        except (TypeError, ValueError):
            raise ValueError('invalid retired stage manifest') from None
        if type(manifests) is not list or not manifests:
            raise ValueError('invalid retired stage manifest')
        for manifest in manifests:
            if (type(manifest) is not dict or set(manifest) != {'file', 'rows', 'sha256', 'complete'}
                    or type(manifest['file']) is not str or Path(manifest['file']).name != manifest['file']
                    or type(manifest['rows']) is not int or manifest['rows'] < 0
                    or type(manifest['complete']) is not bool):
                raise ValueError('invalid retired stage manifest')
            stage = path.parent / manifest['file']
            if stage.is_symlink() or not stage.is_file():
                raise ValueError('retired stage unavailable')
            try:
                stack.enter_context(_lock_writer(stage))
            except BridgeError:
                raise ValueError('retired stage is active') from None
            source = stack.enter_context(closing(sqlite3.connect(stage.as_uri() + '?mode=ro', uri=True)))
            source.execute('BEGIN')
            run = source.execute('SELECT wiki,start,end,complete,missing FROM run WHERE id=1').fetchone()
            if (not run or run[:3] != (wiki, pending[3], pending[4])
                    or run[3] != int(manifest['complete']) or run[4] != 0
                    or source.execute('SELECT 1 FROM bridge_conflict LIMIT 1').fetchone()):
                raise ValueError('retired stage identity mismatch')
            digest, count = hashlib.sha256(), 0
            for item in source.execute('SELECT wiki,revision_id,event_time,event_type '
                                       'FROM revisions ORDER BY wiki,revision_id'):
                item_wiki, rid, stamp_text, typ = item
                stamp = _seconds(stamp_text)
                if (item_wiki != wiki or type(rid) is not int or not 0 < rid < 2**63
                        or typ not in {'edit', 'new'} or not start <= stamp < old_end):
                    raise ValueError('invalid retired stage revision')
                if stamp < frontier and store.db.execute(
                        'SELECT event_time FROM revisions WHERE wiki=? AND revision_id=?',
                        (wiki, rid)).fetchone() != (stamp,):
                    raise ValueError('prior stage revision not matched in canonical')
                digest.update(json.dumps(item, separators=(',', ':')).encode() + b'\n')
                count += 1
            if count != manifest['rows'] or digest.hexdigest() != manifest['sha256']:
                raise ValueError('retired stage changed')
        with store._transaction():
            if (store._state(wiki)[:2] != (scope, frontier)
                    or store.db.execute('SELECT frontier,query_start,query_end FROM reconciliation_fences '
                                        'WHERE wiki=?', (wiki,)).fetchone() != (frontier, start, old_end)
                    or store.db.execute('SELECT 1 FROM conflicts WHERE wiki=?', (wiki,)).fetchone()
                    or store.db.execute('SELECT 1 FROM policy2_blocks WHERE wiki=?', (wiki,)).fetchone()):
                raise ValueError('retired canonical fence mismatch')
            authorization = store.db.execute('SELECT start_us,end_us FROM policy2_operator_gap WHERE wiki=?',
                                             (wiki,)).fetchone()
            if (authorization is None or authorization[0] != round(frontier * 1_000_000)
                    or not old_end <= new_end <= authorization[1] / 1_000_000):
                raise ValueError('retired fence is outside authorized interval')
            store.db.execute('CREATE TABLE IF NOT EXISTS policy2_retired_fences '
                             '(wiki TEXT PRIMARY KEY, frontier REAL NOT NULL, old_start REAL NOT NULL, '
                             'old_end REAL NOT NULL, adopted_end REAL NOT NULL, manifest TEXT NOT NULL)')
            store.db.execute('INSERT INTO policy2_retired_fences VALUES(?,?,?,?,?,?)',
                             (wiki, frontier, start, old_end, new_end, pending[6]))
            store.db.execute('UPDATE reconciliation_fences SET query_end=? WHERE wiki=?', (new_end, wiki))
            store.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=?', (wiki,))


def retire_legacy_pending(store, worker_path, *, wiki):
    """Archive the old pending row and fence the v1 worker; never remove a stage or fence."""
    path = Path(worker_path)
    if (type(store) is not ContinuityStore or store.readonly or wiki not in {'enwiki', 'viwiki'}
            or path.name != 'worker.sqlite' or path.is_symlink() or not path.is_file()):
        raise ValueError('invalid legacy worker state')
    path = path.resolve()
    with ExitStack() as stack:
        try:
            stack.enter_context(_lock_writer(path))
        except BridgeError:
            raise ValueError('legacy worker is active') from None
        db = stack.enter_context(closing(sqlite3.connect(path.as_uri() + '?mode=rw', uri=True)))
        db.execute('BEGIN IMMEDIATE')
        try:
            if (db.execute('PRAGMA application_id').fetchone() != (APPLICATION_ID,)
                    or db.execute('PRAGMA user_version').fetchone() != (2,)
                    or db.execute('SELECT 1 FROM blocked LIMIT 1').fetchone()):
                raise ValueError('unsupported or blocked legacy worker')
            rows = db.execute('SELECT wiki,scope_start,frontier,query_start,query_end,next_attempt FROM pending').fetchall()
            if len(rows) != 1 or rows[0][0] != wiki:
                raise ValueError('legacy pending identity mismatch')
            pending = rows[0]
            scope, tx, _ = store._state(wiki)
            start, end = _seconds(pending[3]), _seconds(pending[4])
            if (_seconds(pending[1]) != scope or _seconds(pending[2]) != tx
                    or not scope <= start < tx < end
                    or store.db.execute('SELECT frontier,query_start,query_end FROM reconciliation_fences '
                                        'WHERE wiki=?', (wiki,)).fetchone() != (tx, start, end)
                    or store.db.execute('SELECT 1 FROM conflicts WHERE wiki=?', (wiki,)).fetchone()):
                raise ValueError('legacy fence or frontier mismatch')
            digest = hashlib.sha256('\0'.join((wiki, pending[3], pending[4])).encode()).hexdigest()
            candidates = [path.parent / (prefix + digest + '.sqlite')
                          for prefix in ('', 'tracked-v2-', 'tracked-pageid-v1-')]
            stages = [candidate for candidate in candidates if candidate.is_file()]
            if not stages or any(stage.is_symlink() or stage.resolve().parent != path.parent for stage in stages):
                raise ValueError('legacy stages unavailable')
            manifests, prior_count = [], 0
            for stage in stages:
                try:
                    stack.enter_context(_lock_writer(stage))
                except BridgeError:
                    raise ValueError('legacy stage is active') from None
                with closing(sqlite3.connect(stage.as_uri() + '?mode=ro', uri=True)) as source:
                    source.execute('BEGIN')
                    run = source.execute('SELECT wiki,start,end,complete,missing FROM run WHERE id=1').fetchone()
                    if (not run or run[:3] != (wiki, pending[3], pending[4])
                            or run[3] not in (0, 1) or run[4] != 0
                            or source.execute('SELECT 1 FROM bridge_conflict LIMIT 1').fetchone()):
                        raise ValueError('legacy stage has conflict or missing revisions')
                    fingerprint = hashlib.sha256()
                    count = 0
                    for item in source.execute('SELECT wiki,revision_id,event_time,event_type '
                                               'FROM revisions ORDER BY wiki,revision_id'):
                        item_wiki, rid, stamp_text, typ = item
                        stamp = _seconds(stamp_text)
                        if (item_wiki != wiki or type(rid) is not int or not 0 < rid < 2**63
                                or typ not in {'edit', 'new'} or not start <= stamp < end):
                            raise ValueError('invalid legacy stage revision')
                        if stamp < tx:
                            prior_count += 1
                            canonical = store.db.execute('SELECT event_time FROM revisions '
                                                         'WHERE wiki=? AND revision_id=?', (wiki, rid)).fetchone()
                            if canonical != (stamp,):
                                raise ValueError('prior stage revision not matched in canonical')
                        fingerprint.update(json.dumps(item, separators=(',', ':')).encode() + b'\n')
                        count += 1
                    manifests.append({'file': stage.name, 'rows': count, 'sha256': fingerprint.hexdigest(),
                                      'complete': bool(run[3])})
            db.execute('CREATE TABLE retired_pending (wiki TEXT PRIMARY KEY, scope_start TEXT NOT NULL, '
                       'frontier TEXT NOT NULL, query_start TEXT NOT NULL, query_end TEXT NOT NULL, '
                       'next_attempt TEXT, stages_json TEXT NOT NULL)')
            db.execute('INSERT INTO retired_pending VALUES(?,?,?,?,?,?,?)',
                       (*pending, json.dumps(manifests, sort_keys=True, separators=(',', ':'))))
            db.execute('DELETE FROM pending WHERE wiki=?', (wiki,))
            db.execute('PRAGMA user_version=6')
            db.commit()
            return {'stages': len(stages), 'prior_rows': prior_count}
        except BaseException:
            db.rollback()
            raise
