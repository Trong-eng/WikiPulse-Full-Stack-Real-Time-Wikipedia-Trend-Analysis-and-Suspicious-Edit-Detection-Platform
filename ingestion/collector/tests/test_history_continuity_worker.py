from datetime import datetime, timedelta, timezone

import pytest
import requests

BASE = datetime(2026, 11, 26, 12, tzinfo=timezone.utc)


class Store:
    def __init__(self, tx=BASE):
        self.scope = BASE - timedelta(days=1)
        self.tx = tx
        self.commits = []
        self.fence = None
        self.experimental_metadata_only_page_id = False

    def begin_reconciliation(self, wiki, *, frontier, query_start, query_end):
        assert frontier == self.tx and query_start <= frontier < query_end
        self.fence = (wiki, frontier, query_start, query_end)

    def hold_reconciliation(self, wiki):
        self.fence = self.fence or (wiki, self.tx, self.scope, self.tx)

    def frontier(self, wiki):
        return self.scope, self.tx

    def commit_interval(self, wiki, start, end, rows, *, missing=0, complete=True):
        assert start == self.tx and complete and missing == 0
        self.commits.append((wiki, start, end, list(rows)))
        self.tx = end
        self.fence = None


class Response:
    def __init__(self, payload, status=200, headers=None):
        self.payload, self.status_code, self.headers = payload, status, headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(response=self)

    def json(self):
        return self.payload


class Session:
    def __init__(self, pages):
        self.pages = iter(pages)
        self.requests = []

    def get(self, url, **kwargs):
        self.requests.append(kwargs)
        return next(self.pages)

    def close(self):
        pass


def test_drain_never_creates_interval_and_requires_clean_state(tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    session = Session([])
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(tmp_path / 'worker', store, session, clock=lambda: now) as worker:
            assert worker.drain_state('enwiki') == 'drain_ready'
            assert not session.requests
            store.hold_reconciliation('enwiki')
            assert worker.drain_state('enwiki') == 'drain_blocked'
            with worker.db:
                worker.db.execute('INSERT INTO blocked VALUES (?,?)', ('enwiki', 'source_conflict'))
            assert worker.drain_state('enwiki') == 'drain_blocked'


def test_drain_finishes_existing_interval_then_stops(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    session = Session([Response({'query': {'recentchanges': []},
                                 'continue': {'continue': '-||', 'rccontinue': 'opaque'}}),
                       Response({'query': {'recentchanges': []}})])
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(tmp_path / 'worker', store, session, clock=lambda: now) as worker:
            assert worker.step('enwiki') == 'pending'
            assert worker.drain_state('enwiki') == 'drain_pending'
            worker.clock = lambda: now + timedelta(minutes=1)
            assert worker.step('enwiki') == 'advanced'
            assert worker.drain_state('enwiki') == 'drain_ready'
            assert len(session.requests) == 2


@pytest.mark.parametrize('new_tx', [BASE - timedelta(minutes=1), BASE + timedelta(minutes=5)])
def test_drain_startup_preserves_stale_pending(tmp_path, new_tx):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    store = Store()
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: now) as worker:
        pending = worker._pending('enwiki', store.scope, store.tx, now)
    store.tx = new_tx
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: now, drain=True) as worker:
        saved = worker.db.execute('SELECT scope_start,frontier,query_start,query_end,next_attempt '
                                  'FROM pending WHERE wiki=?', ('enwiki',)).fetchone()
        assert saved == pending
        assert store.fence is not None


def test_drain_ready_is_temporary_when_kafka_late_event_rewinds(tmp_path):
    import json
    from types import SimpleNamespace

    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_kafka import KafkaContinuityConsumer
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker
    from ingestion.collector.tests.test_history_continuity_kafka import Consumer

    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(tmp_path / 'worker', store, Session([]),
                              clock=lambda: BASE + timedelta(minutes=30), drain=True) as worker:
            consumer = Consumer()
            adapter = KafkaContinuityConsumer(consumer, store, 'raw', 'enwiki')
            adapter.initialize()
            assert worker.drain_state('enwiki') == 'drain_ready'
            late = BASE - timedelta(seconds=30)
            payload = json.dumps({'wiki': 'enwiki', 'type': 'edit', 'revision': {'new': 91},
                                  'timestamp': int(late.timestamp()), 'page_id': 7,
                                  'collector_version': 'live-synthetic'}).encode()
            consumer.records = [SimpleNamespace(offset=10, value=payload)]
            assert adapter.poll_once(timeout_ms=0) == 1
            assert store.kafka_offset('raw', 0) == 11
            assert store.frontier('enwiki')[1] == BASE - timedelta(minutes=1)
            assert worker.drain_state('enwiki') == 'drain_ready'


def test_resume_pagination_preserves_original_interval(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    session = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T12:01:00Z'}]},
        'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
    with ContinuityWorker(tmp_path, store, session, clock=lambda: now) as worker:
        assert worker.step('enwiki') == 'pending'
    assert store.tx == BASE
    session = Session([Response({'query': {'recentchanges': [
        {'type': 'new', 'revid': 43, 'timestamp': '2026-11-26T12:03:00Z'}]}})])
    with ContinuityWorker(tmp_path, store, session, clock=lambda: now + timedelta(minutes=3)) as worker:
        assert worker.step('enwiki') == 'advanced'
    assert store.tx == BASE + timedelta(minutes=5)
    assert session.requests[0]['params']['rccontinue'] == 'opaque'
    assert [r['revision_id'] for r in store.commits[0][3]] == [42, 43]
    assert session.requests[0]['params']['rcstart'] == '2026-11-26T11:55:00Z'


def test_isolated_backup_restore_pending_then_metadata_upgrade(tmp_path, monkeypatch):
    """Rehearse one stopped synthetic writer; this is not a LIVE backup tool."""
    import sqlite3

    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    original = tmp_path / 'original'
    original.mkdir()
    worker_dir = original / 'worker'
    with ContinuityStore(original / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE,
                        [{'revision_id': 42, 'event_time': BASE - timedelta(seconds=30), 'page_id': None}])
        store.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=10)
        first = Session([Response({'query': {'recentchanges': [
            {'type': 'edit', 'revid': 43, 'timestamp': '2026-11-26T12:01:00Z'}]},
            'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
        with ContinuityWorker(worker_dir, store, first, clock=lambda: now) as worker:
            assert worker.step('enwiki') == 'pending'
        assert store.frontier('enwiki')[1] == BASE
        assert store.kafka_offset('raw', 0) == 10
        original_state = store.db.execute('SELECT * FROM state').fetchall()
        original_revisions = store.db.execute('SELECT * FROM revisions ORDER BY revision_id').fetchall()

    # Both source writers are closed. SQLite backup carries committed WAL content.
    backup = tmp_path / 'backup'
    restored = tmp_path / 'restored'
    (backup / 'worker').mkdir(parents=True)
    (restored / 'worker').mkdir(parents=True)
    for path in [original / 'canonical.sqlite', *worker_dir.glob('*.sqlite')]:
        relative = path.relative_to(original)
        for source_path, target in ((path, backup / relative), (backup / relative, restored / relative)):
            with sqlite3.connect(source_path.as_uri() + '?mode=ro', uri=True) as source, sqlite3.connect(target) as dest:
                source.backup(dest)
                assert dest.execute('PRAGMA quick_check').fetchone() == ('ok',)
    stages = list((restored / 'worker').glob('tracked-*.sqlite'))
    assert len(stages) == 1
    source_stage = next(worker_dir.glob('tracked-*.sqlite'))
    with sqlite3.connect(source_stage) as source, sqlite3.connect(stages[0]) as restored_stage:
        for table in ('run', 'revisions'):
            assert source.execute(f'SELECT * FROM {table}').fetchall() == restored_stage.execute(
                f'SELECT * FROM {table}').fetchall()

    session = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 44, 'timestamp': '2026-11-26T12:03:00Z'}]}})])
    with ContinuityStore(restored / 'canonical.sqlite') as store:
        assert store.db.execute('SELECT * FROM state').fetchall() == original_state
        assert store.db.execute('SELECT * FROM revisions ORDER BY revision_id').fetchall() == original_revisions
        with ContinuityWorker(restored / 'worker', store, session,
                              clock=lambda: now + timedelta(minutes=3), drain=True) as worker:
            assert worker.drain_state('enwiki') == 'drain_pending'
            assert worker.step('enwiki') == 'advanced'
            assert worker.drain_state('enwiki') == 'drain_ready'
        assert session.requests[0]['params']['rccontinue'] == 'opaque'
        assert store.frontier('enwiki')[1] == BASE + timedelta(minutes=5)
        assert store.kafka_offset('raw', 0) == 10
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (3,)
    with ContinuityStore(original / 'canonical.sqlite', readonly=True) as original_store:
        assert original_store.frontier('enwiki')[1] == BASE
        assert original_store.kafka_offset('raw', 0) == 10

    # Upgrade only this restored synthetic copy after its pending work is drained.
    metadata = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 43, 'pageid': 8, 'timestamp': '2026-11-26T12:01:00Z'}]}})])
    with ContinuityStore(restored / 'canonical.sqlite', experimental_metadata_only_page_id=True) as store:
        before_minutes = store.db.execute('SELECT minute,count FROM minutes ORDER BY minute').fetchall()
        with ContinuityWorker(restored / 'worker', store, metadata,
                              clock=lambda: now + timedelta(minutes=6), page_ids=True) as worker:
            assert worker.step('enwiki') == 'advanced'
            assert worker.db.execute('PRAGMA user_version').fetchone() == (4,)
        assert store.frontier('enwiki')[1] == BASE + timedelta(minutes=10)
        assert store.kafka_offset('raw', 0) == 10
        assert store.db.execute('SELECT page_id FROM revisions WHERE revision_id=43').fetchone() == (8,)
        assert store.db.execute('SELECT minute,count FROM minutes ORDER BY minute').fetchall() == before_minutes
        with ContinuityWorker(restored / 'worker', store, Session([]),
                              clock=lambda: now + timedelta(minutes=6), page_ids=True) as worker:
            assert worker.drain_state('enwiki') == 'drain_ready'
    with ContinuityStore(backup / 'canonical.sqlite', readonly=True) as saved:
        assert saved.frontier('enwiki')[1] == BASE
        assert saved.kafka_offset('raw', 0) == 10
        assert saved.db.execute('SELECT * FROM state').fetchall() == original_state
        assert saved.db.execute('SELECT * FROM revisions ORDER BY revision_id').fetchall() == original_revisions


@pytest.mark.parametrize('drain_first', [True, False])
def test_crash_after_canonical_commit_stays_fenced_on_restart(tmp_path, monkeypatch, drain_first):
    """The canonical commit and pending deletion are separate transactions."""
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    canonical = tmp_path / 'canonical.sqlite'
    worker_dir = tmp_path / 'worker'
    first = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 43, 'timestamp': '2026-11-26T12:01:00Z'}]}})])
    with ContinuityStore(canonical) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        store.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=10)
        commit = store.commit_interval

        def crash_after_commit(*args, **kwargs):
            commit(*args, **kwargs)
            raise RuntimeError('synthetic crash after canonical commit')

        with ContinuityWorker(worker_dir, store, first, clock=lambda: now) as worker:
            monkeypatch.setattr(store, 'commit_interval', crash_after_commit)
            with pytest.raises(RuntimeError, match='synthetic crash'):
                worker.step('enwiki')
            pending = worker.db.execute('SELECT * FROM pending').fetchall()
            assert len(pending) == 1
        assert store.frontier('enwiki')[1] == BASE + timedelta(minutes=5)
        assert store.kafka_offset('raw', 0) == 10
        monkeypatch.setattr(store, 'commit_interval', commit)

    if drain_first:
        with ContinuityStore(canonical) as store:
            with ContinuityWorker(worker_dir, store, Session([]), clock=lambda: now + timedelta(minutes=1),
                                  drain=True) as worker:
                assert worker.drain_state('enwiki') == 'drain_blocked'
                assert worker.db.execute('SELECT * FROM pending').fetchall() == pending
                assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
            assert store.frontier('enwiki')[1] == BASE + timedelta(minutes=5)

    # The protected interval cannot be narrowed without proof. A normal restart
    # must preserve the pending checkpoint while reporting reconciliation.
    next_page = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 43, 'timestamp': '2026-11-26T12:01:00Z'},
        {'type': 'edit', 'revid': 44, 'timestamp': '2026-11-26T12:06:00Z'}]}})])
    with ContinuityStore(canonical) as store:
        with ContinuityWorker(worker_dir, store, next_page, clock=lambda: now + timedelta(minutes=2)) as worker:
            assert worker.step('enwiki') == 'reconciliation'
            assert worker.db.execute('SELECT * FROM pending').fetchall() == pending
        assert store.frontier('enwiki')[1] == BASE + timedelta(minutes=5)
        assert store.kafka_offset('raw', 0) == 10
        assert store.db.execute('SELECT revision_id FROM revisions ORDER BY revision_id').fetchall() == [(43,)]
        assert store.db.execute('SELECT sum(count) FROM minutes').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


@pytest.mark.xfail(strict=True, reason='completed stage can be reused after rewind')
def test_rewind_same_interval_with_completed_stage_fails_closed(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    first = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 43, 'timestamp': '2026-11-26T12:01:00Z'}]}})])
    worker_dir = tmp_path / 'worker'
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(worker_dir, store, first, clock=lambda: now) as worker:
            assert worker.step('enwiki') == 'advanced'
        store.apply_kafka([{'wiki': 'enwiki', 'revision_id': 44,
                            'event_time': BASE + timedelta(seconds=30), 'page_id': None}],
                          topic='raw', partition=0, start_offset=10, end_offset=11)
        assert store.frontier('enwiki')[1] == BASE
        # An RC revision now visible was absent from the previous response.
        later = Session([Response({'query': {'recentchanges': [
            {'type': 'edit', 'revid': 45, 'timestamp': '2026-11-26T12:02:00Z'}]}})])
        with ContinuityWorker(worker_dir, store, later, clock=lambda: now + timedelta(minutes=1)) as worker:
            assert worker.step('enwiki') == 'reconciliation'
            assert worker.db.execute('SELECT count(*) FROM pending').fetchone() == (1,)
            assert len(later.requests) == 0
        assert store.frontier('enwiki')[1] == BASE
        assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM revisions WHERE revision_id=45').fetchone() == (0,)


def test_attempt_mode_refetches_same_bounds_after_rewind(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    initial = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 43, 'timestamp': '2026-11-26T12:01:00Z'}]}})])
    worker_dir = tmp_path / 'worker'
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(worker_dir, store, initial, clock=lambda: now, attempt_ids=True) as worker:
            assert worker.step('enwiki') == 'advanced'
        store.apply_kafka([{'wiki': 'enwiki', 'revision_id': 44,
                            'event_time': BASE + timedelta(seconds=30), 'page_id': None}],
                          topic='raw', partition=0, start_offset=10, end_offset=11)
        later = Session([Response({'query': {'recentchanges': [
            {'type': 'edit', 'revid': 43, 'timestamp': '2026-11-26T12:01:00Z'},
            {'type': 'edit', 'revid': 45, 'timestamp': '2026-11-26T12:02:00Z'}]}})])
        with ContinuityWorker(worker_dir, store, later, clock=lambda: now + timedelta(minutes=1),
                              attempt_ids=True) as worker:
            assert worker.step('enwiki') == 'advanced'
            assert len(later.requests) == 1
        assert store.db.execute('SELECT count(*) FROM revisions WHERE revision_id=45').fetchone() == (1,)


def test_attempt_mode_restarts_pending_with_same_stage_and_blocks_downgrade(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    first = Session([Response({'query': {'recentchanges': []},
                               'continue': {'continue': '-||', 'rccontinue': 'saved'}})])
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(tmp_path / 'worker', store, first, clock=lambda: now, attempt_ids=True) as worker:
            assert worker.step('enwiki') == 'pending'
            attempt = worker.db.execute('SELECT attempt_id FROM attempts').fetchone()
        with pytest.raises(ValueError, match='attempt ID mode'):
            ContinuityWorker(tmp_path / 'worker', store, Session([]), clock=lambda: now)
        second = Session([Response({'query': {'recentchanges': []}})])
        with ContinuityWorker(tmp_path / 'worker', store, second, clock=lambda: now + timedelta(minutes=1),
                              attempt_ids=True) as worker:
            assert worker.db.execute('SELECT attempt_id FROM attempts').fetchone() == attempt
            assert worker.step('enwiki') == 'advanced'
            assert second.requests[0]['params']['rccontinue'] == 'saved'


def test_attempt_mode_refuses_legacy_pending_before_store_mutation(tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(tmp_path / 'worker', store, Session([]), clock=lambda: now) as worker:
            worker._pending('enwiki', BASE - timedelta(days=1), BASE, now)
        before = store.db.execute('SELECT * FROM state').fetchall()
        with pytest.raises(ValueError, match='legacy pending'):
            ContinuityWorker(tmp_path / 'worker', store, Session([]), clock=lambda: now, attempt_ids=True)
        assert store.db.execute('SELECT * FROM state').fetchall() == before
        assert store.db.execute('SELECT * FROM reconciliation_fences').fetchall() == []


def test_attempt_mode_preserves_pending_after_commit_before_delete_failure(tmp_path, monkeypatch):
    import sqlite3

    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(tmp_path / 'worker', store, Session([Response({'query': {'recentchanges': []}})]),
                              clock=lambda: now, attempt_ids=True) as worker:
            worker.db.execute("CREATE TRIGGER reject_pending_delete BEFORE DELETE ON pending "
                              "BEGIN SELECT RAISE(ABORT, 'synthetic crash'); END")
            with pytest.raises(sqlite3.IntegrityError):
                worker.step('enwiki')
            attempt = worker.db.execute('SELECT attempt_id FROM attempts').fetchone()
        with ContinuityWorker(tmp_path / 'worker', store, Session([]), clock=lambda: now,
                              attempt_ids=True) as worker:
            assert worker.step('enwiki') == 'reconciliation'
            assert worker.db.execute('SELECT attempt_id FROM attempts').fetchone() == attempt
            assert worker.db.execute('SELECT count(*) FROM pending').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


def test_attempt_mode_rejects_memory_switch_before_store_mutation(tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(tmp_path / 'worker', store, Session([]), attempt_ids=True) as worker:
            worker.attempt_ids = False
            with pytest.raises(ValueError, match='attempt'):
                worker.step('enwiki')
            assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (0,)
            assert worker.db.execute('SELECT count(*) FROM pending').fetchone() == (0,)


def test_attempt_mode_missing_started_stage_never_restarts_from_empty(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    session = Session([Response({'query': {'recentchanges': []},
                                 'continue': {'continue': '-||', 'rccontinue': 'saved'}})])
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(tmp_path / 'worker', store, session, clock=lambda: now, attempt_ids=True) as worker:
            assert worker.step('enwiki') == 'pending'
            pending = worker.db.execute('SELECT * FROM pending').fetchall()
            stage = next((tmp_path / 'worker').glob('attempt-v1-*.sqlite'))
        stage.unlink()
        with ContinuityWorker(tmp_path / 'worker', store, Session([]), clock=lambda: now + timedelta(minutes=1),
                              attempt_ids=True) as worker:
            with pytest.raises(ValueError, match='missing'):
                worker.step('enwiki')
            assert worker.db.execute('SELECT * FROM pending').fetchall() == pending
        assert not stage.exists()
        assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


def test_opt_in_page_ids_survive_pagination_and_restart(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    first = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'pageid': 8, 'timestamp': '2026-11-26T12:01:00Z'}]},
        'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
    with ContinuityWorker(tmp_path, store, first, clock=lambda: now, page_ids=True) as worker:
        assert worker.step('enwiki') == 'pending'
    second = Session([Response({'query': {'recentchanges': [
        {'type': 'new', 'revid': 43, 'pageid': 9, 'timestamp': '2026-11-26T12:03:00Z'}]}})])
    with ContinuityWorker(tmp_path, store, second, clock=lambda: now + timedelta(minutes=3), page_ids=True) as worker:
        assert worker.step('enwiki') == 'advanced'
    assert second.requests[0]['params']['rccontinue'] == 'opaque'
    assert [(r['revision_id'], r['page_id']) for r in store.commits[0][3]] == [(42, 8), (43, 9)]


def test_page_id_mode_cannot_switch_with_pending_legacy_interval(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    session = Session([Response({'query': {'recentchanges': []},
                                 'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
    with ContinuityWorker(tmp_path, store, session, clock=lambda: now) as worker:
        assert worker.step('enwiki') == 'pending'
    original_fence = store.fence
    store.fence = None
    with pytest.raises(ValueError, match='pending'):
        ContinuityWorker(tmp_path, store, Session([]), clock=lambda: now, page_ids=True)
    assert store.tx == BASE and store.fence is None
    store.fence = original_fence


def test_page_id_mode_must_remain_enabled_on_restart(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    first = Session([Response({'query': {'recentchanges': []},
                               'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
    with ContinuityWorker(tmp_path, store, first, clock=lambda: now, page_ids=True) as worker:
        assert worker.step('enwiki') == 'pending'
    store.fence = None
    with pytest.raises(ValueError, match='mode'):
        ContinuityWorker(tmp_path, store, Session([]), clock=lambda: now)
    assert store.tx == BASE and store.fence is None


@pytest.mark.parametrize('original,changed', [(False, True), (True, False)])
def test_page_id_metadata_policy_cannot_change_during_restart(tmp_path, monkeypatch, original, changed):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    store.experimental_metadata_only_page_id = original
    session = Session([Response({'query': {'recentchanges': []},
                                 'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
    with ContinuityWorker(tmp_path, store, session, clock=lambda: now, page_ids=True) as worker:
        assert worker.step('enwiki') == 'pending'
        before = (worker.db.execute('PRAGMA user_version').fetchone(),
                  worker.db.execute('SELECT * FROM pending').fetchall())
    store.fence = None
    store.experimental_metadata_only_page_id = changed
    with pytest.raises(ValueError, match='policy'):
        ContinuityWorker(tmp_path, store, Session([]), clock=lambda: now, page_ids=True)
    assert store.tx == BASE and store.fence is None
    import sqlite3
    with sqlite3.connect(tmp_path / 'worker.sqlite') as db:
        assert (db.execute('PRAGMA user_version').fetchone(), db.execute('SELECT * FROM pending').fetchall()) == before


def test_ambiguous_old_page_id_mode_is_rejected_without_restore(tmp_path):
    import sqlite3

    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    store = Store()
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: BASE, page_ids=True):
        pass
    with sqlite3.connect(tmp_path / 'worker.sqlite') as db:
        db.execute('DROP TABLE page_id_mode')
        db.execute('CREATE TABLE page_id_mode (enabled INTEGER NOT NULL CHECK(enabled=1))')
        db.execute('INSERT INTO page_id_mode VALUES (1)')
        db.execute('PRAGMA user_version=3')
        db.execute('INSERT INTO pending VALUES(?,?,?,?,?,NULL)',
                   ('enwiki', '2026-11-25T12:00:00Z', '2026-11-26T12:00:00Z',
                    '2026-11-26T11:55:00Z', '2026-11-26T12:05:00Z'))
    before_fence, before_tx = store.fence, store.tx
    with pytest.raises(ValueError, match='policy'):
        ContinuityWorker(tmp_path, store, Session([]), clock=lambda: BASE, page_ids=True)
    assert (store.fence, store.tx) == (before_fence, before_tx)
    with sqlite3.connect(tmp_path / 'worker.sqlite') as db:
        assert db.execute('PRAGMA user_version').fetchone() == (3,)
        assert db.execute('SELECT count(*) FROM pending').fetchone() == (1,)


def test_metadata_policy_requires_page_id_mode_before_creating_worker(tmp_path):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    store = Store()
    store.experimental_metadata_only_page_id = True
    worker_path = tmp_path / 'worker'
    with pytest.raises(ValueError, match='policy'):
        ContinuityWorker(worker_path, store, Session([]), clock=lambda: BASE)
    assert not worker_path.exists() and store.tx == BASE and store.fence is None


def test_metadata_policy_cannot_change_during_worker_lifetime(tmp_path):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    store = Store()
    store.experimental_metadata_only_page_id = False
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: BASE + timedelta(minutes=30),
                          page_ids=True) as worker:
        store.experimental_metadata_only_page_id = True
        with pytest.raises(ValueError, match='policy'):
            worker.step('enwiki')
        assert worker.db.execute('SELECT count(*) FROM pending').fetchone() == (0,)
        assert store.tx == BASE and store.fence is None


def test_page_id_mode_cannot_change_during_worker_lifetime(tmp_path):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    store = Store()
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: BASE + timedelta(minutes=30),
                          page_ids=True) as worker:
        worker.page_ids = False
        with pytest.raises(ValueError, match='mode'):
            worker.step('enwiki')
        assert worker.db.execute('SELECT count(*) FROM pending').fetchone() == (0,)
        assert store.tx == BASE and store.fence is None


def test_page_id_mode_requires_explicit_store_policy(tmp_path):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    store = Store()
    del store.experimental_metadata_only_page_id
    worker_path = tmp_path / 'worker'
    with pytest.raises(ValueError, match='policy'):
        ContinuityWorker(worker_path, store, Session([]), clock=lambda: BASE, page_ids=True)
    assert not worker_path.exists() and store.tx == BASE and store.fence is None


def test_metadata_policy_change_during_fetch_keeps_fence(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    store.experimental_metadata_only_page_id = False

    class ChangingSession(Session):
        def get(self, url, **kwargs):
            store.experimental_metadata_only_page_id = True
            return super().get(url, **kwargs)

    session = ChangingSession([Response({'query': {'recentchanges': []}})])
    with ContinuityWorker(tmp_path, store, session, clock=lambda: now, page_ids=True) as worker:
        with pytest.raises(ValueError, match='policy'):
            worker.step('enwiki')
        assert store.tx == BASE and store.fence is not None and not store.commits


def test_invalid_pinned_policy_is_rejected_without_restore(tmp_path):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    store = Store()
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: BASE, page_ids=True) as worker:
        worker.db.execute('DROP TABLE page_id_mode')
        worker.db.execute('CREATE TABLE page_id_mode (enabled INTEGER, metadata_policy_version INTEGER)')
        worker.db.execute('INSERT INTO page_id_mode VALUES (1,9)')
        worker.db.commit()
    with pytest.raises(ValueError, match='policy'):
        ContinuityWorker(tmp_path, store, Session([]), clock=lambda: BASE, page_ids=True)
    assert store.tx == BASE and store.fence is None


def test_page_id_mode_rejects_legacy_bridge_receipt_before_mutation(tmp_path):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    store = Store()
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: BASE, page_ids=True) as worker:
        with pytest.raises(ValueError, match='receipt'):
            worker.reuse_bridge('enwiki', tmp_path / 'old.sqlite', receipt={})
    assert store.tx == BASE and store.fence is None


def test_page_id_enrichment_in_overlap_preserves_real_store_rewind(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    session = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'pageid': 8, 'timestamp': '2026-11-26T11:59:30Z'},
        {'type': 'edit', 'revid': 43, 'pageid': 9, 'timestamp': '2026-11-26T12:01:00Z'}]}})])
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE,
                        [{'revision_id': 42, 'event_time': BASE - timedelta(seconds=30), 'page_id': None}])
        with ContinuityWorker(tmp_path / 'worker', store, session, clock=lambda: now, page_ids=True) as worker:
            assert worker.step('enwiki') == 'reconciliation'
            assert store.frontier('enwiki')[1] == BASE - timedelta(minutes=1)
            assert store.db.execute('SELECT revision_id,page_id FROM revisions ORDER BY revision_id').fetchall() == [
                (42, 8), (43, 9)]
            assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


def test_page_id_metadata_policy_can_be_injected_on_isolated_worker_copy(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    session = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'pageid': 8, 'timestamp': '2026-11-26T11:59:30Z'}]}})])
    with ContinuityStore(tmp_path / 'isolated-copy.sqlite', experimental_metadata_only_page_id=True) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE,
                        [{'revision_id': 42, 'event_time': BASE - timedelta(seconds=30), 'page_id': None}])
        minutes = store.db.execute('SELECT minute,count FROM minutes').fetchall()
        with ContinuityWorker(tmp_path / 'isolated-worker', store, session, clock=lambda: now, page_ids=True) as worker:
            assert worker.step('enwiki') == 'advanced'
            assert store.frontier('enwiki')[1] == BASE + timedelta(minutes=5)
            assert store.db.execute('SELECT page_id FROM revisions').fetchone() == (8,)
            assert store.db.execute('SELECT minute,count FROM minutes').fetchall() == minutes


@pytest.mark.parametrize('corruption', ['wiki', 'type', 'timestamp'])
def test_page_id_stage_corruption_never_commits(tmp_path, monkeypatch, corruption):
    import sqlite3

    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    session = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'pageid': 8, 'timestamp': '2026-11-26T12:01:00Z'}]},
        'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
    with ContinuityWorker(tmp_path, store, session, clock=lambda: now, page_ids=True) as worker:
        assert worker.step('enwiki') == 'pending'
        start, end = worker.db.execute('SELECT query_start,query_end FROM pending').fetchone()
        stage = worker._stage_path('enwiki', start, end)
    with sqlite3.connect(stage) as db:
        db.execute('UPDATE run SET complete=1,cursor=NULL')
        column, value = {'wiki': ('wiki', 'viwiki'), 'type': ('event_type', 'log'),
                         'timestamp': ('event_time', '2026-11-26T11:00:00Z')}[corruption]
        db.execute('UPDATE revisions SET ' + column + '=?', (value,))
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: now, page_ids=True) as worker:
        with pytest.raises(ValueError):
            worker.step('enwiki')
        assert store.tx == BASE and store.fence is not None and store.commits == []


def test_corrupt_second_stage_row_rolls_back_real_store(tmp_path, monkeypatch):
    import sqlite3

    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    first = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'pageid': 8, 'timestamp': '2026-11-26T12:01:00Z'}]},
        'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(tmp_path / 'worker', store, first, clock=lambda: now, page_ids=True) as worker:
            assert worker.step('enwiki') == 'pending'
            start, end = worker.db.execute('SELECT query_start,query_end FROM pending').fetchone()
            stage = worker._stage_path('enwiki', start, end)
        with sqlite3.connect(stage) as db:
            db.execute('UPDATE run SET complete=1,cursor=NULL')
            db.execute("INSERT INTO revisions VALUES ('enwiki',43,'2026-11-26T12:02:00Z','log',9)")
        with ContinuityWorker(tmp_path / 'worker', store, Session([]), clock=lambda: now, page_ids=True) as worker:
            with pytest.raises(ValueError):
                worker.step('enwiki')
            assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (0,)
            assert store.db.execute('SELECT count(*) FROM minutes').fetchone() == (0,)
            assert store.frontier('enwiki')[1] == BASE
            assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


def test_stage_header_and_rows_are_read_from_same_wal_snapshot(tmp_path, monkeypatch):
    import sqlite3

    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    first = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'pageid': 8, 'timestamp': '2026-11-26T12:01:00Z'}]},
        'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
    with ContinuityWorker(tmp_path, store, first, clock=lambda: now, page_ids=True) as worker:
        assert worker.step('enwiki') == 'pending'
        start, end = worker.db.execute('SELECT query_start,query_end FROM pending').fetchone()
        stage = worker._stage_path('enwiki', start, end)
    with sqlite3.connect(stage) as db:
        db.execute('UPDATE run SET complete=1,cursor=NULL')
    commit = store.commit_interval
    def mutate_then_commit(*args, **kwargs):
        with sqlite3.connect(stage) as other:
            other.execute("UPDATE revisions SET event_type='log' WHERE revision_id=42")
        return commit(*args, **kwargs)
    monkeypatch.setattr(store, 'commit_interval', mutate_then_commit)
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: now, page_ids=True) as worker:
        assert worker.step('enwiki') == 'advanced'
    assert store.commits[0][3][0]['page_id'] == 8


def test_complete_stage_with_cursor_is_not_committed(tmp_path, monkeypatch):
    import sqlite3

    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    first = Session([Response({'query': {'recentchanges': []},
                               'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
    with ContinuityWorker(tmp_path, store, first, clock=lambda: now, page_ids=True) as worker:
        assert worker.step('enwiki') == 'pending'
        start, end = worker.db.execute('SELECT query_start,query_end FROM pending').fetchone()
        stage = worker._stage_path('enwiki', start, end)
    with sqlite3.connect(stage) as db:
        db.execute('UPDATE run SET complete=1')
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: now, page_ids=True) as worker:
        with pytest.raises(ValueError):
            worker.step('enwiki')
    assert store.tx == BASE and store.fence is not None and not store.commits


def test_missing_revision_blocks_advance(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    session = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'timestamp': '2026-11-26T12:01:00Z'}]}})])
    with ContinuityWorker(tmp_path, store, session, clock=lambda: now) as worker:
        assert worker.step('viwiki') == 'missing_revision'
        assert worker.step('viwiki') == 'missing_revision'
    assert store.tx == BASE and not store.commits and len(session.requests) == 1


def test_retention_and_current_time_do_not_advance(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(days=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: now) as worker:
        assert worker.step('enwiki') == 'snapshot_required'
    assert store.tx == BASE
    store = Store(tx=now - timedelta(minutes=1))
    with ContinuityWorker(tmp_path / 'near', store, Session([]), clock=lambda: now) as worker:
        assert worker.step('enwiki') == 'waiting'
    assert not store.commits


def test_retry_after_is_persisted_without_advancing(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    session = Session([Response({}, status=429, headers={'Retry-After': '90'})])
    with ContinuityWorker(tmp_path, store, session, clock=lambda: now) as worker:
        assert worker.step('enwiki') == 'retry'
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: now + timedelta(seconds=60)) as worker:
        assert worker.step('enwiki') == 'retry'
    assert not store.commits and store.tx == BASE


def test_worker_fences_canonical_before_source_and_keeps_fence_during_pagination(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()

    class FencedSession(Session):
        def get(self, url, **kwargs):
            assert store.fence == ('enwiki', BASE, BASE - timedelta(minutes=5), BASE + timedelta(minutes=5))
            return super().get(url, **kwargs)

    first = FencedSession([Response({'query': {'recentchanges': []},
                                     'continue': {'continue': '-||', 'rccontinue': 'cursor'}})])
    with ContinuityWorker(tmp_path, store, first, clock=lambda: now) as worker:
        assert worker.step('enwiki') == 'pending'
        assert store.fence is not None and store.tx == BASE
    with ContinuityWorker(tmp_path, store, Session([]), clock=lambda: now + timedelta(seconds=1)) as worker:
        assert store.fence is not None
        assert worker.step('enwiki') == 'retry'
    assert store.fence is not None and store.tx == BASE


def test_invalid_configuration_fails(tmp_path):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    with pytest.raises(ValueError):
        ContinuityWorker(tmp_path, Store(), Session([]), interval_minutes=0)


def test_source_revision_conflict_is_durable_across_worker_restart(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    first = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T12:01:00Z', 'user': 'synthetic-private'}]},
        'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
    with ContinuityWorker(tmp_path, store, first, clock=lambda: now) as worker:
        assert worker.step('enwiki') == 'pending'
    second = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T12:02:00Z', 'user': 'synthetic-private'}]}})])
    with ContinuityWorker(tmp_path, store, second, clock=lambda: now + timedelta(seconds=13)) as worker:
        assert worker.step('enwiki') == 'reconciliation'
    third = Session([])
    with ContinuityWorker(tmp_path, store, third, clock=lambda: now + timedelta(minutes=2)) as worker:
        assert worker.step('enwiki') == 'reconciliation'
    assert not third.requests and not store.commits and store.tx == BASE
    for path in tmp_path.glob('*.sqlite'):
        assert b'synthetic-private' not in path.read_bytes()


def test_source_conflict_marker_survives_crash_before_worker_marker(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    pages = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T12:01:00Z'},
        {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T12:02:00Z'}]}})])
    with ContinuityWorker(tmp_path, store, pages, clock=lambda: now) as worker:
        def crash(*args):
            raise SystemExit('synthetic crash')

        monkeypatch.setattr(worker, '_mark_blocked', crash)
        with pytest.raises(SystemExit):
            worker.step('enwiki')
    after_restart = Session([])
    with ContinuityWorker(tmp_path, store, after_restart, clock=lambda: now + timedelta(minutes=1)) as worker:
        assert worker.step('enwiki') == 'reconciliation'
    assert not after_restart.requests and not store.commits and store.tx == BASE


def test_source_conflict_marker_survives_frontier_rewind_before_restart(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    pages = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T12:01:00Z'},
        {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T12:02:00Z'}]}})])
    with ContinuityWorker(tmp_path, store, pages, clock=lambda: now) as worker:
        def crash(*args):
            raise SystemExit('synthetic crash')

        monkeypatch.setattr(worker, '_mark_blocked', crash)
        with pytest.raises(SystemExit):
            worker.step('enwiki')
    store.tx -= timedelta(minutes=1)
    after_restart = Session([])
    with ContinuityWorker(tmp_path, store, after_restart, clock=lambda: now + timedelta(minutes=1)) as worker:
        assert worker.step('enwiki') == 'reconciliation'
    assert not after_restart.requests and not store.commits


def test_source_conflict_marker_blocks_cached_bridge_reuse_after_restart(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    store = Store()
    pages = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T12:01:00Z'},
        {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T12:02:00Z'}]}})])
    with ContinuityWorker(tmp_path / 'worker', store, pages, clock=lambda: now) as worker:
        def crash(*args):
            raise SystemExit('synthetic crash')

        monkeypatch.setattr(worker, '_mark_blocked', crash)
        with pytest.raises(SystemExit):
            worker.step('enwiki')
    store.tx -= timedelta(minutes=1)
    bridge = make_bridge(tmp_path / 'old.sqlite', start=BASE - timedelta(minutes=5),
                         end=BASE + timedelta(minutes=10))
    with ContinuityWorker(tmp_path / 'worker', store, Session([]), clock=lambda: now) as worker:
        assert worker.reuse_bridge('enwiki', bridge, receipt=bridge_receipt(bridge)) == 'reconciliation'
    assert not store.commits


def test_worker_migrates_v1_pending_state_without_losing_cursor(tmp_path):
    import sqlite3
    from contextlib import closing

    from ingestion.collector.app.history_continuity_worker import APPLICATION_ID, ContinuityWorker

    path = tmp_path / 'worker.sqlite'
    with closing(sqlite3.connect(path)) as db:
        db.executescript(f'''
            PRAGMA application_id={APPLICATION_ID}; PRAGMA user_version=1;
            CREATE TABLE pending(wiki TEXT PRIMARY KEY, scope_start TEXT NOT NULL,
                frontier TEXT NOT NULL, query_start TEXT NOT NULL, query_end TEXT NOT NULL, next_attempt TEXT);
            INSERT INTO pending VALUES ('enwiki','2026-11-25T12:00:00Z','2026-11-26T12:00:00Z',
                '2026-11-26T11:55:00Z','2026-11-26T12:05:00Z',NULL);
        ''')
        db.commit()
    with ContinuityWorker(tmp_path, Store(), Session([]), clock=lambda: BASE + timedelta(minutes=30)) as worker:
        assert worker.db.execute('PRAGMA user_version').fetchone()[0] == 2
        assert worker.db.execute('SELECT query_start,query_end FROM pending WHERE wiki=?', ('enwiki',)).fetchone() == (
            '2026-11-26T11:55:00Z', '2026-11-26T12:05:00Z')
        assert worker.db.execute('SELECT count(*) FROM blocked').fetchone()[0] == 0


def test_legacy_stage_is_refetched_from_start_and_cannot_be_bypassed(tmp_path, monkeypatch):
    import hashlib
    import sqlite3
    from contextlib import closing

    from ingestion.collector.app.history_bridge import Bridge
    from ingestion.collector.app.history_continuity_worker import APPLICATION_ID, ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    start, end = '2026-11-26T11:55:00Z', '2026-11-26T12:05:00Z'
    identity = '\0'.join(('enwiki', start, end)).encode()
    legacy = tmp_path / (hashlib.sha256(identity).hexdigest() + '.sqlite')
    old_page = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T12:01:00Z'}]},
        'continue': {'continue': '-||', 'rccontinue': 'old-cursor'}})])
    with Bridge(legacy, 'enwiki', BASE - timedelta(minutes=5), BASE + timedelta(minutes=5), old_page) as bridge:
        bridge.step()
    original = legacy.read_bytes()
    with closing(sqlite3.connect(tmp_path / 'worker.sqlite')) as db:
        db.executescript(f'''
            PRAGMA application_id={APPLICATION_ID}; PRAGMA user_version=1;
            CREATE TABLE pending(wiki TEXT PRIMARY KEY, scope_start TEXT NOT NULL,
                frontier TEXT NOT NULL, query_start TEXT NOT NULL, query_end TEXT NOT NULL, next_attempt TEXT);
            INSERT INTO pending VALUES ('enwiki','2026-11-25T12:00:00Z','2026-11-26T12:00:00Z',
                '{start}','{end}',NULL);
        ''')
        db.commit()
    store = Store()
    first = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 99, 'timestamp': '2026-11-26T12:02:00Z'}]},
        'continue': {'continue': '-||', 'rccontinue': 'new-cursor'}})])
    with ContinuityWorker(tmp_path, store, first, clock=lambda: now) as worker:
        assert store.fence is not None
        assert worker.reuse_bridge('enwiki', legacy) == 'pending'
        assert worker.step('enwiki') == 'pending'
        assert 'rccontinue' not in first.requests[0]['params']
    second = Session([Response({'query': {'recentchanges': []}})])
    with ContinuityWorker(tmp_path, store, second, clock=lambda: now + timedelta(seconds=13)) as worker:
        assert worker.step('enwiki') == 'advanced'
    assert second.requests[0]['params']['rccontinue'] == 'new-cursor'
    assert [row['revision_id'] for row in store.commits[0][3]] == [99]
    assert legacy.read_bytes() == original


def test_worker_migrates_legacy_pending_and_fences_canonical_before_read(tmp_path):
    import sqlite3
    from contextlib import closing

    from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore
    from ingestion.collector.app.history_continuity_worker import APPLICATION_ID, ContinuityWorker

    directory = tmp_path / 'worker'
    directory.mkdir()
    with closing(sqlite3.connect(directory / 'worker.sqlite')) as db:
        db.executescript(f'''
            PRAGMA application_id={APPLICATION_ID}; PRAGMA user_version=1;
            CREATE TABLE pending(wiki TEXT PRIMARY KEY, scope_start TEXT NOT NULL,
                frontier TEXT NOT NULL, query_start TEXT NOT NULL, query_end TEXT NOT NULL, next_attempt TEXT);
            INSERT INTO pending VALUES ('enwiki','2026-11-25T12:00:00Z','2026-11-26T12:00:00Z',
                '2026-11-26T11:55:00Z','2026-11-26T12:05:00Z',NULL);
        ''')
        db.commit()
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(directory, store, Session([]), clock=lambda: BASE + timedelta(minutes=30)):
            with pytest.raises(ContinuityConflict):
                store.read('enwiki', BASE - timedelta(hours=1), BASE, BASE + timedelta(minutes=30))


def test_real_store_fence_survives_pagination_restart_then_clears_atomically(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    path = tmp_path / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        first = Session([Response({'query': {'recentchanges': []},
                                   'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
        with ContinuityWorker(tmp_path / 'worker', store, first, clock=lambda: now) as worker:
            assert worker.step('enwiki') == 'pending'
        with pytest.raises(ContinuityConflict):
            store.read('enwiki', BASE - timedelta(hours=1), BASE, now)
    with ContinuityStore(path) as store:
        with pytest.raises(ContinuityConflict):
            store.read('enwiki', BASE - timedelta(hours=1), BASE, now)
        second = Session([Response({'query': {'recentchanges': []}})])
        with ContinuityWorker(tmp_path / 'worker', store, second,
                              clock=lambda: now + timedelta(seconds=13)) as worker:
            assert worker.step('enwiki') == 'advanced'
        assert store.frontier('enwiki')[1] == BASE + timedelta(minutes=5)
        assert store.read('enwiki', BASE, BASE + timedelta(minutes=5), now)['segments'][0]['status'] == 'full'


def test_worker_rejects_invalid_v2_block_schema_without_resetting(tmp_path):
    import sqlite3
    from contextlib import closing

    from ingestion.collector.app.history_continuity_worker import APPLICATION_ID, ContinuityWorker

    path = tmp_path / 'worker.sqlite'
    with closing(sqlite3.connect(path)) as db:
        db.executescript(f'''
            PRAGMA application_id={APPLICATION_ID}; PRAGMA user_version=2;
            CREATE TABLE pending(wiki TEXT PRIMARY KEY, scope_start TEXT NOT NULL,
                frontier TEXT NOT NULL, query_start TEXT NOT NULL, query_end TEXT NOT NULL, next_attempt TEXT);
            CREATE TABLE blocked(unexpected TEXT);
        ''')
        db.commit()
    with pytest.raises(ValueError, match='invalid worker block state'):
        ContinuityWorker(tmp_path, Store(), Session([]))
    with closing(sqlite3.connect(path)) as db:
        assert db.execute('PRAGMA user_version').fetchone()[0] == 2
        assert db.execute('PRAGMA table_info(blocked)').fetchone()[1] == 'unexpected'


def test_real_store_overlap_rewinds_and_reconciles_on_restart(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    path = tmp_path / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        session = Session([Response({'query': {'recentchanges': [
            {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T11:58:20Z'}]}})])
        with ContinuityWorker(tmp_path / 'worker', store, session, clock=lambda: now) as worker:
            assert worker.step('enwiki') == 'reconciliation'
        assert store.frontier('enwiki')[1] == BASE - timedelta(minutes=2)
    with ContinuityStore(path) as store:
        session = Session([Response({'query': {'recentchanges': [
            {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T11:58:20Z'}]}})])
        with ContinuityWorker(tmp_path / 'worker', store, session,
                              clock=lambda: now + timedelta(minutes=1)) as worker:
            assert worker.step('enwiki') == 'advanced'
        assert store.frontier('enwiki')[1] == BASE + timedelta(minutes=3)
        assert store.revisions('enwiki', BASE - timedelta(minutes=5), BASE) == 1


def test_real_store_restart_after_store_failure_reuses_completed_page(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    path = tmp_path / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])

        def fail(*args, **kwargs):
            raise OSError('synthetic failure')

        monkeypatch.setattr(store, 'commit_interval', fail)
        with ContinuityWorker(tmp_path / 'worker', store, Session([
            Response({'query': {'recentchanges': [
                {'type': 'edit', 'revid': 42, 'timestamp': '2026-11-26T12:01:00Z'}]}})
        ]), clock=lambda: now) as worker:
            with pytest.raises(OSError):
                worker.step('enwiki')
        assert store.frontier('enwiki')[1] == BASE
    with ContinuityStore(path) as store:
        session = Session([])
        with ContinuityWorker(tmp_path / 'worker', store, session, clock=lambda: now) as worker:
            assert worker.step('enwiki') == 'advanced'
        assert store.frontier('enwiki')[1] == BASE + timedelta(minutes=5)
        assert store.revisions('enwiki', BASE, BASE + timedelta(minutes=5)) == 1
        assert not session.requests


def test_successful_page_sets_shared_cooldown(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    shared = tmp_path / 'shared'
    first = Session([Response({'query': {'recentchanges': []},
                               'continue': {'continue': '-||', 'rccontinue': 'opaque'}})])
    with ContinuityWorker(tmp_path / 'en', Store(), first,
                          clock=lambda: now, api_lock_dir=shared) as worker:
        assert worker.step('enwiki') == 'pending'
    second = Session([])
    with ContinuityWorker(tmp_path / 'vi', Store(), second,
                          clock=lambda: now, api_lock_dir=shared) as worker:
        assert worker.step('viwiki') == 'retry'
        assert 0 < worker.retry_seconds('viwiki') <= 12
    assert not second.requests


def make_bridge(path, *, wiki='enwiki', start=BASE, end=None, complete=1, missing=0, rows=()):
    import sqlite3

    end = end or BASE + timedelta(days=1)
    with sqlite3.connect(path) as db:
        db.executescript('CREATE TABLE run(id INTEGER PRIMARY KEY,wiki,start,end,complete,missing);'
                         'CREATE TABLE revisions(wiki,revision_id,event_time,event_type);')
        db.execute('INSERT INTO run VALUES(1,?,?,?,?,?)',
                   (wiki, start.isoformat(), end.isoformat(), complete, missing))
        db.executemany('INSERT INTO revisions VALUES(?,?,?,?)', rows)
    return path


def bridge_receipt(path):
    import hashlib
    import sqlite3
    from contextlib import closing

    from ingestion.collector.app.history_continuity_worker import _stamp

    digest = hashlib.sha256()
    with closing(sqlite3.connect(path)) as db:
        wiki, start, end = db.execute('SELECT wiki,start,end FROM run').fetchone()
        rows = db.execute('SELECT wiki,revision_id,event_time FROM revisions ORDER BY wiki,revision_id').fetchall()
    for row_wiki, revision, stamp in rows:
        try:
            normalized = _stamp(stamp).isoformat(timespec='microseconds')
        except (TypeError, ValueError):
            normalized = 'invalid'
        digest.update(f"{row_wiki}\t{revision}\t{normalized}\n".encode('ascii'))
    return {'wiki': wiki, 'start': start, 'end': end, 'rows': len(rows), 'logical_sha256': digest.hexdigest()}


def test_bridge_reuse_rejects_changed_source_after_audit(tmp_path):
    import sqlite3
    from contextlib import closing

    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    path = make_bridge(tmp_path / 'source.sqlite', rows=[
        ('enwiki', 42, '2026-11-26T12:01:00Z', 'edit')])
    receipt = bridge_receipt(path)
    with closing(sqlite3.connect(path)) as db:
        db.execute('DELETE FROM revisions')
        db.commit()
    store = Store()
    with ContinuityWorker(tmp_path / 'worker', store, Session([]), clock=lambda: BASE + timedelta(days=2)) as worker:
        with pytest.raises(ValueError):
            worker.reuse_bridge('enwiki', path, receipt=receipt)
    assert store.tx == BASE and not store.commits


@pytest.mark.parametrize('defect', ['missing', 'wrong_count', 'wrong_digest', 'wrong_bounds'])
def test_bridge_reuse_requires_matching_audit_receipt(tmp_path, defect):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    path = make_bridge(tmp_path / 'source.sqlite', rows=[
        ('enwiki', 42, '2026-11-26T12:01:00Z', 'edit')])
    receipt = bridge_receipt(path)
    if defect == 'missing':
        receipt = None
    elif defect == 'wrong_count':
        receipt['rows'] += 1
    elif defect == 'wrong_digest':
        receipt['logical_sha256'] = '0' * 64
    else:
        receipt['end'] = (BASE + timedelta(hours=2)).isoformat()
    store = Store()
    with ContinuityWorker(tmp_path / 'worker', store, Session([]), clock=lambda: BASE + timedelta(days=2)) as worker:
        with pytest.raises(ValueError):
            worker.reuse_bridge('enwiki', path, receipt=receipt)
    assert store.tx == BASE and not store.commits


@pytest.mark.parametrize('kwargs', [
    {'wiki': 'viwiki'}, {'complete': 0}, {'missing': 1},
    {'start': BASE + timedelta(seconds=1)}, {'end': BASE - timedelta(seconds=1)},
    {'end': BASE + timedelta(days=5)},
])
def test_bridge_reuse_rejects_invalid_gate_without_store_write(tmp_path, kwargs):
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    path = make_bridge(tmp_path / 'source.sqlite', **kwargs)
    before = path.read_bytes()
    store = Store()
    with ContinuityWorker(tmp_path / 'worker', store, Session([]),
                          clock=lambda: BASE + timedelta(days=2)) as worker:
        with pytest.raises(ValueError):
            worker.reuse_bridge('enwiki', path, receipt=bridge_receipt(path))
    assert store.tx == BASE and not store.commits
    assert path.read_bytes() == before


def test_bridge_reuse_real_store_is_readonly_and_idempotent(tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    path = make_bridge(tmp_path / 'source.sqlite', rows=[
        ('enwiki', 42, '2026-11-26T12:01:00Z', 'edit')])
    before = path.read_bytes()
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(tmp_path / 'worker', store, Session([]),
                              clock=lambda: BASE + timedelta(days=2)) as worker:
            assert worker.reuse_bridge('enwiki', path, receipt=bridge_receipt(path)) == 'bridge_advanced'
            assert worker.reuse_bridge('enwiki', path, receipt=bridge_receipt(path)) == 'bridge_current'
        assert store.frontier('enwiki')[1] == BASE + timedelta(days=1)
        assert store.revisions('enwiki', BASE, BASE + timedelta(days=1)) == 1
    assert path.read_bytes() == before
    assert not path.with_suffix('.sqlite.lock').exists()


def test_bridge_reuse_v1_receipt_does_not_authorize_v2_page_identity(tmp_path):
    import sqlite3

    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    path = make_bridge(tmp_path / 'source.sqlite', rows=[
        ('enwiki', 42, '2026-11-26T12:01:00Z', 'edit')])
    with sqlite3.connect(path) as db:
        db.execute('ALTER TABLE revisions ADD COLUMN page_id INTEGER')
        db.execute('PRAGMA user_version=2')
        db.execute('UPDATE revisions SET page_id=101')
    receipt = bridge_receipt(path)
    with sqlite3.connect(path) as db:
        db.execute('UPDATE revisions SET page_id=102')  # Not covered by v1 digest.
    store = Store()
    with ContinuityWorker(tmp_path / 'worker', store, Session([]), clock=lambda: BASE + timedelta(days=2)) as worker:
        assert worker.reuse_bridge('enwiki', path, receipt=receipt) == 'bridge_advanced'
    assert store.commits[0][3][0]['revision_id'] == 42
    assert store.commits[0][3][0]['page_id'] is None


@pytest.mark.parametrize('row', [
    ('viwiki', 42, '2026-11-26T12:01:00Z', 'edit'),
    ('enwiki', 42, '2026-11-26T12:01:00Z', 'log'),
    ('enwiki', 42, '2026-11-28T12:01:00Z', 'edit'),
    ('enwiki', 42, None, 'edit'),
])
def test_bridge_reuse_invalid_stream_rolls_back_real_store(tmp_path, row):
    from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    path = make_bridge(tmp_path / 'source.sqlite', rows=[
        ('enwiki', 1, '2026-11-26T12:01:00Z', 'edit'), row])
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        with ContinuityWorker(tmp_path / 'worker', store, Session([]),
                              clock=lambda: BASE + timedelta(days=2)) as worker:
            with pytest.raises(ValueError):
                worker.reuse_bridge('enwiki', path, receipt=bridge_receipt(path))
        assert store.frontier('enwiki')[1] == BASE
        with pytest.raises(ContinuityConflict):
            store.revisions('enwiki', BASE, BASE + timedelta(days=1))
        assert store.db.execute('SELECT COUNT(*) FROM revisions WHERE wiki=?', ('enwiki',)).fetchone()[0] == 0


def test_bridge_conflict_persists_rewind_without_full_and_keeps_source(tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_continuity_worker import ContinuityWorker

    path = make_bridge(tmp_path / 'source.sqlite', start=BASE - timedelta(minutes=5), rows=[
        ('enwiki', 42, '2026-11-26T11:59:20Z', 'edit')])
    original = path.read_bytes()
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [
            {'revision_id': 42, 'event_time': '2026-11-26T11:58:20Z'}])
        with ContinuityWorker(tmp_path / 'worker', store, Session([]),
                              clock=lambda: BASE + timedelta(days=2)) as worker:
            assert worker.reuse_bridge('enwiki', path, receipt=bridge_receipt(path)) == 'reconciliation'
            assert worker.reuse_bridge('enwiki', path, receipt=bridge_receipt(path)) == 'reconciliation'
        assert store.frontier('enwiki')[1] == BASE - timedelta(minutes=2)
    assert path.read_bytes() == original
