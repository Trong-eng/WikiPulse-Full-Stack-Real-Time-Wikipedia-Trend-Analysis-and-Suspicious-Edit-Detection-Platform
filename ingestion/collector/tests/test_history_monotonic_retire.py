import hashlib
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app.history_bridge import Bridge, _iso
from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_continuity_worker import ContinuityWorker, _initialize
from ingestion.collector.app.history_monotonic_retire import (
    retire_legacy_idle,
    retire_legacy_pending,
)

BASE = datetime(2026, 11, 29, 17, tzinfo=timezone.utc)


@pytest.fixture
def legacy(tmp_path):
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        scope, start, end = BASE - timedelta(days=1), BASE - timedelta(minutes=5), BASE + timedelta(minutes=1)
        store.bootstrap('enwiki', scope, BASE, [{'revision_id': 1, 'event_time': BASE - timedelta(seconds=1)}])
        store.begin_reconciliation('enwiki', frontier=BASE, query_start=start, query_end=end)
        worker = tmp_path / 'worker.sqlite'
        _initialize(worker)
        pending = ('enwiki', _iso(scope), _iso(BASE), _iso(start), _iso(end), None)
        with sqlite3.connect(worker) as db:
            db.execute('INSERT INTO pending VALUES(?,?,?,?,?,?)', pending)
        digest = hashlib.sha256('\0'.join((pending[0], pending[3], pending[4])).encode()).hexdigest()
        stage = tmp_path / ('tracked-v2-' + digest + '.sqlite')
        with Bridge(stage, 'enwiki', start, end, None, track_conflicts=True) as bridge:
            bridge.db.execute('INSERT INTO revisions VALUES(?,?,?,?)',
                              ('enwiki', 1, _iso(BASE - timedelta(seconds=1)), 'edit'))
            bridge.db.commit()
        yield store, worker, stage


def test_retire_preserves_stage_fence_and_frontier(legacy):
    store, worker, stage = legacy
    assert retire_legacy_pending(store, worker, wiki='enwiki') == {'stages': 1, 'prior_rows': 1}
    with sqlite3.connect(worker) as db:
        assert db.execute('PRAGMA user_version').fetchone() == (6,)
        assert db.execute('SELECT count(*) FROM pending').fetchone() == (0,)
        assert db.execute('SELECT count(*) FROM retired_pending').fetchone() == (1,)
    assert stage.exists()
    assert store.frontier('enwiki')[1] == BASE
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
    with pytest.raises(ValueError, match='invalid worker state'):
        ContinuityWorker(worker.parent, store, None)


def test_adopt_retired_fence_preserves_overlap_and_audit(legacy):
    from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter
    from ingestion.collector.app.history_monotonic_retire import adopt_legacy_fence

    store, worker, stage = legacy
    retire_legacy_pending(store, worker, wiki='enwiki')
    store.initialize_kafka_offsets('raw', {0: (None, 10)})
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    writer.authorize_gap(BASE, BASE + timedelta(minutes=20), now=BASE + timedelta(minutes=21))
    adopt_legacy_fence(store, worker, wiki='enwiki', end=BASE + timedelta(minutes=5))
    fence = store.db.execute('SELECT frontier,query_start,query_end FROM reconciliation_fences').fetchone()
    assert fence == (BASE.timestamp(), (BASE - timedelta(minutes=5)).timestamp(),
                     (BASE + timedelta(minutes=5)).timestamp())
    assert store.db.execute('SELECT count(*) FROM policy2_retired_fences').fetchone() == (1,)
    assert store.frontier('enwiki')[1] == BASE
    assert stage.exists()


def test_adopted_fence_allows_repair_from_tx_without_querying_old_overlap(legacy):
    from ingestion.collector.app.history_monotonic_kafka import (
        GapRepairWorker,
        MonotonicKafkaWriter,
    )
    from ingestion.collector.app.history_monotonic_retire import adopt_legacy_fence

    store, worker_path, _ = legacy
    retire_legacy_pending(store, worker_path, wiki='enwiki')
    store.initialize_kafka_offsets('raw', {0: (None, 10)})
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    writer.authorize_gap(BASE, BASE + timedelta(minutes=20), now=BASE + timedelta(minutes=21))
    adopt_legacy_fence(store, worker_path, wiki='enwiki', end=BASE + timedelta(minutes=5))

    class Page:
        def fetch(self, wiki, start, end, cursor):
            assert start == int(BASE.timestamp() * 1_000_000)
            assert store.db.execute('SELECT query_start FROM reconciliation_fences').fetchone() == (
                (BASE - timedelta(minutes=5)).timestamp(),)
            return [], None

    repair = GapRepairWorker(writer, Page(), ack_reader=lambda: {'epoch': 'a' * 32, 'offsets': {0: 10}},
                             gap_reader=writer.authorized_gap, check_identity=lambda: None)
    assert repair.step(now=BASE + timedelta(minutes=21)) == 'repaired'
    assert store.frontier('enwiki')[1] == BASE + timedelta(minutes=5)
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (0,)
    assert store.db.execute('SELECT count(*) FROM policy2_retired_fences').fetchone() == (1,)


def test_adopt_rejects_stage_changed_after_retirement(legacy):
    from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter
    from ingestion.collector.app.history_monotonic_retire import adopt_legacy_fence

    store, worker, stage = legacy
    retire_legacy_pending(store, worker, wiki='enwiki')
    store.initialize_kafka_offsets('raw', {0: (None, 10)})
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    writer.authorize_gap(BASE, BASE + timedelta(minutes=20), now=BASE + timedelta(minutes=21))
    with sqlite3.connect(stage) as db:
        db.execute('UPDATE revisions SET event_type=? WHERE revision_id=?', ('new', 1))
    before = store.db.execute('SELECT * FROM reconciliation_fences').fetchall()
    with pytest.raises(ValueError, match='retired stage changed'):
        adopt_legacy_fence(store, worker, wiki='enwiki', end=BASE + timedelta(minutes=5))
    assert store.db.execute('SELECT * FROM reconciliation_fences').fetchall() == before
    assert store.frontier('enwiki')[1] == BASE


def test_adopt_refuses_to_shorten_old_fence_or_exceed_authorization(legacy):
    from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter
    from ingestion.collector.app.history_monotonic_retire import adopt_legacy_fence

    store, worker, _ = legacy
    retire_legacy_pending(store, worker, wiki='enwiki')
    store.initialize_kafka_offsets('raw', {0: (None, 10)})
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    writer.authorize_gap(BASE, BASE + timedelta(minutes=20), now=BASE + timedelta(minutes=21))
    before = store.db.execute('SELECT * FROM reconciliation_fences').fetchall()
    for end in (BASE + timedelta(seconds=30), BASE + timedelta(minutes=21)):
        with pytest.raises(ValueError, match='outside authorized interval'):
            adopt_legacy_fence(store, worker, wiki='enwiki', end=end)
        assert store.db.execute('SELECT * FROM reconciliation_fences').fetchall() == before
    assert store.frontier('enwiki')[1] == BASE


def test_retire_refuses_unmatched_prior_revision_without_mutation(legacy):
    store, worker, stage = legacy
    with sqlite3.connect(stage) as db:
        db.execute('INSERT INTO revisions VALUES(?,?,?,?)',
                   ('enwiki', 2, _iso(BASE - timedelta(seconds=2)), 'edit'))
    with pytest.raises(ValueError, match='prior stage revision'):
        retire_legacy_pending(store, worker, wiki='enwiki')
    with sqlite3.connect(worker) as db:
        assert db.execute('PRAGMA user_version').fetchone() == (2,)
        assert db.execute('SELECT count(*) FROM pending').fetchone() == (1,)
    assert store.frontier('enwiki')[1] == BASE


def test_retire_idle_worker_fences_legacy_mode(tmp_path):
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('viwiki', BASE - timedelta(days=1), BASE, [])
        worker = tmp_path / 'worker.sqlite'
        _initialize(worker)
        retire_legacy_idle(store, worker, wiki='viwiki')
        with sqlite3.connect(worker) as db:
            assert db.execute('PRAGMA user_version').fetchone() == (6,)
            assert db.execute('SELECT wiki FROM retired_idle').fetchall() == [('viwiki',)]
        with pytest.raises(ValueError, match='invalid worker state'):
            ContinuityWorker(tmp_path, store, None)
        assert store.frontier('viwiki')[1] == BASE


def test_retire_idle_rejects_worker_with_pending(legacy):
    store, worker, _ = legacy
    with pytest.raises(ValueError, match='not idle'):
        retire_legacy_idle(store, worker, wiki='enwiki')
    with sqlite3.connect(worker) as db:
        assert db.execute('PRAGMA user_version').fetchone() == (2,)
        assert db.execute('SELECT count(*) FROM pending').fetchone() == (1,)
