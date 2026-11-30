from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore
from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter
from ingestion.collector.app.history_monotonic_pageid import PageIdWorker, apply_page_ids
from ingestion.collector.app.history_pageid_lookup import LookupQueue

BASE = datetime(2026, 11, 29, 17, tzinfo=timezone.utc)


@pytest.fixture
def inputs(tmp_path, monkeypatch):
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('viwiki', BASE - timedelta(days=1), BASE,
                        [{'revision_id': 101, 'event_time': BASE - timedelta(seconds=10), 'page_id': None}])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        writer = MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))
        with LookupQueue(tmp_path / 'queue.sqlite', 'viwiki', tmp_path, None, clock=lambda: BASE) as queue:
            queue.add([101])
            monkeypatch.setattr(queue, '_request', lambda ids: {101: 55})
            assert queue.step() == 'complete'
            yield store, writer, queue


def test_resolved_page_id_updates_metadata_only_and_is_idempotent(inputs):
    store, writer, queue = inputs
    minute_before = store.db.execute('SELECT sum(count) FROM minutes').fetchone()[0]
    assert apply_page_ids(writer, queue, [101]) == 1
    assert apply_page_ids(writer, queue, [101]) == 0
    assert store.db.execute('SELECT page_id FROM revisions WHERE revision_id=101').fetchone() == (55,)
    assert store.db.execute('SELECT sum(count) FROM minutes').fetchone()[0] == minute_before
    assert store.frontier('viwiki')[1] == BASE
    assert store.db.execute('SELECT count(*) FROM policy2_pageid_audit').fetchone() == (1,)


def test_conflicting_page_id_fences_without_rewinding(inputs):
    store, writer, queue = inputs
    with store.db:
        store.db.execute('UPDATE revisions SET page_id=66 WHERE revision_id=101')
    with pytest.raises(ContinuityConflict):
        apply_page_ids(writer, queue, [101])
    assert store.db.execute('SELECT page_id FROM revisions WHERE revision_id=101').fetchone() == (66,)
    assert store.frontier('viwiki')[1] == BASE
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


def test_pending_lookup_cannot_modify_canonical(inputs):
    store, writer, queue = inputs
    queue.add([102])
    with pytest.raises(ValueError):
        apply_page_ids(writer, queue, [102])
    assert store.db.execute('SELECT page_id FROM revisions WHERE revision_id=101').fetchone() == (None,)


def test_audit_mismatch_does_not_silently_accept_result(inputs):
    store, writer, queue = inputs
    assert apply_page_ids(writer, queue, [101]) == 1
    with store.db:
        store.db.execute('UPDATE policy2_pageid_audit SET page_id=66 WHERE revision_id=101')
    with pytest.raises(ValueError, match='audit'):
        apply_page_ids(writer, queue, [101])
    assert store.frontier('viwiki')[1] == BASE


def test_worker_finds_missing_ids_fetches_and_resumes_without_duplicates(tmp_path, monkeypatch):
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('viwiki', BASE - timedelta(days=1), BASE,
                        [{'revision_id': 101, 'event_time': BASE - timedelta(seconds=10), 'page_id': None}])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        writer = MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))
        path = tmp_path / 'queue.sqlite'
        with LookupQueue(path, 'viwiki', tmp_path, None, clock=lambda: BASE) as queue:
            monkeypatch.setattr(queue, '_request', lambda ids: {101: 55})
            worker = PageIdWorker(writer, queue)
            assert worker.step(limit=10)['applied'] == 1
        with LookupQueue(path, 'viwiki', tmp_path, None, clock=lambda: BASE) as queue:
            worker = PageIdWorker(writer, queue)
            assert worker.step(limit=10)['applied'] == 0
        assert store.db.execute('SELECT page_id FROM revisions').fetchone() == (55,)
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
        assert store.frontier('viwiki')[1] == BASE


def test_worker_keeps_unresolved_revision_pending(tmp_path, monkeypatch):
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('viwiki', BASE - timedelta(days=1), BASE,
                        [{'revision_id': 101, 'event_time': BASE - timedelta(seconds=10), 'page_id': None}])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        writer = MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))
        with LookupQueue(tmp_path / 'queue.sqlite', 'viwiki', tmp_path, None, clock=lambda: BASE) as queue:
            monkeypatch.setattr(queue, '_request', lambda ids: {})
            result = PageIdWorker(writer, queue).step(limit=10)
            assert result['status'] == 'partial' and result['applied'] == 0
            assert queue.results()[0][2] == 'pending'
        assert store.db.execute('SELECT page_id FROM revisions').fetchone() == (None,)
        assert store.frontier('viwiki')[1] == BASE


def test_worker_does_not_enqueue_more_ids_while_source_is_busy(tmp_path, monkeypatch):
    rows = [{'revision_id': rid, 'event_time': BASE - timedelta(seconds=10), 'page_id': None}
            for rid in range(101, 201)]
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('viwiki', BASE - timedelta(days=1), BASE, rows)
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        writer = MonotonicKafkaWriter.install(store, 'viwiki', topic='raw', partitions=(0,))
        with LookupQueue(tmp_path / 'queue.sqlite', 'viwiki', tmp_path, None, clock=lambda: BASE) as queue:
            monkeypatch.setattr(queue, '_request', lambda ids: None)
            worker = PageIdWorker(writer, queue)
            for _ in range(5):
                assert worker.step(limit=10)['status'] == 'retry'
            assert queue.db.execute('SELECT count(*) FROM revisions').fetchone() == (10,)
            assert queue.db.execute('SELECT cursor FROM policy2_pageid_scan').fetchone() == (110,)
            monkeypatch.setattr(queue, '_request', lambda ids: {rid: rid + 1000 for rid in ids})
            assert worker.step(limit=10)['applied'] == 10
            assert worker.step(limit=10)['applied'] == 10


def test_worker_recovers_if_canonical_commit_precedes_queue_ack(inputs):
    store, writer, queue = inputs
    assert apply_page_ids(writer, queue, [101]) == 1
    worker = PageIdWorker(writer, queue)
    assert worker.step(limit=10)['applied'] == 0
    assert queue.db.execute('SELECT count(*) FROM policy2_pageid_applied').fetchone() == (1,)
    assert store.db.execute('SELECT count(*) FROM policy2_pageid_audit').fetchone() == (1,)
    assert store.db.execute('SELECT sum(count) FROM minutes').fetchone() == (1,)
    assert store.frontier('viwiki')[1] == BASE
