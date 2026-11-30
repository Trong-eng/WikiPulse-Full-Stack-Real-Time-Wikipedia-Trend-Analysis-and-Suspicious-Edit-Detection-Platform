"""Schema-11 Kafka writer tests use synthetic data and a fake broker only."""
import json
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

import pytest

from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate, Evidence
from ingestion.collector.app.history_continuity_v2_kafka import (
    IdentityAdapter,
    KafkaIdentity,
    Policy2KafkaConsumer,
    Policy2KafkaWriter,
)
from ingestion.collector.app.history_continuity_v2_store import Conflict, Policy2Store
from ingestion.collector.tests.test_history_continuity_kafka import Consumer
from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter, seed


class Identity(IdentityAdapter):
    def snapshot(self):
        return KafkaIdentity('c' * 64, 'd' * 64, 'raw', (0,))


def test_late_kafka_preserves_tx_and_invalidates_inflight_job(tmp_path):
    start = 1_000_000_000_123_456
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=start) as store:
        store.initialize_offset('raw', 0, 10)
        class GapAdapter(Adapter):
            def snapshot(self, wiki):
                return Evidence(wiki, 'c' * 64, 3, start, start + 100, 'a' * 64, 'sse_gap', 'caught_up', 1)
        gate = DispatchGate.install(store, adapter=GapAdapter(), clock=lambda: start + 1000)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         ('enwiki', 'c' * 64, 3, start, start + 100, 'a' * 64, 'sse_gap', 'caught_up', 1))
        store.db.execute('INSERT INTO dispatch_job VALUES(1,?,?,?,?,?,?,?)',
                         ('b' * 32, 3, start, start, start + 100, '', start + 100_000_000))
        gate.begin_page('enwiki', now=start + 1000)
        writer = Policy2KafkaWriter.install(store, identity_adapter=Identity())
        writer.apply_kafka([{'wiki': 'enwiki', 'revision_id': 9, 'event_time': start - 1,
                             'event_type': 'edit'}], topic='raw', partition=0, start_offset=10, end_offset=11)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)
        assert store.db.execute('SELECT count(*) FROM invalidations').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT kafka FROM dispatch_source').fetchone() == ('unknown',)


def test_page_id_kafka_during_flight_invalidates_and_blocks_page(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: 305, page_ids=True)
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        writer = Policy2KafkaWriter.install(store, identity_adapter=Identity())
        row = {'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit', 'page_id': 42}
        writer.apply_kafka([row], topic='raw', partition=0, start_offset=10, end_offset=11)
        with pytest.raises(ValueError):
            gate.finish_page('enwiki', token, [row], next_cursor=None, now=305)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)
        assert store.db.execute('SELECT count(*) FROM invalidations').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)


def test_real_adapter_preserves_type_and_checkpoint_with_fake_broker(tmp_path):
    start = 1_000_000_000_123_456
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=start) as store:
        store.initialize_offset('raw', 0, 10)
        DispatchGate.install(store)
        consumer = Consumer()
        payload = json.dumps({'wiki': 'enwiki', 'type': 'new', 'revision': {'new': 9},
                              'timestamp': 1_000_000_000, 'collector_version': 'live-synthetic'}).encode()
        consumer.records = [SimpleNamespace(offset=10, value=payload)]
        adapter = Policy2KafkaConsumer(consumer, Policy2KafkaWriter.install(store, identity_adapter=Identity()),
                                       'raw', 'enwiki')
        adapter.initialize()
        assert adapter.poll_once(timeout_ms=0) == 1
        assert store.db.execute('SELECT event_type FROM revisions').fetchone() == ('new',)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)


def test_conflicting_kafka_batch_preserves_offset_and_flight(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        store.db.execute("INSERT INTO revisions VALUES(9,210,NULL,'edit')")
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: 305)
        seed(gate)
        gate.begin_page('enwiki', now=300)
        writer = Policy2KafkaWriter.install(store, identity_adapter=Identity())
        with pytest.raises(Conflict):
            writer.apply_kafka([{'wiki': 'enwiki', 'revision_id': 9, 'event_time': 211,
                                 'event_type': 'edit'}], topic='raw', partition=0, start_offset=10, end_offset=11)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (10,)
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_unrelated_kafka_record_revokes_caught_up_and_prevents_rc(tmp_path):
    from ingestion.collector.app.history_continuity_v2_worker import PageAdapter, Policy2Worker

    class NoSource(PageAdapter):
        def fetch(self, *args):
            pytest.fail('Kafka progress must not trigger RC')
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: 305)
        seed(gate)
        writer = Policy2KafkaWriter.install(store, identity_adapter=Identity())
        writer.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=11)
        assert store.db.execute('SELECT kafka FROM dispatch_source').fetchone() == ('unknown',)
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=NoSource(), clock=lambda: 305)
        with pytest.raises(ValueError, match='stale'):
            worker.step('enwiki', now_us=300)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (0,)


def test_late_duplicate_does_not_double_count_or_rewind(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        store.db.execute("INSERT INTO revisions VALUES(9,175,NULL,'edit')")
        store.db.execute('INSERT INTO minutes VALUES(0,1)')
        DispatchGate.install(store)
        writer = Policy2KafkaWriter.install(store, identity_adapter=Identity())
        row = {'wiki': 'enwiki', 'revision_id': 9, 'event_time': 175, 'event_type': 'edit'}
        writer.apply_kafka([row], topic='raw', partition=0, start_offset=10, end_offset=11)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM invalidations').fetchone() == (0,)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)


def test_kafka_write_failure_rolls_back_revision_offset_and_status(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: 305)
        seed(gate)
        writer = Policy2KafkaWriter.install(store, identity_adapter=Identity())
        generation = store.db.execute('SELECT generation FROM state').fetchone()
        store.db.execute("CREATE TRIGGER offset_failure BEFORE UPDATE ON offsets "
                         "BEGIN SELECT RAISE(ABORT, 'synthetic'); END")
        with pytest.raises(sqlite3.IntegrityError):
            writer.apply_kafka([{'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}],
                               topic='raw', partition=0, start_offset=10, end_offset=11)
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (0,)
        assert store.db.execute('SELECT count(*) FROM invalidations').fetchone() == (0,)
        assert store.db.execute('SELECT kafka FROM dispatch_source').fetchone() == ('caught_up',)
        assert store.db.execute('SELECT generation FROM state').fetchone() == generation
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (10,)


def test_changed_kafka_identity_fails_closed_without_offset_progress(tmp_path):
    class ChangingIdentity(Identity):
        changed = False
        def snapshot(self):
            return KafkaIdentity('c' * 64, ('e' if self.changed else 'd') * 64, 'raw', (0,))
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        DispatchGate.install(store)
        identity = ChangingIdentity()
        writer = Policy2KafkaWriter.install(store, identity_adapter=identity)
        identity.changed = True
        with pytest.raises(ValueError, match='identity'):
            writer.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=11)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (10,)


def test_unverified_kafka_identity_blocks_read_even_without_gap(tmp_path):
    from ingestion.collector.app.history_continuity_v2_store import PendingDispatch

    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        DispatchGate.install(store)
        Policy2KafkaWriter.install(store, identity_adapter=Identity())
        with pytest.raises(PendingDispatch):
            store.read_observed(1, 200)


def test_concurrent_append_cannot_add_revision_beyond_offset(tmp_path, monkeypatch):
    import ingestion.collector.app.history_continuity_v2_kafka as module

    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        DispatchGate.install(store)
        writer = Policy2KafkaWriter.install(store, identity_adapter=Identity())
        rows = [{'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}]
        original = module._number
        def append_during_validation(value, **kwargs):
            if len(rows) == 1:
                rows.append({'wiki': 'enwiki', 'revision_id': 10, 'event_time': 211, 'event_type': 'edit'})
            return original(value, **kwargs)
        monkeypatch.setattr(module, '_number', append_during_validation)
        writer.apply_kafka(rows, topic='raw', partition=0, start_offset=10, end_offset=11)
        assert store.db.execute('SELECT revision_id FROM revisions').fetchall() == [(9,)]
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)


def test_poll_failure_preserves_error_and_requires_reinitialize(tmp_path):
    from ingestion.collector.app.history_continuity_kafka import KafkaContinuityError

    class ChangingIdentity(Identity):
        changed = False
        def snapshot(self):
            return KafkaIdentity('c' * 64, ('e' if self.changed else 'd') * 64, 'raw', (0,))

    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        DispatchGate.install(store)
        identity = ChangingIdentity()
        broker = Consumer()
        broker.records = [SimpleNamespace(offset=10, value=b'invalid')]
        adapter = Policy2KafkaConsumer(broker, Policy2KafkaWriter.install(store, identity_adapter=identity),
                                       'raw', 'enwiki')
        adapter.initialize()
        original_poll = broker.poll
        def poll_and_change(*args, **kwargs):
            result = original_poll(*args, **kwargs)
            identity.changed = True
            return result
        broker.poll = poll_and_change
        with pytest.raises(ValueError, match='identity mismatch'):
            adapter.poll_once(timeout_ms=0)
        with pytest.raises(KafkaContinuityError, match='not initialized'):
            adapter.poll_once(timeout_ms=0)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (10,)
        identity.changed = False
        broker.poll = original_poll
        adapter.initialize()
        assert adapter.partitions


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
@pytest.mark.parametrize('moment', ['before', 'after'])
def test_page_id_kafka_process_death_preserves_atomic_offset(tmp_path, wiki, moment):
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki=wiki, scope=100, tx=200) as store:
        store.initialize_offset('raw', 0, 10)
        DispatchGate.install(store, page_ids=True)
        Policy2KafkaWriter.install(store, identity_adapter=Identity())
        generation = store.db.execute('SELECT generation FROM state').fetchone()[0]
    script = r'''
import os,sys
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
from ingestion.collector.app.history_continuity_v2_kafka import Policy2KafkaWriter
from ingestion.collector.tests.test_history_continuity_v2_kafka import Identity
with Policy2Store.open(sys.argv[1]) as store:
    writer = Policy2KafkaWriter(store, Identity())
    if sys.argv[3] == 'before':
        def trace(sql):
            if sql.startswith('UPDATE offsets SET next_offset='):
                os._exit(80)
        store.db.set_trace_callback(trace)
    writer.apply_kafka([{'wiki':sys.argv[2],'revision_id':9,'event_time':210,'event_type':'edit','page_id':42}],
                       topic='raw',partition=0,start_offset=10,end_offset=11)
    os._exit(81)
'''
    process = subprocess.run([sys.executable, '-c', script, str(path), wiki, moment], capture_output=True,
                             timeout=15, check=False)
    assert process.returncode == (80 if moment == 'before' else 81), process.stderr.decode(errors='replace')
    with Policy2Store.open(path) as store:
        assert store.db.execute('SELECT tx,generation FROM state').fetchone() == (
            200, generation + (moment == 'after'))
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (10 + (moment == 'after'),)
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (moment == 'after',)
        if moment == 'after':
            assert store.db.execute('SELECT page_id FROM revisions').fetchone() == (42,)
