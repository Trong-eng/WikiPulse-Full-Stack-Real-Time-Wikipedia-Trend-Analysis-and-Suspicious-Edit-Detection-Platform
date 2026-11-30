"""Synthetic adapter/store integration only: no LIVE, broker or Wikimedia."""
import json
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from kafka import TopicPartition

from ingestion.collector.app.history_continuity import ContinuityConflict
from ingestion.collector.app.history_continuity_integrated_lab import IntegratedLab
from ingestion.collector.app.history_continuity_kafka import KafkaContinuityConsumer

BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)


def row(revision, seconds):
    return {'wiki': 'enwiki', 'revision_id': revision,
            'event_time': BASE + timedelta(seconds=seconds), 'page_id': None}


def test_real_store_late_kafka_and_duplicate_keep_tx_and_count_atomic():
    with IntegratedLab(scope=BASE, tx=BASE + timedelta(minutes=10)) as lab:
        lab.initialize_offset('raw', 0, 5)
        lab.apply_kafka([row(1, 300)], topic='raw', partition=0, start_offset=5, end_offset=6)
        assert lab.snapshot() == (BASE + timedelta(minutes=10), 2, 1, 6)
        lab.apply_kafka([row(1, 300)], topic='raw', partition=0, start_offset=6, end_offset=7)
        assert lab.snapshot() == (BASE + timedelta(minutes=10), 2, 1, 7)


def test_conflict_is_durable_without_offset_or_tx_advance():
    with IntegratedLab(scope=BASE, tx=BASE + timedelta(minutes=10)) as lab:
        lab.initialize_offset('raw', 0, 5)
        lab.apply_kafka([row(1, 300)], topic='raw', partition=0, start_offset=5, end_offset=6)
        with pytest.raises(ContinuityConflict):
            lab.apply_kafka([row(2, 301), row(1, 302)], topic='raw', partition=0,
                            start_offset=6, end_offset=8)
        assert lab.diagnostic_snapshot() == (BASE + timedelta(minutes=10), 3, 1, 6)
        with pytest.raises(ContinuityConflict):
            lab.snapshot()


def test_receipt_and_gap_must_commit_with_revisions_and_tx():
    with IntegratedLab(scope=BASE, tx=BASE + timedelta(minutes=10)) as lab:
        lab.initialize_offset('raw', 0, 5)
        start = BASE + timedelta(minutes=10)
        end = BASE + timedelta(minutes=15)
        lab.open_gap(start, end)
        with pytest.raises(ValueError):
            lab.repair(start, end, [row(1, 660)], complete=False)
        assert lab.gaps() == [(start, end)]
        lab.repair(start, end, [row(1, 660)], complete=True)
        assert lab.snapshot() == (end, 3, 1, 5)
        assert lab.gaps() == []
        assert lab.receipts() == [(start, end, 1)]


def test_gap_commit_failure_rolls_back_receipt_revision_and_frontier():
    with IntegratedLab(scope=BASE, tx=BASE + timedelta(minutes=10)) as lab:
        lab.initialize_offset('raw', 0, 5)
        start = BASE + timedelta(minutes=10)
        end = BASE + timedelta(minutes=15)
        lab.open_gap(start, end)
        lab.store.db.execute("CREATE TRIGGER lab_reject_receipt BEFORE INSERT ON lab_receipts "
                             "BEGIN SELECT RAISE(ABORT,'synthetic'); END")
        with pytest.raises(sqlite3.IntegrityError, match='synthetic'):
            lab.repair(start, end, [row(1, 660)], complete=True)
        assert lab.snapshot() == (start, 2, 0, 5)
        assert lab.gaps() == [(start, end)]
        assert lab.receipts() == []


def test_batch_conflicting_page_ids_block_before_any_mutation():
    with IntegratedLab(scope=BASE, tx=BASE + timedelta(minutes=10)) as lab:
        lab.initialize_offset('raw', 0, 5)
        lab.apply_kafka([row(1, 300)], topic='raw', partition=0, start_offset=5, end_offset=6)
        first, second = dict(row(1, 300), page_id=10), dict(row(1, 300), page_id=11)
        with pytest.raises(ContinuityConflict):
            lab.apply_kafka([first, second], topic='raw', partition=0, start_offset=6, end_offset=8)
        assert lab.diagnostic_snapshot() == (BASE + timedelta(minutes=10), 3, 1, 6)


def test_real_kafka_adapter_consumes_late_event_on_fake_broker():
    class FakeConsumer:
        def __init__(self):
            self.partition = TopicPartition('raw', 0)
        def partitions_for_topic(self, _topic):
            return {0}
        def beginning_offsets(self, parts):
            return {part: 5 for part in parts}
        def end_offsets(self, parts):
            return {part: 6 for part in parts}
        def assign(self, _parts):
            pass
        def seek(self, _partition, _offset):
            pass
        def poll(self, **_kwargs):
            payload = json.dumps({'wiki': 'enwiki', 'type': 'edit', 'revision': {'new': 1},
                                  'timestamp': int((BASE + timedelta(seconds=300)).timestamp()),
                                  'collector_version': 'live-synthetic'}).encode()
            return {self.partition: [SimpleNamespace(offset=5, value=payload)]}

    with IntegratedLab(scope=BASE, tx=BASE + timedelta(minutes=10)) as lab:
        lab.initialize_offset('raw', 0, 5)
        adapter = KafkaContinuityConsumer(FakeConsumer(), lab, 'raw', 'enwiki')
        adapter.initialize()
        assert adapter.poll_once() == 1
        assert lab.snapshot() == (BASE + timedelta(minutes=10), 2, 1, 6)


def test_process_death_before_synthetic_commit_leaves_gap_and_offset():
    with IntegratedLab(scope=BASE, tx=BASE + timedelta(minutes=10)) as lab:
        lab.initialize_offset('raw', 0, 5)
        start = BASE + timedelta(minutes=10)
        end = BASE + timedelta(minutes=15)
        lab.open_gap(start, end)
        code = '''import os,sqlite3,sys
db=sqlite3.connect(sys.argv[1],isolation_level=None)
db.execute('BEGIN IMMEDIATE')
db.execute("UPDATE state SET tx=?,generation=generation+1 WHERE wiki='enwiki'", (float(sys.argv[2]),))
db.execute('DELETE FROM lab_gaps')
db.execute('INSERT INTO lab_receipts VALUES(?,?,0)', (float(sys.argv[3]),float(sys.argv[2])))
os._exit(23)
'''
        process = subprocess.run([sys.executable, '-c', code, str(lab.store.path),
                                  str(end.timestamp()), str(start.timestamp())], check=False)
        assert process.returncode == 23
        assert lab.snapshot() == (start, 2, 0, 5)
        assert lab.gaps() == [(start, end)]
        assert lab.receipts() == []


def test_long_gap_repair_is_contiguous_across_four_chunks_with_retry():
    with IntegratedLab(scope=BASE, tx=BASE + timedelta(minutes=10)) as lab:
        lab.initialize_offset('raw', 0, 5)
        endpoints = [600, 900, 1200, 1500, 1550]
        start = BASE + timedelta(seconds=endpoints[0])
        end = BASE + timedelta(seconds=endpoints[-1])
        lab.open_gap(start, end)
        for index, (left, right) in enumerate(zip(endpoints, endpoints[1:])):
            chunk_start = BASE + timedelta(seconds=left)
            chunk_end = BASE + timedelta(seconds=right)
            if index == 1:
                with pytest.raises(ValueError):
                    lab.repair(chunk_start, chunk_end, [row(2, left + 1)], complete=False)
                assert lab.gaps() == [(chunk_start, end)]
                assert lab.snapshot()[0] == chunk_start
            lab.repair(chunk_start, chunk_end, [row(index + 1, left + 1)], complete=True)
            assert lab.snapshot() == (chunk_end, index + 3, index + 1, 5)
            assert lab.gaps() == ([(chunk_end, end)] if right < endpoints[-1] else [])
        assert lab.receipts() == [(BASE + timedelta(seconds=left), BASE + timedelta(seconds=right), 1)
                                  for left, right in zip(endpoints, endpoints[1:])]


def test_crash_mid_gap_chunk_preserves_previous_checkpoint_and_retry():
    with IntegratedLab(scope=BASE, tx=BASE + timedelta(minutes=10)) as lab:
        lab.initialize_offset('raw', 0, 5)
        start, first, second, end = [BASE + timedelta(seconds=s) for s in (600, 900, 1200, 1550)]
        lab.open_gap(start, end)
        with pytest.raises(ValueError):
            lab.repair(start, second, [], complete=True)
        lab.repair(start, first, [row(1, 601)], complete=True)
        code = '''import os,sqlite3,sys
db=sqlite3.connect(sys.argv[1],isolation_level=None)
db.execute('BEGIN IMMEDIATE')
db.execute("UPDATE state SET tx=?,generation=generation+1 WHERE wiki='enwiki'", (float(sys.argv[2]),))
db.execute('UPDATE lab_gaps SET start=?', (float(sys.argv[2]),))
db.execute('INSERT INTO lab_receipts VALUES(?,?,0)', (float(sys.argv[3]),float(sys.argv[2])))
os._exit(23)
'''
        child = subprocess.run([sys.executable, '-c', code, str(lab.store.path),
                                str(second.timestamp()), str(first.timestamp())], check=False)
        assert child.returncode == 23
        assert lab.snapshot() == (first, 3, 1, 5)
        assert lab.gaps() == [(first, end)]
        assert lab.receipts() == [(start, first, 1)]
        lab.repair(first, second, [row(2, 901)], complete=True)
        assert lab.snapshot() == (second, 4, 2, 5)
        assert lab.gaps() == [(second, end)]
