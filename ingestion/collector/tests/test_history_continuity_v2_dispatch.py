"""Durable dispatch reservation with synthetic-only evidence adapter."""
import sqlite3
import subprocess
import sys

import pytest

from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_continuity_v2_dispatch import (
    CompletionEvidence,
    DispatchGate,
    Evidence,
    EvidenceAdapter,
    PageEvidence,
    ReplanEvidence,
    StoppedEvidence,
    page_digest,
)
from ingestion.collector.app.history_continuity_v2_store import Policy2Store


class Adapter(EvidenceAdapter):
    def snapshot(self, wiki):
        return Evidence(wiki, 'c' * 64, 3, 200, 260, 'a' * 64, 'sse_gap', 'caught_up', 100)

    def verify_page(self, wiki, token, cursor, next_cursor, rows):
        return PageEvidence(wiki, token, cursor, next_cursor, page_digest(rows))

    def verify_completion(self, wiki, attempt, digest):
        return CompletionEvidence(wiki, attempt, digest)


def seed(gate, wiki='enwiki'):
    if gate.clock is None:
        from itertools import count
        ticks = count()
        gate.clock = lambda: 300 + next(ticks) // 2
    gate.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                    (wiki, 'c' * 64, 3, 200, 260, 'a' * 64, 'sse_gap', 'caught_up', 100))
    gate.db.execute('INSERT INTO dispatch_job VALUES(1,?,?,?,?,?,?,?)',
                    ('b' * 32, 3, 200, 200, 260, '', 1_000))


def test_missing_adapter_never_reserves_or_sends(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store)
        assert gate.begin_page('enwiki', now=300) is None
        assert gate.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (0,)


def test_durable_flight_blocks_second_request_and_pins_frontier(tmp_path):
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        assert isinstance(token, str)
        assert gate.db.execute('SELECT tx FROM state').fetchone() == (200,)
        with pytest.raises(ValueError, match='flight'):
            gate.begin_page('enwiki', now=301)
    with Policy2Store.open(path) as store:
        gate = DispatchGate.open(store, adapter=Adapter(), clock=lambda: 305)
        with pytest.raises(ValueError, match='flight'):
            gate.begin_page('enwiki', now=302)
    with pytest.raises(ValueError):
        ContinuityStore(path)


@pytest.mark.parametrize('statement', [
    "UPDATE state SET tx=201", "UPDATE dispatch_source SET epoch=4",
    "UPDATE dispatch_job SET lease_until=300", "UPDATE dispatch_source SET gap_start=199",
    "UPDATE dispatch_source SET kafka='backlog'", "UPDATE dispatch_source SET cause='unknown'",
    'UPDATE dispatch_source SET retention_start=201',
])
def test_stale_state_cannot_reserve_or_advance(tmp_path, statement):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        gate.db.execute(statement)
        with pytest.raises(ValueError):
            gate.begin_page('enwiki', now=300)
        assert gate.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (0,)


def test_process_death_after_reservation_keeps_flight_and_tx(tmp_path):
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store)
        seed(gate)
    script = r'''
import os,sys
from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate, Evidence, EvidenceAdapter
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
class Adapter(EvidenceAdapter):
    def snapshot(self, wiki):
        return Evidence(wiki, 'c' * 64, 3, 200, 260, 'a' * 64, 'sse_gap', 'caught_up', 100)
with Policy2Store.open(sys.argv[1]) as store:
    DispatchGate.open(store, adapter=Adapter(), clock=lambda: 305).begin_page('enwiki', now=300)
    os._exit(91)
'''
    proc = subprocess.run([sys.executable, '-c', script, str(path)], capture_output=True, timeout=15, check=False)
    assert proc.returncode == 91, proc.stderr.decode(errors='replace')
    with Policy2Store.open(path) as store:
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        with pytest.raises(ValueError, match='flight'):
            DispatchGate.open(store, adapter=Adapter(), clock=lambda: 305).begin_page('enwiki', now=301)


@pytest.mark.parametrize('cause,kafka', [('sse_gap', 'backlog'), ('unknown', 'unknown')])
def test_adapter_backlog_or_unknown_never_reserves(tmp_path, cause, kafka):
    class UnreadyAdapter(EvidenceAdapter):
        def snapshot(self, wiki):
            return Evidence(wiki, 'c' * 64, 3, 200, 260, 'a' * 64, cause, kafka, 100)

    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=UnreadyAdapter())
        seed(gate)
        with pytest.raises(ValueError, match='evidence'):
            gate.begin_page('enwiki', now=300)
        assert gate.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (0,)
        assert gate.db.execute('SELECT tx FROM state').fetchone() == (200,)


@pytest.mark.parametrize('cursor', ['bad\nvalue', 'x' * 4097])
def test_invalid_pagination_cursor_cannot_reserve(tmp_path, cursor):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        gate.db.execute('UPDATE dispatch_job SET cursor=?', (cursor,))
        with pytest.raises(ValueError):
            gate.begin_page('enwiki', now=300)
        assert gate.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (0,)


def test_boolean_evidence_time_is_rejected(tmp_path):
    class InvalidAdapter(EvidenceAdapter):
        def snapshot(self, wiki):
            return Evidence(wiki, 'c' * 64, 3, True, 260, 'a' * 64, 'sse_gap', 'caught_up', 100)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=InvalidAdapter())
        seed(gate)
        with pytest.raises(ValueError):
            gate.begin_page('enwiki', now=300)
        assert gate.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (0,)


def test_raw_source_url_is_rejected_before_reservation(tmp_path):
    class InvalidAdapter(EvidenceAdapter):
        def snapshot(self, wiki):
            return Evidence(wiki, 'https://user:secret@example.invalid/stream', 3, 200, 260,
                            'a' * 64, 'sse_gap', 'caught_up', 100)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=InvalidAdapter())
        seed(gate)
        with pytest.raises(ValueError, match='evidence'):
            gate.begin_page('enwiki', now=300)
        assert gate.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (0,)


def test_database_rejects_raw_source_identity(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        with pytest.raises(sqlite3.IntegrityError):
            gate.db.execute('UPDATE dispatch_source SET source=?', ('https://example.invalid',))


@pytest.mark.parametrize('version', [5, 6, 7, 8])
def test_legacy_dispatch_schema_fails_closed(tmp_path, version):
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        DispatchGate.install(store)
        store.db.execute(f'PRAGMA user_version={version}')
    with pytest.raises(ValueError):
        Policy2Store.open(path)


def test_finish_page_atomically_stages_receipt_cursor_and_releases_marker(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        rows = [{'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}]
        gate.finish_page('enwiki', token, rows, next_cursor=None, now=301)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (0,)
        assert store.db.execute('SELECT revision_id,event_time FROM dispatch_stage').fetchall() == [(9, 210)]
        assert store.db.execute('SELECT input_cursor,next_cursor FROM dispatch_pages').fetchall() == [('', None)]
        assert store.db.execute('SELECT cursor FROM dispatch_job').fetchone() == (None,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_finish_page_freezes_rows_before_validation(tmp_path, monkeypatch):
    from ingestion.collector.app import history_continuity_v2_dispatch as module

    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        row = {'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}
        original_number = module._number
        def changing_number(value, **kwargs):
            if value == 210:
                row['event_time'] = 999
            return original_number(value, **kwargs)
        monkeypatch.setattr(module, '_number', changing_number)
        gate.finish_page('enwiki', token, [row], next_cursor=None, now=301)
        assert row['event_time'] == 999
        assert store.db.execute('SELECT event_time FROM dispatch_stage').fetchone() == (210,)


def test_finish_page_rejects_dictionary_subclasses(tmp_path):
    class UntrustedRow(dict):
        pass
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        with pytest.raises(ValueError, match='row'):
            gate.finish_page('enwiki', token,
                             [UntrustedRow(wiki='enwiki', revision_id=9, event_time=210, event_type='edit')],
                             next_cursor=None, now=301)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)


def test_finish_page_unknown_result_or_stale_epoch_keeps_marker(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        store.db.execute('UPDATE dispatch_source SET epoch=4')
        with pytest.raises(ValueError):
            gate.finish_page('enwiki', token, [], next_cursor=None, now=301)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_pages').fetchone() == (0,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_unverified_response_and_stale_lease_keep_inflight(tmp_path):
    class NoPageEvidence(EvidenceAdapter):
        def snapshot(self, wiki):
            return Adapter().snapshot(wiki)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=NoPageEvidence())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        with pytest.raises(ValueError, match='evidence'):
            gate.finish_page('enwiki', token, [], next_cursor=None, now=301)
        gate = DispatchGate.open(store, adapter=Adapter(), clock=lambda: 1001)
        with pytest.raises(ValueError, match='stale'):
            gate.finish_page('enwiki', token, [], next_cursor=None, now=1000)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_pages').fetchone() == (0,)


def test_bad_page_receipt_digest_keeps_inflight(tmp_path):
    class BadReceipt(Adapter):
        def verify_page(self, wiki, token, cursor, next_cursor, rows):
            return PageEvidence(wiki, token, cursor, next_cursor, '0' * 64)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=BadReceipt())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        with pytest.raises(ValueError, match='evidence'):
            gate.finish_page('enwiki', token, [], next_cursor=None, now=301)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_pages').fetchone() == (0,)


def test_page_verifier_expiring_lease_keeps_flight(tmp_path):
    clock = [301]
    class SlowPage(Adapter):
        def verify_page(self, wiki, token, cursor, next_cursor, rows):
            clock[0] = 1001
            return PageEvidence(wiki, token, cursor, next_cursor, page_digest(rows))
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=SlowPage(), clock=lambda: clock[0])
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        with pytest.raises(ValueError, match='stale'):
            gate.finish_page('enwiki', token, [], next_cursor=None, now=301)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_pages').fetchone() == (0,)


def test_source_snapshot_expiring_lease_cannot_reserve_page(tmp_path):
    clock = [301]
    class SlowSnapshot(Adapter):
        def snapshot(self, wiki):
            clock[0] = 1001
            return super().snapshot(wiki)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=SlowSnapshot(), clock=lambda: clock[0])
        seed(gate)
        with pytest.raises(ValueError, match='stale'):
            gate.begin_page('enwiki', now=300)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (0,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_gap_change_with_same_epoch_and_proof_cannot_finish_page(tmp_path):
    class ChangedGap(Adapter):
        end = 260
        def snapshot(self, wiki):
            return Evidence(wiki, 'c' * 64, 3, 200, self.end, 'a' * 64, 'sse_gap', 'caught_up', 100)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        adapter = ChangedGap()
        gate = DispatchGate.install(store, adapter=adapter)
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        adapter.end = 280
        store.db.execute('UPDATE dispatch_source SET gap_end=280')
        with pytest.raises(ValueError, match='stale'):
            gate.finish_page('enwiki', token, [], next_cursor=None, now=301)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)


def test_finish_page_failure_rolls_back_stage_receipt_and_marker(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        store.db.execute("CREATE TRIGGER fail_page BEFORE INSERT ON dispatch_pages "
                         "BEGIN SELECT RAISE(ABORT, 'synthetic'); END")
        with pytest.raises(sqlite3.IntegrityError):
            gate.finish_page('enwiki', token,
                             [{'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}],
                             next_cursor=None, now=301)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_stage').fetchone() == (0,)
        assert store.db.execute('SELECT count(*) FROM dispatch_pages').fetchone() == (0,)
        assert store.db.execute('SELECT cursor FROM dispatch_job').fetchone() == ('',)


def test_process_death_during_finish_keeps_flight_and_rolls_back_page(tmp_path):
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
    script = r'''
import os,sys
from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter
with Policy2Store.open(sys.argv[1]) as store:
    def trace(sql):
        if sql.startswith('INSERT INTO dispatch_pages'):
            os._exit(92)
    store.db.set_trace_callback(trace)
    gate = DispatchGate.open(store, adapter=Adapter(), clock=lambda: 305)
    gate.finish_page('enwiki', sys.argv[2],
                     [{'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}],
                     next_cursor=None, now=301)
'''
    proc = subprocess.run([sys.executable, '-c', script, str(path), token], capture_output=True,
                          timeout=15, check=False)
    assert proc.returncode == 92, proc.stderr.decode(errors='replace')
    with Policy2Store.open(path) as store:
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_pages').fetchone() == (0,)
        assert store.db.execute('SELECT count(*) FROM dispatch_stage').fetchone() == (0,)
        assert store.db.execute('SELECT cursor FROM dispatch_job').fetchone() == ('',)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_final_commit_applies_completed_page_atomically(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        rows = [{'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}]
        gate.finish_page('enwiki', token, rows, next_cursor=None, now=301)
        gate.commit_job('enwiki', 'b' * 32, now=302)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (260,)
        assert store.db.execute('SELECT revision_id,event_time FROM revisions').fetchall() == [(9, 210)]
        assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (1,)


def test_final_commit_refuses_incomplete_or_tampered_page(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        with pytest.raises(ValueError):
            gate.commit_job('enwiki', 'b' * 32, now=301)
        gate.finish_page('enwiki', token, [], next_cursor=None, now=301)
        store.db.execute("UPDATE dispatch_pages SET digest=?", ('0' * 64,))
        with pytest.raises(ValueError):
            gate.commit_job('enwiki', 'b' * 32, now=302)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (0,)


def test_final_commit_rechecks_lease_after_verifier(tmp_path):
    clock = [300]
    class SlowVerifier(Adapter):
        def verify_completion(self, wiki, attempt, digest):
            clock[0] = 1001
            return CompletionEvidence(wiki, attempt, digest)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=SlowVerifier(), clock=lambda: clock[0])
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        clock[0] = 301
        gate.finish_page('enwiki', token, [], next_cursor=None, now=301)
        clock[0] = 302
        with pytest.raises(ValueError):
            gate.commit_job('enwiki', 'b' * 32, now=302)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (0,)


def test_final_commit_conflict_is_durable_without_advancing_tx(tmp_path):
    from ingestion.collector.app.history_continuity_v2_store import Conflict

    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        store.db.execute("INSERT INTO revisions VALUES(9,211,NULL,'edit')")
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.finish_page('enwiki', token,
                         [{'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}],
                         next_cursor=None, now=301)
        with pytest.raises(Conflict):
            gate.commit_job('enwiki', 'b' * 32, now=302)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (0,)


def test_expired_conflict_commit_keeps_durable_dispatch_fence(tmp_path):
    from ingestion.collector.app.history_continuity_v2_store import PendingDispatch

    ticks = iter([300, 300, 301, 301, 302, 1001])
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        store.db.execute("INSERT INTO revisions VALUES(9,211,NULL,'edit')")
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: next(ticks))
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.finish_page('enwiki', token,
                         [{'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}],
                         next_cursor=None, now=301)
        with pytest.raises(ValueError, match='lease'):
            gate.commit_job('enwiki', 'b' * 32, now=302)
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (0,)
        assert store.db.execute('SELECT count(*) FROM dispatch_job').fetchone() == (1,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        with pytest.raises(PendingDispatch):
            store.read_observed(200, 260)
        with pytest.raises(PendingDispatch):
            store.snapshot()
        with pytest.raises(PendingDispatch):
            store.observed_count(200, 260)


def test_open_gap_blocks_read_before_job_or_flight_exists(tmp_path):
    from ingestion.collector.app.history_continuity_v2_store import PendingDispatch

    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        gate.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                        ('enwiki', 'c' * 64, 3, 200, 260, 'a' * 64, 'sse_gap', 'caught_up', 100))
        with pytest.raises(PendingDispatch):
            store.read_observed(200, 260)
        assert store.db.execute('SELECT count(*) FROM dispatch_job').fetchone() == (0,)


def test_conflict_detection_process_death_keeps_durable_dispatch_fence(tmp_path):
    from ingestion.collector.app.history_continuity_v2_store import PendingDispatch

    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        store.db.execute("INSERT INTO revisions VALUES(9,211,NULL,'edit')")
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.finish_page('enwiki', token,
                         [{'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}],
                         next_cursor=None, now=301)
    script = r'''
import os,sys
from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter
with Policy2Store.open(sys.argv[1]) as store:
    def trace(sql):
        if sql.startswith('INSERT INTO conflicts'):
            os._exit(96)
    store.db.set_trace_callback(trace)
    DispatchGate.open(store, adapter=Adapter(), clock=lambda: 302).commit_job('enwiki', 'b'*32, now=302)
'''
    proc = subprocess.run([sys.executable, '-c', script, str(path)], capture_output=True, timeout=15, check=False)
    assert proc.returncode == 96, proc.stderr.decode(errors='replace')
    with Policy2Store.open(path) as store:
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (0,)
        assert store.db.execute('SELECT count(*) FROM dispatch_job').fetchone() == (1,)
        with pytest.raises(PendingDispatch):
            store.read_observed(200, 260)


def test_final_commit_deduplicates_same_revision_across_pages(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        row = {'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}
        token = gate.begin_page('enwiki', now=300)
        gate.finish_page('enwiki', token, [row], next_cursor='page2', now=301)
        token = gate.begin_page('enwiki', now=302)
        gate.finish_page('enwiki', token, [row], next_cursor=None, now=303)
        gate.commit_job('enwiki', 'b' * 32, now=304)
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
        assert store.db.execute('SELECT sum(count) FROM minutes').fetchone() == (1,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (260,)


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
def test_final_commit_retains_gap_remainder_for_next_chunk(tmp_path, wiki):
    class ChunkAdapter(Adapter):
        start = 200
        def snapshot(self, wiki):
            return Evidence(wiki, 'c' * 64, 3, self.start, 320, 'a' * 64, 'sse_gap', 'caught_up', 100)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki=wiki, scope=100, tx=200) as store:
        adapter = ChunkAdapter()
        gate = DispatchGate.install(store, adapter=adapter, clock=lambda: 350)
        seed(gate, wiki)
        store.db.execute('UPDATE dispatch_source SET gap_end=320')
        token = gate.begin_page(wiki, now=350)
        gate.clock = lambda: 351
        gate.finish_page(wiki, token, [], next_cursor=None, now=351)
        gate.clock = lambda: 400
        gate.commit_job(wiki, 'b' * 32, now=352)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (260,)
        assert store.db.execute('SELECT gap_start,gap_end FROM dispatch_source').fetchone() == (260, 320)
        adapter.start = 260
        store.db.execute('INSERT INTO dispatch_job VALUES(1,?,?,?,?,?,?,?)', ('d' * 32, 3, 260, 260, 320, '', 1000))
        token = gate.begin_page(wiki, now=400)
        gate.clock = lambda: 402
        gate.finish_page(wiki, token, [], next_cursor=None, now=401)
        gate.commit_job(wiki, 'd' * 32, now=402)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (320,)
        assert store.db.execute('SELECT count(*) FROM dispatch_source').fetchone() == (0,)
        assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (2,)


@pytest.mark.parametrize('moment', ['before_commit', 'after_commit'])
def test_process_death_around_final_commit_preserves_atomic_state(tmp_path, moment):
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.finish_page('enwiki', token,
                         [{'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}],
                         next_cursor=None, now=301)
    script = r'''
import os,sys
from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter
with Policy2Store.open(sys.argv[1]) as store:
    if sys.argv[2] == 'before_commit':
        def trace(sql):
            if sql.startswith('INSERT INTO dispatch_commits'):
                os._exit(94)
        store.db.set_trace_callback(trace)
    DispatchGate.open(store, adapter=Adapter(), clock=lambda: 302).commit_job('enwiki', 'b'*32, now=302)
    os._exit(95)
'''
    proc = subprocess.run([sys.executable, '-c', script, str(path), moment], capture_output=True,
                          timeout=15, check=False)
    assert proc.returncode == (94 if moment == 'before_commit' else 95), proc.stderr.decode(errors='replace')
    with Policy2Store.open(path) as store:
        expected = (200, 0, 0, 1) if moment == 'before_commit' else (260, 1, 1, 0)
        actual = (store.db.execute('SELECT tx FROM state').fetchone()[0],
                  store.db.execute('SELECT count(*) FROM revisions').fetchone()[0],
                  store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone()[0],
                  store.db.execute('SELECT count(*) FROM dispatch_job').fetchone()[0])
        assert actual == expected


def test_recovery_without_stopped_evidence_keeps_flight(tmp_path):
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        with pytest.raises(ValueError):
            gate.recover_flight('enwiki', token)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)


def test_verified_stopped_request_retires_attempt_and_never_retries_automatically(tmp_path):
    from ingestion.collector.app.history_continuity_v2_store import PendingDispatch

    class StoppedAdapter(Adapter):
        def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
            return StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e' * 64)
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=StoppedAdapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.recover_flight('enwiki', token)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (0,)
        assert store.db.execute('SELECT count(*) FROM dispatch_abandoned').fetchone() == (1,)
        with pytest.raises(ValueError, match='abandoned'):
            gate.begin_page('enwiki', now=301)
        with pytest.raises(PendingDispatch):
            store.read_observed(200, 260)
    with Policy2Store.open(path) as store:
        gate = DispatchGate.open(store, adapter=StoppedAdapter(), clock=lambda: 305)
        with pytest.raises(ValueError, match='abandoned'):
            gate.begin_page('enwiki', now=302)


@pytest.mark.parametrize('mismatch', ['token', 'epoch', 'source', 'flight_sha256'])
def test_stale_stopped_evidence_keeps_flight(tmp_path, mismatch):
    from dataclasses import replace

    class StoppedAdapter(Adapter):
        def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
            evidence = StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e' * 64)
            return replace(evidence, **{mismatch: {'token': 'f' * 32, 'epoch': 2,
                                                  'source': 'd' * 64, 'flight_sha256': 'f' * 64}[mismatch]})
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=StoppedAdapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        with pytest.raises(ValueError):
            gate.recover_flight('enwiki', token)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_abandoned').fetchone() == (0,)


def test_stopped_request_source_epoch_change_keeps_flight(tmp_path):
    class StoppedAdapter(Adapter):
        def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
            return StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e' * 64)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=StoppedAdapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.db.execute('UPDATE dispatch_source SET epoch=4')
        with pytest.raises(ValueError, match='stale'):
            gate.recover_flight('enwiki', token)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)


def test_process_death_during_recovery_keeps_original_flight(tmp_path):
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter())
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
    script = r'''
import os,sys
from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate, StoppedEvidence
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter
class StoppedAdapter(Adapter):
    def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
        return StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e'*64)
with Policy2Store.open(sys.argv[1]) as store:
    def trace(sql):
        if sql.startswith('DELETE FROM dispatch_flight'):
            os._exit(97)
    store.db.set_trace_callback(trace)
    DispatchGate.open(store, adapter=StoppedAdapter()).recover_flight('enwiki', sys.argv[2])
'''
    proc = subprocess.run([sys.executable, '-c', script, str(path), token], capture_output=True, timeout=15, check=False)
    assert proc.returncode == 97, proc.stderr.decode(errors='replace')
    with Policy2Store.open(path) as store:
        assert store.db.execute('SELECT token FROM dispatch_flight').fetchone() == (token,)
        assert store.db.execute('SELECT count(*) FROM dispatch_abandoned').fetchone() == (0,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_verified_abandoned_attempt_replans_without_reusing_old_stage(tmp_path):
    from ingestion.collector.app.history_continuity_v2_store import PendingDispatch

    class RecoveryAdapter(Adapter):
        def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
            return StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e' * 64)
        def verify_replan(self, wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch):
            return ReplanEvidence(wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch)
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=RecoveryAdapter(), clock=lambda: 305)
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.recover_flight('enwiki', token)
        attempt = gate.replan_abandoned('enwiki', 'b' * 32, now=301)
        assert attempt != 'b' * 32
        assert store.db.execute('SELECT attempt,cursor FROM dispatch_job').fetchone() == (attempt, '')
        assert store.db.execute('SELECT attempt,replanned_to FROM dispatch_abandoned').fetchall() == [('b' * 32, attempt)]
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        with pytest.raises(PendingDispatch):
            store.read_observed(200, 260)
        assert gate.begin_page('enwiki', now=302)


def test_abandoned_replan_requires_fresh_proof_and_no_backlog(tmp_path):
    class StoppedOnly(Adapter):
        def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
            return StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e' * 64)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=StoppedOnly(), clock=lambda: 305)
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.recover_flight('enwiki', token)
        with pytest.raises(ValueError):
            gate.replan_abandoned('enwiki', 'b' * 32, now=301)
        assert store.db.execute('SELECT attempt FROM dispatch_job').fetchone() == ('b' * 32,)
        assert store.db.execute('SELECT replanned_to FROM dispatch_abandoned').fetchone() == (None,)


@pytest.mark.parametrize('include_old', [True, False])
def test_replan_pages_are_separate_and_prior_observations_cannot_disappear(tmp_path, include_old):
    class RecoveryAdapter(Adapter):
        def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
            return StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e' * 64)
        def verify_replan(self, wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch):
            return ReplanEvidence(wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch)
    row = {'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=RecoveryAdapter(), clock=lambda: 305)
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.finish_page('enwiki', token, [row], next_cursor='page2', now=305)
        token = gate.begin_page('enwiki', now=305)
        gate.recover_flight('enwiki', token)
        replacement = gate.replan_abandoned('enwiki', 'b' * 32, now=305)
        token = gate.begin_page('enwiki', now=305)
        gate.finish_page('enwiki', token, [row] if include_old else [], next_cursor='new-page2', now=305)
        token = gate.begin_page('enwiki', now=305)
        gate.finish_page('enwiki', token, [], next_cursor=None, now=305)
        assert store.db.execute('SELECT count(DISTINCT attempt) FROM dispatch_pages').fetchone() == (2,)
        if include_old:
            gate.commit_job('enwiki', replacement, now=305)
            assert store.db.execute('SELECT tx FROM state').fetchone() == (260,)
            assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
        else:
            with pytest.raises(ValueError, match='prior observed'):
                gate.commit_job('enwiki', replacement, now=305)
            assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_replan_conflicting_page_id_persists_conflict_marker(tmp_path):
    from ingestion.collector.app.history_continuity_v2_store import Conflict

    class RecoveryAdapter(Adapter):
        def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
            return StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e' * 64)
        def verify_replan(self, wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch):
            return ReplanEvidence(wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch)
    row = {'wiki': 'enwiki', 'revision_id': 9, 'event_time': 210, 'event_type': 'edit', 'page_id': 42}
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=RecoveryAdapter(), clock=lambda: 305, page_ids=True)
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.finish_page('enwiki', token, [row], next_cursor='page2', now=305)
        token = gate.begin_page('enwiki', now=305)
        gate.recover_flight('enwiki', token)
        attempt = gate.replan_abandoned('enwiki', 'b' * 32, now=305)
        token = gate.begin_page('enwiki', now=305)
        gate.finish_page('enwiki', token, [dict(row, page_id=43)], next_cursor=None, now=305)
        with pytest.raises(Conflict):
            gate.commit_job('enwiki', attempt, now=305)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)
    with Policy2Store.open(path) as store:
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)


@pytest.mark.parametrize('statement', ["UPDATE dispatch_source SET epoch=4", "UPDATE dispatch_source SET kafka='backlog'"])
def test_replan_stale_epoch_or_backlog_preserves_abandoned(tmp_path, statement):
    class RecoveryAdapter(Adapter):
        def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
            return StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e' * 64)
        def verify_replan(self, wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch):
            return ReplanEvidence(wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=RecoveryAdapter(), clock=lambda: 305)
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.recover_flight('enwiki', token)
        store.db.execute(statement)
        with pytest.raises(ValueError):
            gate.replan_abandoned('enwiki', 'b' * 32, now=301)
        assert store.db.execute('SELECT attempt FROM dispatch_job').fetchone() == ('b' * 32,)
        assert store.db.execute('SELECT replanned_to FROM dispatch_abandoned').fetchone() == (None,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


@pytest.mark.parametrize('reconnected', [False, True])
@pytest.mark.parametrize('moment', ['before_commit', 'after_commit'])
def test_process_death_around_replan_preserves_atomicity(tmp_path, moment, reconnected):
    class StoppedAdapter(Adapter):
        def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
            return StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e' * 64)
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=StoppedAdapter(), clock=lambda: 305)
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.recover_flight('enwiki', token)
        if reconnected:
            store.db.execute('UPDATE dispatch_source SET epoch=4')
    script = r'''
import os,sys
from dataclasses import replace
from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate, ReplanEvidence
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter
class RecoveryAdapter(Adapter):
    def snapshot(self, wiki):
        return replace(super().snapshot(wiki), epoch=int(sys.argv[3]))
    def verify_replan(self, wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch):
        return ReplanEvidence(wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch)
with Policy2Store.open(sys.argv[1]) as store:
    if sys.argv[2] == 'before_commit':
        def trace(sql):
            if sql.startswith('UPDATE dispatch_abandoned SET replanned_to'):
                os._exit(98)
        store.db.set_trace_callback(trace)
    DispatchGate.open(store, adapter=RecoveryAdapter(), clock=lambda: 305).replan_abandoned('enwiki', 'b'*32, now=301)
    os._exit(99)
'''
    proc = subprocess.run([sys.executable, '-c', script, str(path), moment, '4' if reconnected else '3'], capture_output=True,
                          timeout=15, check=False)
    assert proc.returncode == (98 if moment == 'before_commit' else 99), proc.stderr.decode(errors='replace')
    with Policy2Store.open(path) as store:
        job = store.db.execute('SELECT attempt,cursor,epoch FROM dispatch_job').fetchone()
        marker = store.db.execute('SELECT attempt,replanned_to FROM dispatch_abandoned').fetchone()
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        if moment == 'before_commit':
            assert job == ('b' * 32, '', 3) and marker == ('b' * 32, None)
        else:
            assert job[0] != 'b' * 32 and job[1] == '' and job[2] == (4 if reconnected else 3)
            assert marker == ('b' * 32, job[0])


@pytest.mark.parametrize('reconnect_before_stop', [True, False])
def test_replan_after_reconnect_binds_old_and_new_epoch(tmp_path, reconnect_before_stop):
    class ReconnectedAdapter(Adapter):
        epoch = 3
        def snapshot(self, wiki):
            return Evidence(wiki, 'c' * 64, self.epoch, 200, 260, 'a' * 64, 'sse_gap', 'caught_up', 100)
        def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
            return StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e' * 64)
        def verify_replan(self, wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch):
            return ReplanEvidence(wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        adapter = ReconnectedAdapter()
        gate = DispatchGate.install(store, adapter=adapter, clock=lambda: 305)
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        if reconnect_before_stop:
            adapter.epoch = 4
            store.db.execute('UPDATE dispatch_source SET epoch=4')
        gate.recover_flight('enwiki', token)
        if not reconnect_before_stop:
            adapter.epoch = 4
            store.db.execute('UPDATE dispatch_source SET epoch=4')
        new_attempt = gate.replan_abandoned('enwiki', 'b' * 32, now=301)
        assert store.db.execute('SELECT attempt,epoch,cursor FROM dispatch_job').fetchone() == (new_attempt, 4, '')
        assert store.db.execute('SELECT epoch,replanned_to FROM dispatch_abandoned').fetchone() == (3, new_attempt)
        new_token = gate.begin_page('enwiki', now=302)
        assert new_token != token
        with pytest.raises(ValueError, match='token'):
            gate.finish_page('enwiki', token, [], next_cursor=None, now=305)
        assert store.db.execute('SELECT token FROM dispatch_flight').fetchone() == (new_token,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


@pytest.mark.parametrize('defect', ['identity', 'backlog', 'no_gap', 'older_epoch', 'stale_proof'])
def test_reconnect_replan_requires_fresh_bound_evidence(tmp_path, defect):
    class ReconnectedAdapter(Adapter):
        epoch, source, cause, kafka, proof_epoch = 3, 'c' * 64, 'sse_gap', 'caught_up', None
        def snapshot(self, wiki):
            return Evidence(wiki, self.source, self.epoch, 200, 260, 'a' * 64, self.cause, self.kafka, 100)
        def verify_stopped(self, wiki, token, attempt, epoch, source, digest):
            return StoppedEvidence(wiki, token, attempt, epoch, source, digest, 'e' * 64)
        def verify_replan(self, wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end, new_epoch):
            return ReplanEvidence(wiki, attempt, token, epoch, source, digest, stop_proof, tx, gap_end,
                                  self.proof_epoch if self.proof_epoch is not None else new_epoch)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        adapter = ReconnectedAdapter()
        gate = DispatchGate.install(store, adapter=adapter, clock=lambda: 305)
        seed(gate)
        token = gate.begin_page('enwiki', now=300)
        gate.recover_flight('enwiki', token)
        adapter.epoch = 2 if defect == 'older_epoch' else 4
        adapter.source = 'd' * 64 if defect == 'identity' else adapter.source
        adapter.kafka = 'backlog' if defect == 'backlog' else adapter.kafka
        adapter.cause = 'live' if defect == 'no_gap' else adapter.cause
        adapter.proof_epoch = 3 if defect == 'stale_proof' else None
        store.db.execute('UPDATE dispatch_source SET epoch=?,source=?,cause=?,kafka=?',
                         (adapter.epoch, adapter.source, adapter.cause, adapter.kafka))
        with pytest.raises(ValueError):
            gate.replan_abandoned('enwiki', 'b' * 32, now=301)
        assert store.db.execute('SELECT attempt,epoch FROM dispatch_job').fetchone() == ('b' * 32, 3)
        assert store.db.execute('SELECT replanned_to FROM dispatch_abandoned').fetchone() == (None,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
