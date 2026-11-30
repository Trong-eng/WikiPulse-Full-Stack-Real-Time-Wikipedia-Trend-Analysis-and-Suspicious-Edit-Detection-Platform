"""Fixed-clock synthetic composition, not an operational E2E or source proof.

Barrier inputs, Kafka offsets, SSE gap and paginated Wikimedia responses below
are asserted by this test; they are not acquired from external systems.
"""
import subprocess
import sys
from datetime import datetime, timedelta, timezone

from ingestion.collector.app.history_bridge_integrated_lab import BridgeLab, SyntheticSession
from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_continuity_integrated_lab import IntegratedLab
from ingestion.collector.app.history_continuity_scheduler import Gap, Observation, decide
from ingestion.collector.app.history_live_barrier import Barrier, eligible_frontier

BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)
TX = BASE + timedelta(minutes=15)
NOW = TX + timedelta(seconds=35)


def test_fake_backlog_keeps_frontier_and_never_fetches_recentchanges():
    with IntegratedLab(scope=BASE, tx=TX) as lab:
        lab.initialize_offset('raw', 0, 5)
        barrier = Barrier('enwiki', 'synthetic', 'epoch-1', 'raw', TX + timedelta(seconds=2), {0: 6})
        candidate, status = eligible_frontier(
            barrier, frontier=TX, now=NOW, wiki='enwiki', source_id='synthetic', epoch='epoch-1',
            topic='raw', consumed_offsets=lab.kafka_offsets('raw'), policy_accepted=True,
            source_state='live', gap_open=False)
        assert (candidate, status) == (TX, 'backlog')
        observation = Observation(source='live', source_epoch=1, processed_epoch=1, kafka='backlog',
                                  tx=int(TX.timestamp()), now=int(NOW.timestamp()),
                                  confirmed_through=int(barrier.candidate_time.timestamp()), gap=None,
                                  source_recentchanges_earliest=int(BASE.timestamp()))
        session = SyntheticSession([])
        decision = decide(observation)
        assert decision.action == 'wait' and decision.interval is None
        assert session.requests == []
        assert lab.snapshot() == (TX, 1, 0, 5)


def test_fake_gap_pagination_restart_dedup_and_crash_before_commit(monkeypatch):
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: NOW)
    gap_end = TX + timedelta(seconds=30)
    with IntegratedLab(scope=BASE, tx=TX) as lab:
        lab.initialize_offset('raw', 0, 5)
        event_time = TX + timedelta(seconds=10)
        lab.apply_kafka([{'wiki': 'enwiki', 'revision_id': 1, 'event_time': event_time, 'page_id': None}],
                        topic='raw', partition=0, start_offset=5, end_offset=6)
        lab.open_gap(TX, gap_end)
        observation = Observation(source='live', source_epoch=1, processed_epoch=1, kafka='caught_up',
                                  tx=int(TX.timestamp()), now=int(NOW.timestamp()),
                                  confirmed_through=int(NOW.timestamp()),
                                  gap=Gap(int(TX.timestamp()), int(gap_end.timestamp()), 'sse_disconnect'),
                                  source_recentchanges_earliest=int(BASE.timestamp()))
        decision = decide(observation)
        assert decision.action == 'recover_gap'
        assert decision.interval == (int(TX.timestamp()), int(gap_end.timestamp()))
        worker = BridgeLab(lab)
        attempt = worker.new_attempt(TX, gap_end)
        first = SyntheticSession([{'query': {'recentchanges': [
            {'type': 'edit', 'revid': 1, 'timestamp': '2026-01-01T00:15:10Z'}]},
            'continue': {'continue': '-||', 'rccontinue': 'synthetic-next'}}])
        assert worker.fetch_page(attempt, first) is False
        assert lab.snapshot() == (TX, 3, 1, 6)
        # Close/reopen the real store connection against the lab-owned database.
        canonical_path = lab.store.path
        lab.store.close()
        lab.store = ContinuityStore(canonical_path)
        worker = BridgeLab(lab)
        second = SyntheticSession([{'query': {'recentchanges': [
            {'type': 'new', 'revid': 2, 'timestamp': '2026-01-01T00:15:20Z'}]}}])
        assert worker.fetch_page(attempt, second) is True
        assert second.requests[0]['params']['rccontinue'] == 'synthetic-next'
        code = '''import os,sqlite3,sys
db=sqlite3.connect(sys.argv[1], isolation_level=None)
db.execute('BEGIN IMMEDIATE')
db.execute("UPDATE state SET tx=? WHERE wiki='enwiki'", (float(sys.argv[2]),))
db.execute('DELETE FROM lab_gaps')
os._exit(23)
'''
        child = subprocess.run([sys.executable, '-c', code, str(lab.store.path),
                                str(gap_end.timestamp())], check=False)
        assert child.returncode == 23
        assert lab.snapshot() == (TX, 3, 1, 6)
        assert lab.gaps() == [(TX, gap_end)]
        worker = BridgeLab(lab)
        worker.commit(attempt)
        assert lab.snapshot() == (gap_end, 4, 2, 6)
        assert lab.gaps() == []
        assert lab.receipts() == [(TX, gap_end, 2)]
