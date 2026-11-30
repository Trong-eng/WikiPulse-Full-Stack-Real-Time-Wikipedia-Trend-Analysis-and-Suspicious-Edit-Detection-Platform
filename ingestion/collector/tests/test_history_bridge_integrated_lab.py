"""Bridge and canonical integration with exclusively synthetic source pages."""
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app.history_bridge import BridgeConflict, BridgeError, _lock_writer
from ingestion.collector.app.history_bridge_integrated_lab import BridgeLab, SyntheticSession
from ingestion.collector.app.history_continuity_integrated_lab import IntegratedLab

BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)
START, END = BASE + timedelta(minutes=10), BASE + timedelta(minutes=15)


@pytest.fixture(autouse=True)
def fake_clock(monkeypatch):
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: BASE + timedelta(hours=1))


def page(revision, stamp, *, cursor=None):
    value = {'query': {'recentchanges': [{'type': 'edit', 'revid': revision, 'timestamp': stamp}]}}
    if cursor:
        value['continue'] = {'continue': '-||', 'rccontinue': cursor}
    return value


def test_paginated_stage_resumes_same_attempt_and_commits_only_after_complete():
    with IntegratedLab(scope=BASE, tx=START) as store:
        store.initialize_offset('raw', 0, 5)
        store.open_gap(START, END)
        worker = BridgeLab(store)
        attempt = worker.new_attempt(START, END)
        session = SyntheticSession([page(1, '2026-01-01T00:11:00Z', cursor='page-2')])
        assert worker.fetch_page(attempt, session) is False
        with pytest.raises(ValueError):
            worker.commit(attempt)
        assert store.snapshot() == (START, 2, 0, 5)
        resumed = BridgeLab(store)
        session = SyntheticSession([page(2, '2026-01-01T00:12:00Z')])
        assert resumed.fetch_page(attempt, session) is True
        assert session.requests[0]['params']['rccontinue'] == 'page-2'
        resumed.commit(attempt)
        assert store.snapshot() == (END, 3, 2, 5)
        assert store.gaps() == []


def test_new_attempt_same_bounds_never_reuses_old_incomplete_or_complete_stage():
    with IntegratedLab(scope=BASE, tx=START) as store:
        store.open_gap(START, END)
        worker = BridgeLab(store)
        first = worker.new_attempt(START, END)
        worker.fetch_page(first, SyntheticSession([page(1, '2026-01-01T00:11:00Z', cursor='old')]))
        second = worker.new_attempt(START, END)
        assert first != second
        with pytest.raises(ValueError):
            worker.commit(first)
        session = SyntheticSession([page(2, '2026-01-01T00:12:00Z')])
        assert worker.fetch_page(second, session) is True
        assert 'rccontinue' not in session.requests[0]['params']
        worker.commit(second)
        assert store.snapshot()[2] == 1


def test_conflicting_source_cannot_commit_gap():
    with IntegratedLab(scope=BASE, tx=START) as store:
        store.open_gap(START, END)
        worker = BridgeLab(store)
        attempt = worker.new_attempt(START, END)
        conflicting = {'query': {'recentchanges': [
            {'type': 'edit', 'revid': 1, 'timestamp': '2026-01-01T00:11:00Z'},
            {'type': 'edit', 'revid': 1, 'timestamp': '2026-01-01T00:12:00Z'}]}}
        with pytest.raises(BridgeConflict):
            worker.fetch_page(attempt, SyntheticSession([conflicting]))
        with pytest.raises(ValueError):
            worker.commit(attempt)
        with pytest.raises(ValueError):
            worker.new_attempt(START, END)
        assert store.gaps() == [(START, END)]
        assert store.snapshot()[0] == START


def test_external_session_is_refused():
    with IntegratedLab(scope=BASE, tx=START) as store:
        store.open_gap(START, END)
        worker = BridgeLab(store)
        attempt = worker.new_attempt(START, END)
        with pytest.raises(ValueError):
            worker.fetch_page(attempt, object())


def test_complete_old_stage_is_not_reused_by_new_attempt():
    with IntegratedLab(scope=BASE, tx=START) as store:
        store.open_gap(START, END)
        worker = BridgeLab(store)
        first = worker.new_attempt(START, END)
        assert worker.fetch_page(first, SyntheticSession([page(1, '2026-01-01T00:11:00Z')]))
        second = worker.new_attempt(START, END)
        with pytest.raises(ValueError):
            worker.commit(first)
        source = SyntheticSession([page(2, '2026-01-01T00:12:00Z')])
        assert worker.fetch_page(second, source)
        assert len(source.requests) == 1
        worker.commit(second)
        assert store.snapshot()[2] == 1


def test_stage_with_missing_revision_does_not_close_gap():
    with IntegratedLab(scope=BASE, tx=START) as store:
        store.open_gap(START, END)
        worker = BridgeLab(store)
        attempt = worker.new_attempt(START, END)
        assert worker.fetch_page(attempt, SyntheticSession([page(0, '2026-01-01T00:11:00Z')]))
        with pytest.raises(ValueError):
            worker.commit(attempt)
        assert store.gaps() == [(START, END)]


def test_two_instances_share_coordinator_lock_and_stale_attempt_cannot_write():
    with IntegratedLab(scope=BASE, tx=START) as store:
        store.open_gap(START, END)
        first, second = BridgeLab(store), BridgeLab(store)
        attempt = first.new_attempt(START, END)
        first.fetch_page(attempt, SyntheticSession([page(1, '2026-01-01T00:11:00Z', cursor='old')]))
        with closing(_lock_writer(first._coordinator_path)):
            with pytest.raises(BridgeError):
                second.new_attempt(START, END)
        replacement = second.new_attempt(START, END)
        assert replacement != attempt
        with pytest.raises(ValueError):
            first.fetch_page(attempt, SyntheticSession([page(2, '2026-01-01T00:12:00Z')]))
        assert store.gaps() == [(START, END)]


def test_missing_started_stage_blocks_restart_or_replacement():
    with IntegratedLab(scope=BASE, tx=START) as store:
        store.open_gap(START, END)
        first = BridgeLab(store)
        attempt = first.new_attempt(START, END)
        first.fetch_page(attempt, SyntheticSession([page(1, '2026-01-01T00:11:00Z', cursor='old')]))
        first._path(attempt).unlink()
        second = BridgeLab(store)
        with pytest.raises(ValueError, match='missing'):
            second.new_attempt(START, END)
        with pytest.raises(ValueError, match='missing'):
            second.fetch_page(attempt, SyntheticSession([page(2, '2026-01-01T00:12:00Z')]))
        assert store.gaps() == [(START, END)]
