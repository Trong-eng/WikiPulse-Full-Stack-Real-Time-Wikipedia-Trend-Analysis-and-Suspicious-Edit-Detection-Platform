"""Synthetic provider/session only: no evidence of real source provenance."""
import sqlite3
import subprocess
import sys
from datetime import datetime, timezone

import pytest

from ingestion.collector.app.history_continuity_v2_fixture_provider import FixtureProvider
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
from ingestion.collector.app.history_continuity_v2_worker import Policy2Worker
from ingestion.collector.tests.test_history_bridge_integrated_lab import SyntheticSession


def test_default_backlog_unknown_never_fetches(tmp_path):
    source = SyntheticSession([])
    assert Policy2Worker(tmp_path, source).step('enwiki', now_us=10_000_000) == 'unknown'
    assert source.requests == []


def test_synthetic_gap_dispatches_exact_bounds_then_commits(tmp_path, monkeypatch):
    start = 1_000_000_000_000_000
    end = start + 60_000_000
    now = datetime.fromtimestamp((end + 1_000_000) // 1_000_000, timezone.utc)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    timestamp = datetime.fromtimestamp((start + 1_000_000) // 1_000_000, timezone.utc).isoformat()
    source = SyntheticSession([{'query': {'recentchanges': [
        {'type': 'edit', 'revid': 7, 'timestamp': timestamp}]}}])
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=start - 86_400_000_000,
                             tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: end + 1_000_000)
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
        worker = Policy2Worker(tmp_path, source, provider=provider)
        assert worker.step('enwiki', now_us=end + 1_000_000) == 'repaired'
        assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)
        assert store.db.execute('SELECT revision_id FROM revisions').fetchall() == [(7,)]
        assert store.db.execute('SELECT start,end FROM fixture_receipt').fetchall() == [(start, end)]
        assert len(source.requests) == 1


def test_fixture_provider_cannot_commit_without_completed_stage(tmp_path):
    start = 1_000_000_000_000_000
    end = start + 60_000_000
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=start - 1_000_000,
                             tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: end + 1_000_000)
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
        claim = provider.claim('enwiki', end + 1_000_000)
        with pytest.raises(ValueError):
            provider.commit(claim, [])
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)


@pytest.mark.parametrize('kafka', ['backlog', 'unknown'])
def test_durable_provider_backlog_and_unknown_never_call_rc(tmp_path, kafka):
    start, end = 1_000_000_000_000_000, 1_000_000_060_000_000
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=start - 1_000_000,
                             tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: end + 1_000_000)
        provider.set_observation(epoch=4, source='sse_gap', kafka=kafka, gap_start=start, gap_end=end)
        source = SyntheticSession([])
        assert Policy2Worker(tmp_path, source, provider=provider).step('enwiki', now_us=end + 1_000_000) == (
            'wait' if kafka == 'backlog' else 'unknown')
        assert source.requests == []
        assert store.db.execute('SELECT count(*) FROM fixture_job').fetchone() == (0,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)


def test_epoch_change_during_fetch_cannot_commit(tmp_path, monkeypatch):
    start, end = 1_000_000_000_000_000, 1_000_000_060_000_000
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now',
                        lambda: datetime.fromtimestamp((end + 1_000_000) // 1_000_000, timezone.utc))
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=start - 1_000_000,
                             tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: end + 1_000_000)
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
        class ChangedSource(SyntheticSession):
            def get(self, url, **kwargs):
                provider.set_observation(epoch=5, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
                return super().get(url, **kwargs)
        source = ChangedSource([{'query': {'recentchanges': []}}])
        with pytest.raises(ValueError, match='stale'):
            Policy2Worker(tmp_path, source, provider=provider).step('enwiki', now_us=end + 1_000_000)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        assert store.db.execute('SELECT count(*) FROM fixture_receipt').fetchone() == (0,)
        assert store.db.execute('SELECT count(*) FROM fixture_job').fetchone() == (1,)


def test_restart_resumes_pagination_with_exact_microsecond_bounds(tmp_path, monkeypatch):
    start = 1_000_000_000_123_456
    end = start + 60_000_000
    now_us = end + 1_000_000
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now',
                        lambda: datetime.fromtimestamp(now_us // 1_000_000 + 1, timezone.utc))
    path = tmp_path / 'canonical.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=start - 1_000_000, tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: now_us)
        provider.set_observation(epoch=4, source='app_stop', kafka='caught_up', gap_start=start, gap_end=end)
        source = SyntheticSession([{'query': {'recentchanges': []},
                                    'continue': {'continue': '-||', 'rccontinue': 'saved'}}])
        assert Policy2Worker(tmp_path, source, provider=provider).step('enwiki', now_us=now_us) == 'pending'
        attempt = store.db.execute('SELECT attempt FROM fixture_job').fetchone()
        assert source.requests[0]['params']['rcstart'].endswith('.123456Z')
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
    with Policy2Store.open(path) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: now_us)
        source = SyntheticSession([{'query': {'recentchanges': []}}])
        assert Policy2Worker(tmp_path, source, provider=provider).step('enwiki', now_us=now_us) == 'repaired'
        assert source.requests[0]['params']['rccontinue'] == 'saved'
        assert store.db.execute('SELECT attempt FROM fixture_receipt').fetchone() == attempt
        assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
def test_commit_failure_rolls_back_and_resumes_completed_attempt(tmp_path, monkeypatch, wiki):
    start, end = 1_000_000_000_000_000, 1_000_000_060_000_000
    now_us = end + 1_000_000
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now',
                        lambda: datetime.fromtimestamp(now_us // 1_000_000, timezone.utc))
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki=wiki, scope=start - 1_000_000,
                             tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: now_us)
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
        store.db.execute("CREATE TRIGGER fail_receipt BEFORE INSERT ON fixture_receipt "
                         "BEGIN SELECT RAISE(ABORT, 'synthetic'); END")
        source = SyntheticSession([{'query': {'recentchanges': []}}])
        with pytest.raises(sqlite3.IntegrityError):
            Policy2Worker(tmp_path, source, provider=provider).step(wiki, now_us=now_us)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        assert store.db.execute('SELECT count(*) FROM fixture_receipt').fetchone() == (0,)
        assert store.db.execute('SELECT count(*) FROM fixture_job').fetchone() == (1,)
        store.db.execute('DROP TRIGGER fail_receipt')
        retry = SyntheticSession([])
        assert Policy2Worker(tmp_path, retry, provider=provider).step(wiki, now_us=now_us) == 'repaired'
        assert retry.requests == []
        assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)


def test_lease_expires_during_source_fetch_without_commit(tmp_path, monkeypatch):
    start, end = 1_000_000_000_000_000, 1_000_000_060_000_000
    now = [end + 1_000_000]
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now',
                        lambda: datetime.fromtimestamp(now[0] // 1_000_000, timezone.utc))
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=start - 1_000_000,
                             tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: now[0])
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
        class ExpiredSource(SyntheticSession):
            def get(self, url, **kwargs):
                now[0] += 601_000_000
                return super().get(url, **kwargs)
        source = ExpiredSource([{'query': {'recentchanges': []}}])
        with pytest.raises(ValueError, match='stale'):
            Policy2Worker(tmp_path, source, provider=provider).step('enwiki', now_us=end + 1_000_000)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        assert store.db.execute('SELECT count(*) FROM fixture_receipt').fetchone() == (0,)


def test_out_of_retention_gap_refuses_request(tmp_path):
    start = 1_000_000_000_000_000
    end = start + 60_000_000
    now_us = start + 30 * 86400 * 1_000_000
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=start - 1_000_000,
                             tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: now_us)
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
        source = SyntheticSession([])
        with pytest.raises(ValueError, match='retention'):
            Policy2Worker(tmp_path, source, provider=provider).step('enwiki', now_us=now_us)
        assert source.requests == []
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)


def test_gap_start_before_frontier_is_not_clipped_or_fetched(tmp_path):
    start, end = 1_000_000_000_123_456, 1_000_000_060_123_456
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=start - 1_000_000,
                             tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: end + 1_000_000)
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start - 1, gap_end=end)
        source = SyntheticSession([])
        with pytest.raises(ValueError, match='gap bounds'):
            Policy2Worker(tmp_path, source, provider=provider).step('enwiki', now_us=end + 1_000_000)
        assert source.requests == []
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        assert store.db.execute('SELECT gap_start FROM fixture_source').fetchone() == (start - 1,)


def test_fixture_provider_rejects_stage_outside_pinned_directory(tmp_path, monkeypatch):
    from ingestion.collector.app.history_bridge import Bridge
    from ingestion.collector.app.history_continuity_v2_worker import _datetime

    start, end = 1_000_000_000_000_000, 1_000_000_060_000_000
    now_us = end + 1_000_000
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: _datetime(now_us))
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=start - 1_000_000, tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: now_us)
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
        claim = provider.claim('enwiki', now_us)
        assert provider.prepare_stage(claim) == 'new'
        wrong_dir = tmp_path / 'other'
        wrong_dir.mkdir()
        wrong = wrong_dir / ('policy2-' + claim.attempt + '.sqlite')
        with Bridge(wrong, 'enwiki', _datetime(start), _datetime(end),
                    SyntheticSession([{'query': {'recentchanges': []}}]), track_conflicts=True) as bridge:
            assert bridge.step()
        with pytest.raises(ValueError, match='stage'):
            provider.commit(claim, wrong)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)


def test_fixture_provider_rechecks_retention_during_pagination(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_v2_worker import _datetime

    start, end = 1_000_000_000_000_000, 1_000_000_060_000_000
    now = [start + 29 * 86400 * 1_000_000 - 1]
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: _datetime(now[0]))
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=start - 1_000_000, tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: now[0])
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
        source = SyntheticSession([{'query': {'recentchanges': []},
                                    'continue': {'continue': '-||', 'rccontinue': 'saved'}}])
        worker = Policy2Worker(tmp_path, source, provider=provider)
        assert worker.step('enwiki', now_us=now[0]) == 'pending'
        now[0] += 2
        with pytest.raises(ValueError, match='retention'):
            worker.step('enwiki', now_us=now[0])
        assert len(source.requests) == 1 and store.db.execute('SELECT tx FROM state').fetchone() == (start,)


def test_fixture_provider_rechecks_retention_during_commit(tmp_path, monkeypatch):
    from ingestion.collector.app.history_continuity_v2_worker import _datetime

    start, end = 1_000_000_000_000_000, 1_000_000_060_000_000
    now = [start + 29 * 86400 * 1_000_000 - 1]
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: _datetime(now[0]))
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=start - 1_000_000, tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: now[0])
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
        class AgingSource(SyntheticSession):
            def get(self, url, **kwargs):
                now[0] += 2
                return super().get(url, **kwargs)
        source = AgingSource([{'query': {'recentchanges': []}}])
        with pytest.raises(ValueError, match='retention'):
            Policy2Worker(tmp_path, source, provider=provider).step('enwiki', now_us=now[0])
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        assert store.db.execute('SELECT count(*) FROM fixture_receipt').fetchone() == (0,)


def test_fake_stage_without_composite_key_is_rejected(tmp_path):
    from ingestion.collector.app.history_bridge import _iso
    from ingestion.collector.app.history_continuity_v2_worker import _datetime

    start, end = 1_000_000_000_000_000, 1_000_000_060_000_000
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=start - 1_000_000, tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: end + 1_000_000)
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
        claim = provider.claim('enwiki', end + 1_000_000)
        provider.prepare_stage(claim)
        stage = tmp_path / ('policy2-' + claim.attempt + '.sqlite')
        with sqlite3.connect(stage) as db:
            db.executescript('CREATE TABLE run(id INTEGER PRIMARY KEY,wiki,start,end,cursor,complete,missing);'
                             'CREATE TABLE revisions(wiki,revision_id,event_time,event_type);'
                             'CREATE TABLE bridge_conflict(id INTEGER PRIMARY KEY);')
            db.execute('INSERT INTO run VALUES(1,?,?,?,?,1,0)', ('enwiki', _iso(_datetime(start)),
                                                                  _iso(_datetime(end)), None))
            db.executemany('INSERT INTO revisions VALUES(?,?,?,?)', [
                ('enwiki', 1, _iso(_datetime(start + 1)), 'edit'),
                ('enwiki', 1, _iso(_datetime(start + 2)), 'edit')])
        with pytest.raises(ValueError, match='schema'):
            provider.commit(claim, stage)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
def test_fixture_multi_chunk_repairs_have_distinct_durable_attempts(tmp_path, monkeypatch, wiki):
    from ingestion.collector.app.history_continuity_v2_worker import _datetime

    start = 1_000_000_000_123_456
    end = start + 650_000_000
    now_us = end + 1_000_000
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: _datetime(now_us))
    path = tmp_path / 'canonical.sqlite'
    with Policy2Store.create(path, wiki=wiki, scope=start - 1_000_000, tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: now_us)
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
        source = SyntheticSession([{'query': {'recentchanges': []}} for _ in range(3)])
        worker = Policy2Worker(tmp_path, source, provider=provider)
        for expected in (start + 300_000_000, start + 600_000_000, end):
            assert worker.step(wiki, now_us=now_us) == 'repaired'
            assert store.db.execute('SELECT tx FROM state').fetchone() == (expected,)
        receipts = store.db.execute('SELECT attempt,start,end FROM fixture_receipt ORDER BY start').fetchall()
        assert len({row[0] for row in receipts}) == 3
        assert [(row[1], row[2]) for row in receipts] == [
            (start, start + 300_000_000), (start + 300_000_000, start + 600_000_000),
            (start + 600_000_000, end)]
        assert len(source.requests) == 3


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
def test_fixture_restart_after_commit_does_not_refetch(tmp_path, monkeypatch, wiki):
    from ingestion.collector.app.history_continuity_v2_worker import _datetime

    start, end = 1_000_000_000_123_456, 1_000_000_060_123_456
    now_us = end + 1_000_000
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: _datetime(now_us))
    path = tmp_path / 'canonical.sqlite'
    with Policy2Store.create(path, wiki=wiki, scope=start - 1_000_000, tx=start) as store:
        provider = FixtureProvider(store, fixture=True, clock=lambda: now_us)
        provider.set_observation(epoch=4, source='app_stop', kafka='caught_up', gap_start=start, gap_end=end)
        commit = provider.commit
        def fail_after_commit(*args):
            commit(*args)
            raise RuntimeError('synthetic process failure after commit')
        monkeypatch.setattr(provider, 'commit', fail_after_commit)
        source = SyntheticSession([{'query': {'recentchanges': []}}])
        with pytest.raises(RuntimeError, match='after commit'):
            Policy2Worker(tmp_path, source, provider=provider).step(wiki, now_us=now_us)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)
        assert store.db.execute('SELECT count(*) FROM fixture_receipt').fetchone() == (1,)
    with Policy2Store.open(path) as store:
        retry = SyntheticSession([])
        provider = FixtureProvider(store, fixture=True, clock=lambda: now_us)
        assert Policy2Worker(tmp_path, retry, provider=provider).step(wiki, now_us=now_us) == 'unknown'
        assert retry.requests == []
        assert store.db.execute('SELECT count(*) FROM fixture_receipt').fetchone() == (1,)


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
@pytest.mark.parametrize('moment', ['before_commit', 'after_commit'])
def test_fixture_real_process_death_around_commit_preserves_state(tmp_path, monkeypatch, wiki, moment):
    from ingestion.collector.app.history_continuity_v2_worker import _datetime

    start, end = 1_000_000_000_123_456, 1_000_000_060_123_456
    now_us = end + 1_000_000
    path = tmp_path / 'canonical.sqlite'
    with Policy2Store.create(path, wiki=wiki, scope=start - 1_000_000, tx=start) as store:
        store.initialize_offset('raw', 0, 5)
        provider = FixtureProvider(store, fixture=True, clock=lambda: now_us)
        provider.set_observation(epoch=4, source='sse_gap', kafka='caught_up', gap_start=start, gap_end=end)
    script = r'''
import os, sys
from pathlib import Path
from ingestion.collector.app import history_bridge
from ingestion.collector.app.history_continuity_v2_fixture_provider import FixtureProvider
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
from ingestion.collector.app.history_continuity_v2_worker import Policy2Worker, _datetime
from ingestion.collector.tests.test_history_bridge_integrated_lab import SyntheticSession
path, directory, wiki, moment, now_text = sys.argv[1:]
now = int(now_text)
history_bridge.utc_now = lambda: _datetime(now)
with Policy2Store.open(path) as store:
    provider = FixtureProvider(store, fixture=True, clock=lambda: now)
    if moment == 'before_commit':
        def trace(sql):
            if sql.startswith('INSERT INTO fixture_receipt'):
                os._exit(80)
        store.db.set_trace_callback(trace)
    else:
        commit = provider.commit
        def after(*args):
            commit(*args)
            os._exit(81)
        provider.commit = after
    event = {'type': 'edit', 'revid': 123, 'timestamp': _datetime(now - 60_000_000).isoformat()}
    Policy2Worker(Path(directory), SyntheticSession([{'query': {'recentchanges': [event]}}]),
                  provider=provider).step(wiki, now_us=now)
'''
    proc = subprocess.run([sys.executable, '-c', script, str(path), str(tmp_path), wiki, moment, str(now_us)],
                          capture_output=True, timeout=20, check=False)
    assert proc.returncode == (80 if moment == 'before_commit' else 81), proc.stderr.decode(errors='replace')
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: _datetime(now_us))
    with Policy2Store.open(path) as store:
        assert store.db.execute('SELECT next_offset FROM offsets WHERE topic=? AND partition=0', ('raw',)).fetchone() == (5,)
        provider = FixtureProvider(store, fixture=True, clock=lambda: now_us)
        source = SyntheticSession([])
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (0,)
        if moment == 'before_commit':
            assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
            assert store.db.execute('SELECT gap_start,gap_end FROM fixture_source').fetchone() == (start, end)
            assert store.db.execute('SELECT count(*) FROM fixture_receipt').fetchone() == (0,)
            assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (0,)
            assert store.db.execute('SELECT coalesce(sum(count),0) FROM minutes').fetchone() == (0,)
            assert Policy2Worker(tmp_path, source, provider=provider).step(wiki, now_us=now_us) == 'repaired'
        else:
            assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)
            assert store.db.execute('SELECT gap_start,gap_end FROM fixture_source').fetchone() == (None, None)
            assert store.db.execute('SELECT count(*) FROM fixture_receipt').fetchone() == (1,)
            assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
            assert store.db.execute('SELECT coalesce(sum(count),0) FROM minutes').fetchone() == (1,)
            assert Policy2Worker(tmp_path, source, provider=provider).step(wiki, now_us=now_us) == 'unknown'
        assert source.requests == []
        assert store.db.execute('SELECT count(*) FROM fixture_receipt').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
        assert store.db.execute('SELECT coalesce(sum(count),0) FROM minutes').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (0,)
        assert store.db.execute('SELECT next_offset FROM offsets WHERE topic=? AND partition=0', ('raw',)).fetchone() == (5,)


def test_dispatch_worker_reserves_before_fetch_and_commits_without_http_lock(tmp_path):
    from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
    from ingestion.collector.app.history_continuity_v2_worker import PageAdapter
    from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter, seed

    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: 305)
        seed(gate)
        calls = []
        class Source(PageAdapter):
            def fetch(self, wiki, start, end, cursor):
                assert not store.db.in_transaction
                assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
                calls.append((wiki, start, end, cursor))
                return ([{'wiki': wiki, 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}], None)
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=Source(), clock=lambda: 305)
        assert worker.step('enwiki', now_us=300) == 'repaired'
        assert calls == [('enwiki', 200, 260, '')]
        assert store.db.execute('SELECT tx FROM state').fetchone() == (260,)
        assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (1,)


def test_dispatch_worker_missing_source_or_backlog_never_fetches(tmp_path):
    from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
    from ingestion.collector.app.history_continuity_v2_worker import PageAdapter
    from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter, seed

    class Source(PageAdapter):
        def fetch(self, *args):
            pytest.fail('source must not be called')
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: 305)
        seed(gate)
        assert Policy2Worker(tmp_path, None, gate=gate).step('enwiki', now_us=300) == 'unknown'
        store.db.execute("UPDATE dispatch_source SET kafka='backlog'")
        with pytest.raises(ValueError):
            Policy2Worker(tmp_path, None, gate=gate, page_adapter=Source(), clock=lambda: 301).step('enwiki', now_us=300)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (0,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_dispatch_worker_source_timeout_keeps_flight_and_blocks_retry(tmp_path):
    from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
    from ingestion.collector.app.history_continuity_v2_worker import PageAdapter
    from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter, seed

    class TimeoutSource(PageAdapter):
        def fetch(self, *args):
            raise TimeoutError('synthetic timeout')
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: 305)
        seed(gate)
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=TimeoutSource(), clock=lambda: 301)
        with pytest.raises(TimeoutError):
            worker.step('enwiki', now_us=300)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        with pytest.raises(ValueError, match='flight'):
            worker.step('enwiki', now_us=302)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_dispatch_worker_epoch_change_during_fetch_keeps_fence(tmp_path):
    from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
    from ingestion.collector.app.history_continuity_v2_store import PendingDispatch
    from ingestion.collector.app.history_continuity_v2_worker import PageAdapter
    from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter, seed

    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: 305)
        seed(gate)
        class ChangedEpoch(PageAdapter):
            def fetch(self, *args):
                store.db.execute('UPDATE dispatch_source SET epoch=4')
                return [], None
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=ChangedEpoch(), clock=lambda: 305)
        with pytest.raises(ValueError, match='stale'):
            worker.step('enwiki', now_us=300)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        with pytest.raises(PendingDispatch):
            store.read_observed(200, 260)


def test_dispatch_worker_lease_expired_after_reservation_never_fetches(tmp_path):
    from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
    from ingestion.collector.app.history_continuity_v2_worker import PageAdapter
    from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter, seed

    class Source(PageAdapter):
        def fetch(self, *args):
            pytest.fail('expired request must not be sent')
    ticks = iter([301, 301, 1001])
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: next(ticks))
        seed(gate)
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=Source(), clock=lambda: 301)
        with pytest.raises(ValueError, match='stale'):
            worker.step('enwiki', now_us=300)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_dispatch_worker_epoch_changed_after_reservation_never_fetches(tmp_path):
    from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
    from ingestion.collector.app.history_continuity_v2_worker import PageAdapter
    from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter, seed

    class Source(PageAdapter):
        def fetch(self, *args):
            pytest.fail('stale request must not be sent')
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: 305)
        seed(gate)
        original = gate.begin_page
        def begin_and_change(*args, **kwargs):
            token = original(*args, **kwargs)
            store.db.execute('UPDATE dispatch_source SET epoch=4')
            return token
        gate.begin_page = begin_and_change
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=Source(), clock=lambda: 305)
        with pytest.raises(ValueError, match='stale'):
            worker.step('enwiki', now_us=300)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_dispatch_worker_slow_validation_never_fetches_after_lease(tmp_path):
    from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
    from ingestion.collector.app.history_continuity_v2_worker import PageAdapter
    from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter, seed

    class Source(PageAdapter):
        def fetch(self, *args):
            pytest.fail('expired request must not be sent')
    ticks = iter([301, 301, 301, 1001])
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: next(ticks))
        seed(gate)
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=Source(), clock=lambda: 301)
        with pytest.raises(ValueError, match='stale'):
            worker.step('enwiki', now_us=300)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)


def test_dispatch_worker_pagination_reuses_job_and_commits_after_final_page(tmp_path):
    from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
    from ingestion.collector.app.history_continuity_v2_worker import PageAdapter
    from ingestion.collector.tests.test_history_continuity_v2_dispatch import Adapter, seed

    class Pages(PageAdapter):
        def fetch(self, wiki, start, end, cursor):
            return ([{'wiki': wiki, 'revision_id': 9, 'event_time': 210, 'event_type': 'edit'}],
                    'next' if cursor == '' else None)
    with Policy2Store.create(tmp_path / 'canonical.sqlite', wiki='enwiki', scope=100, tx=200) as store:
        gate = DispatchGate.install(store, adapter=Adapter(), clock=lambda: 305)
        seed(gate)
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=Pages(), clock=lambda: 305)
        assert worker.step('enwiki', now_us=300) == 'pending'
        assert store.db.execute('SELECT tx FROM state').fetchone() == (200,)
        assert worker.step('enwiki', now_us=300) == 'repaired'
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_pages').fetchone() == (2,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (260,)
