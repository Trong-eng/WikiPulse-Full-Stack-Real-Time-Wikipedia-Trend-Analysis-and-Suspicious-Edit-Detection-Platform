"""Real worker/gate over temporary SQLite; adapters are synthetic boundaries only."""
import sqlite3
import subprocess
import sys

import pytest

from ingestion.collector.app.history_continuity_v2_dispatch import (
    CompletionEvidence,
    DispatchGate,
    Evidence,
    EvidenceAdapter,
    PageEvidence,
    page_digest,
)
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
from ingestion.collector.app.history_continuity_v2_worker import PageAdapter, Policy2Worker


class SyntheticEvidence(EvidenceAdapter):
    def __init__(self, store):
        self.store = store
    def snapshot(self, wiki):
        row = self.store.db.execute('SELECT wiki,source,epoch,gap_start,gap_end,proof,cause,kafka,retention_start '
                                    'FROM dispatch_source WHERE id=1').fetchone()
        return Evidence(*row) if row else None
    def verify_page(self, wiki, token, cursor, next_cursor, rows):
        return PageEvidence(wiki, token, cursor, next_cursor, page_digest(rows))
    def verify_completion(self, wiki, attempt, digest):
        return CompletionEvidence(wiki, attempt, digest)


class SyntheticPages(PageAdapter):
    def __init__(self):
        self.calls = []
    def fetch(self, wiki, start, end, cursor):
        self.calls.append((wiki, start, end, cursor))
        return ([{'wiki': wiki, 'revision_id': len(self.calls), 'event_time': start + 1, 'event_type': 'edit'}], None)


def test_page_id_is_attested_and_enriches_existing_revision_once(tmp_path):
    start, end, now = 100_000_000, 160_000_000, 161_000_000
    class Source(PageAdapter):
        def fetch(self, wiki, start, end, cursor):
            return ([{'wiki': wiki, 'revision_id': 1, 'event_time': start + 1,
                      'event_type': 'edit', 'page_id': 42}], None)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=start) as store:
        store.db.execute("INSERT INTO revisions VALUES(1,?,NULL,'edit')", (start + 1,))
        store.db.execute('INSERT INTO minutes VALUES(?,1)', ((start + 1) // 60_000_000 * 60_000_000,))
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now, page_ids=True)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         ('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1))
        assert Policy2Worker(tmp_path, None, gate=gate, page_adapter=Source(),
                             clock=lambda: now).step('enwiki', now_us=now) == 'repaired'
        assert store.db.execute('SELECT page_id FROM revisions').fetchone() == (42,)
        assert store.db.execute('SELECT sum(count) FROM minutes').fetchone() == (1,)
        assert store.db.execute('SELECT page_id FROM dispatch_page_rows').fetchone() == (42,)


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
def test_page_id_schema_can_process_matching_kafka_and_rc(tmp_path, wiki):
    from ingestion.collector.app.history_continuity_v2_kafka import Policy2KafkaWriter
    from ingestion.collector.app.history_continuity_v2_store import Conflict, PendingDispatch
    from ingestion.collector.tests.test_history_continuity_v2_kafka import Identity

    start, end, now = 100_000_000, 160_000_000, 161_000_000
    class Source(PageAdapter):
        def fetch(self, wiki, start, end, cursor):
            return ([{'wiki': wiki, 'revision_id': 1, 'event_time': start + 1,
                      'event_type': 'edit', 'page_id': 42}], None)
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki=wiki, scope=1, tx=start) as store:
        store.initialize_offset('raw', 0, 10)
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now, page_ids=True)
        writer = Policy2KafkaWriter.install(store, identity_adapter=Identity())
        writer.apply_kafka([{'wiki': wiki, 'revision_id': 1, 'event_time': start + 1,
                             'event_type': 'edit', 'page_id': 42}],
                           topic='raw', partition=0, start_offset=10, end_offset=11)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         (wiki, 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1))
        assert Policy2Worker(tmp_path, None, gate=gate, page_adapter=Source(),
                             clock=lambda: now).step(wiki, now_us=now) == 'repaired'
        assert store.db.execute('SELECT count(*),sum(page_id) FROM revisions').fetchone() == (1, 42)
        assert store.db.execute('SELECT sum(count) FROM minutes').fetchone() == (1,)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)
        with pytest.raises(Conflict):
            writer.apply_kafka([{'wiki': wiki, 'revision_id': 1, 'event_time': start + 1,
                                 'event_type': 'edit', 'page_id': 43}],
                               topic='raw', partition=0, start_offset=11, end_offset=12)
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)
        with pytest.raises((Conflict, PendingDispatch)):
            store.read_observed(start, end)
    with Policy2Store.open(tmp_path / 'store.sqlite') as store:
        assert store.db.execute('PRAGMA user_version').fetchone() == (14,)
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)


@pytest.mark.parametrize('location', ['page', 'canonical'])
def test_page_id_conflict_survives_restart_without_advancing(tmp_path, location):
    from ingestion.collector.app.history_continuity_v2_store import Conflict, PendingDispatch

    start, end, now = 100_000_000, 160_000_000, 161_000_000
    path = tmp_path / 'store.sqlite'
    class Source(PageAdapter):
        def fetch(self, wiki, start, end, cursor):
            row = {'wiki': wiki, 'revision_id': 1, 'event_time': start + 1,
                   'event_type': 'edit', 'page_id': 42}
            return ([row, dict(row, page_id=43)] if location == 'page' else [row], None)
    with Policy2Store.create(path, wiki='enwiki', scope=1, tx=start) as store:
        if location == 'canonical':
            store.db.execute("INSERT INTO revisions VALUES(1,?,43,'edit')", (start + 1,))
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now, page_ids=True)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         ('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1))
        with pytest.raises(Conflict):
            Policy2Worker(tmp_path, None, gate=gate, page_adapter=Source(), clock=lambda: now).step(
                'enwiki', now_us=now)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)
    with Policy2Store.open(path) as store:
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)
        with pytest.raises((PendingDispatch, Conflict)):
            store.read_observed(start, end)


@pytest.mark.parametrize('tamper', [False, True])
def test_page_ids_multi_page_null_enrichment_and_receipt_validation(tmp_path, tamper):
    start, end, now = 100_000_000, 160_000_000, 161_000_000
    class Source(PageAdapter):
        def fetch(self, wiki, start, end, cursor):
            row = {'wiki': wiki, 'revision_id': 1, 'event_time': start + 1, 'event_type': 'edit'}
            if cursor:
                row['page_id'] = 42
                return [row], None
            return [row], 'next'
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki='enwiki', scope=1, tx=start) as store:
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now, page_ids=True)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         ('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1))
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=Source(), clock=lambda: now)
        assert worker.step('enwiki', now_us=now) == 'pending'
    with Policy2Store.open(path) as store:
        gate = DispatchGate.open(store, adapter=SyntheticEvidence(store), clock=lambda: now)
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=Source(), clock=lambda: now)
        if tamper:
            store.db.execute('UPDATE dispatch_page_rows SET page_id=44')
            with pytest.raises(ValueError, match='digest'):
                worker.step('enwiki', now_us=now)
            assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
            return
        assert worker.step('enwiki', now_us=now) == 'repaired'
        assert store.db.execute('SELECT page_id FROM revisions').fetchone() == (42,)
        assert store.db.execute('SELECT sum(count) FROM minutes').fetchone() == (1,)
        assert store.db.execute('SELECT page_id FROM dispatch_page_rows ORDER BY input_cursor').fetchall() == [
            (None,), (42,)]


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
def test_external_observation_three_chunks_survives_restart(tmp_path, wiki):
    from dataclasses import replace

    start = 1_000_000_000_123_456
    end, now = start + 650_000_000, start + 651_000_000
    path = tmp_path / 'store.sqlite'
    class ExternalEvidence(EvidenceAdapter):
        def __init__(self):
            self.observation = Evidence(wiki, 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', start - 1)
        def snapshot(self, requested_wiki):
            assert requested_wiki == wiki
            return self.observation
        def verify_page(self, requested_wiki, token, cursor, next_cursor, rows):
            return PageEvidence(requested_wiki, token, cursor, next_cursor, page_digest(rows))
        def verify_completion(self, requested_wiki, attempt, digest):
            return CompletionEvidence(requested_wiki, attempt, digest)

    evidence = ExternalEvidence()
    source = SyntheticPages()
    with Policy2Store.create(path, wiki=wiki, scope=start - 1_000_000, tx=start) as store:
        gate = DispatchGate.install(store, adapter=evidence, clock=lambda: now)
        assert gate.accept_gap(wiki, now=now) == 'accepted'
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now)
        assert worker.step(wiki, now_us=now) == 'repaired'
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start + 300_000_000,)
        assert store.db.execute('SELECT gap_start,gap_end FROM dispatch_source').fetchone() == (
            start + 300_000_000, end)
        evidence.observation = replace(evidence.observation, gap_start=start + 300_000_000)
    with Policy2Store.open(path) as store:
        gate = DispatchGate.open(store, adapter=evidence, clock=lambda: now)
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now)
        assert worker.step(wiki, now_us=now) == 'repaired'
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start + 600_000_000,)
        assert store.db.execute('SELECT gap_start,gap_end FROM dispatch_source').fetchone() == (
            start + 600_000_000, end)
        evidence.observation = replace(evidence.observation, gap_start=start + 600_000_000)
        assert worker.step(wiki, now_us=now) == 'repaired'
        assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)
        assert store.db.execute('SELECT count(*) FROM dispatch_source').fetchone() == (0,)
        assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (3,)
    assert [(call[1], call[2]) for call in source.calls] == [
        (start, start + 300_000_000), (start + 300_000_000, start + 600_000_000),
        (start + 600_000_000, end)]


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
def test_accept_gap_uses_external_observation_and_worker_without_sql_seeding(tmp_path, wiki):
    from dataclasses import replace

    start, end, now = 100_000_000, 160_000_000, 161_000_000
    class ExternalEvidence(SyntheticEvidence):
        observation = Evidence(wiki, 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'unknown', 1)
        def snapshot(self, wiki):
            return self.observation

    with Policy2Store.create(tmp_path / 'store.sqlite', wiki=wiki, scope=1, tx=start) as store:
        adapter = ExternalEvidence(store)
        gate = DispatchGate.install(store, adapter=adapter, clock=lambda: now)
        assert gate.accept_gap(wiki, now=now) == 'accepted'
        assert store.db.execute('SELECT count(*) FROM dispatch_source').fetchone() == (1,)
        source = SyntheticPages()
        assert Policy2Worker(tmp_path, None, gate=gate, page_adapter=source,
                             clock=lambda: now).step(wiki, now_us=now) == 'unknown'
        assert source.calls == []
        adapter.observation = replace(adapter.observation, kafka='caught_up')
        assert gate.accept_gap(wiki, now=now) == 'updated'
        assert Policy2Worker(tmp_path, None, gate=gate, page_adapter=source,
                             clock=lambda: now).step(wiki, now_us=now) == 'repaired'
        assert source.calls == [(wiki, start, end, '')]
        assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)


@pytest.mark.parametrize('kafka', ['backlog', 'unknown'])
def test_confirmed_gap_survives_reopen_while_kafka_not_ready(tmp_path, kafka):
    from dataclasses import replace

    from ingestion.collector.app.history_continuity_v2_store import PendingDispatch

    start, end, now = 100_000_000, 160_000_000, 161_000_000
    path = tmp_path / 'store.sqlite'
    class ExternalEvidence(SyntheticEvidence):
        observation = Evidence('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', kafka, 1)
        def snapshot(self, wiki):
            return self.observation
    with Policy2Store.create(path, wiki='enwiki', scope=1, tx=start) as store:
        adapter = ExternalEvidence(store)
        gate = DispatchGate.install(store, adapter=adapter, clock=lambda: now)
        assert gate.accept_gap('enwiki', now=now) == 'accepted'
        with pytest.raises(PendingDispatch):
            store.read_observed(start, end)
    with Policy2Store.open(path) as store:
        adapter = ExternalEvidence(store)
        gate = DispatchGate.open(store, adapter=adapter, clock=lambda: now)
        source = SyntheticPages()
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now)
        assert worker.step('enwiki', now_us=now) == ('wait' if kafka == 'backlog' else 'unknown')
        assert source.calls == []
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        adapter.observation = replace(adapter.observation, kafka='caught_up')
        assert gate.accept_gap('enwiki', now=now) == 'updated'
        assert worker.step('enwiki', now_us=now) == 'repaired'
        assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)


def test_existing_job_resumes_after_kafka_progress_and_fresh_observation(tmp_path):
    from dataclasses import replace

    from ingestion.collector.app.history_continuity_v2_kafka import Policy2KafkaWriter
    from ingestion.collector.tests.test_history_continuity_v2_kafka import Identity

    start, end, now = 100_000_000, 160_000_000, 161_000_000
    class ExternalEvidence(SyntheticEvidence):
        observation = Evidence('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1)
        def snapshot(self, wiki):
            return self.observation
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=start) as store:
        store.initialize_offset('raw', 0, 10)
        adapter = ExternalEvidence(store)
        gate = DispatchGate.install(store, adapter=adapter, clock=lambda: now)
        writer = Policy2KafkaWriter.install(store, identity_adapter=Identity())
        assert gate.accept_gap('enwiki', now=now) == 'accepted'
        attempt = gate.plan_gap('enwiki', now=now)
        writer.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=11)
        adapter.observation = replace(adapter.observation, kafka='unknown')
        source = SyntheticPages()
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now)
        assert worker.step('enwiki', now_us=now) == 'unknown'
        assert source.calls == []
        adapter.observation = replace(adapter.observation, kafka='caught_up')
        assert gate.accept_gap('enwiki', now=now) == 'updated'
        assert store.db.execute('SELECT attempt FROM dispatch_job').fetchone() == (attempt,)
        assert worker.step('enwiki', now_us=now) == 'repaired'
        assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)


@pytest.mark.parametrize('change', ['job', 'epoch', 'flight'])
def test_job_refresh_refuses_stale_observation_or_active_flight(tmp_path, change):
    from dataclasses import replace

    start, end, now = 100_000_000, 160_000_000, 161_000_000
    class ExternalEvidence(SyntheticEvidence):
        observation = Evidence('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1)
        mutate = False
        def snapshot(self, wiki):
            if self.mutate:
                self.store.db.execute("UPDATE dispatch_job SET cursor='changed'")
            return self.observation
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=start) as store:
        adapter = ExternalEvidence(store)
        gate = DispatchGate.install(store, adapter=adapter, clock=lambda: now)
        gate.accept_gap('enwiki', now=now)
        gate.plan_gap('enwiki', now=now)
        if change == 'flight':
            gate.begin_page('enwiki', now=now)
        store.db.execute("UPDATE dispatch_source SET kafka='unknown'")
        if change == 'job':
            adapter.mutate = True
        elif change == 'epoch':
            adapter.observation = replace(adapter.observation, epoch=4)
        with pytest.raises(ValueError):
            gate.accept_gap('enwiki', now=now)
        assert store.db.execute('SELECT kafka FROM dispatch_source').fetchone() == ('unknown',)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        assert store.db.execute('SELECT count(*) FROM dispatch_job').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (change == 'flight',)


def test_accept_gap_rejects_stale_observation_and_rolls_back(tmp_path):
    from dataclasses import replace

    start, end, now = 100_000_000, 160_000_000, 161_000_000
    path = tmp_path / 'store.sqlite'
    class ExternalEvidence(SyntheticEvidence):
        observation = Evidence('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1)
        mutate = False
        def snapshot(self, wiki):
            if self.mutate:
                self.store.db.execute('UPDATE state SET generation=generation+1')
            return self.observation

    with Policy2Store.create(path, wiki='enwiki', scope=1, tx=start) as store:
        adapter = ExternalEvidence(store)
        gate = DispatchGate.install(store, adapter=adapter, clock=lambda: now)
        adapter.observation = replace(adapter.observation, gap_start=start - 1)
        with pytest.raises(ValueError):
            gate.accept_gap('enwiki', now=now)
        adapter.observation = replace(adapter.observation, gap_start=start)
        adapter.mutate = True
        with pytest.raises(ValueError):
            gate.accept_gap('enwiki', now=now)
        adapter.mutate = False
        store.db.execute("CREATE TRIGGER fail_generation BEFORE UPDATE ON state "
                         "BEGIN SELECT RAISE(ABORT, 'synthetic'); END")
        with pytest.raises(sqlite3.IntegrityError, match='synthetic'):
            gate.accept_gap('enwiki', now=now)
        assert store.db.execute('SELECT count(*) FROM dispatch_source').fetchone() == (0,)
        store.db.execute('DROP TRIGGER fail_generation')
        assert gate.accept_gap('enwiki', now=now) == 'accepted'
        with pytest.raises(ValueError):
            gate.accept_gap('enwiki', now=now)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
    with Policy2Store.open(path) as store:
        assert store.db.execute('SELECT gap_start,gap_end FROM dispatch_source').fetchone() == (start, end)


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
def test_real_worker_creates_jobs_and_repairs_three_chunks(tmp_path, wiki):
    start = 1_000_000_000_123_456
    end = start + 650_000_000
    now = end + 1_000_000
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki=wiki, scope=start - 1_000_000, tx=start) as store:
        adapter = SyntheticEvidence(store)
        gate = DispatchGate.install(store, adapter=adapter, clock=lambda: now)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         (wiki, 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', start - 1))
        source = SyntheticPages()
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now)
        for tx in (start + 300_000_000, start + 600_000_000, end):
            assert worker.step(wiki, now_us=now) == 'repaired'
            assert store.db.execute('SELECT tx FROM state').fetchone() == (tx,)
        assert [(call[1], call[2]) for call in source.calls] == [
            (start, start + 300_000_000), (start + 300_000_000, start + 600_000_000),
            (start + 600_000_000, end)]
        assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (3,)


@pytest.mark.parametrize('kafka', ['backlog', 'unknown'])
def test_real_worker_never_fetches_when_source_not_caught_up(tmp_path, kafka):
    start, end, now = 100_000_000, 160_000_000, 161_000_000
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=start) as store:
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         ('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', kafka, 1))
        source = SyntheticPages()
        result = Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now).step(
            'enwiki', now_us=now)
        assert result == ('wait' if kafka == 'backlog' else 'unknown')
        assert source.calls == []
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        assert store.db.execute('SELECT count(*) FROM dispatch_job').fetchone() == (0,)


@pytest.mark.parametrize('kafka', ['backlog', 'unknown'])
def test_existing_job_waits_when_kafka_not_caught_up(tmp_path, kafka):
    start, end, now = 100_000_000, 160_000_000, 161_000_000
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=start) as store:
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         ('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1))
        gate.plan_gap('enwiki', now=now)
        store.db.execute('UPDATE dispatch_source SET kafka=?', (kafka,))
        source = SyntheticPages()
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now)
        assert worker.step('enwiki', now_us=now) == ('wait' if kafka == 'backlog' else 'unknown')
        assert source.calls == []
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        assert store.db.execute('SELECT count(*) FROM dispatch_job').fetchone() == (1,)


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
@pytest.mark.parametrize('moment', ['before_commit', 'after_commit'])
@pytest.mark.parametrize('page_ids', [False, True])
def test_real_worker_restart_after_process_exit_at_commit(tmp_path, wiki, moment, page_ids):
    start, end, now = 100_000_000, 160_000_000, 161_000_000
    path = tmp_path / 'store.sqlite'
    with Policy2Store.create(path, wiki=wiki, scope=1, tx=start) as store:
        store.initialize_offset('raw', 0, 5)
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now, page_ids=page_ids)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         (wiki, 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1))
    script = r'''
import os,sys
from ingestion.collector.app.history_continuity_v2_dispatch import DispatchGate
from ingestion.collector.app.history_continuity_v2_store import Policy2Store
from ingestion.collector.app.history_continuity_v2_worker import Policy2Worker
from ingestion.collector.tests.test_history_continuity_v2_integration import SyntheticEvidence, SyntheticPages
class Source(SyntheticPages):
    def fetch(self, *args):
        rows, cursor = super().fetch(*args)
        if sys.argv[4] == 'True':
            for row in rows:
                row['page_id'] = 42
        return rows, cursor
with Policy2Store.open(sys.argv[1]) as store:
    gate = DispatchGate.open(store, adapter=SyntheticEvidence(store), clock=lambda: 161_000_000)
    if sys.argv[3] == 'before_commit':
        def trace(sql):
            if sql.startswith('INSERT INTO dispatch_commits'):
                os._exit(80)
        store.db.set_trace_callback(trace)
    else:
        original = gate.commit_job
        def after(*args, **kwargs):
            original(*args, **kwargs)
            os._exit(81)
        gate.commit_job = after
    Policy2Worker('.', None, gate=gate, page_adapter=Source(), clock=lambda: 161_000_000).step(
        sys.argv[2], now_us=161_000_000)
'''
    proc = subprocess.run([sys.executable, '-c', script, str(path), wiki, moment, str(page_ids)], capture_output=True,
                          timeout=15, check=False)
    assert proc.returncode == (80 if moment == 'before_commit' else 81), proc.stderr.decode(errors='replace')
    with Policy2Store.open(path) as store:
        gate = DispatchGate.open(store, adapter=SyntheticEvidence(store), clock=lambda: now)
        source = SyntheticPages()
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now)
        assert store.db.execute('SELECT next_offset FROM offsets WHERE topic=?', ('raw',)).fetchone() == (5,)
        if moment == 'before_commit':
            assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
            assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (0,)
            assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (0,)
            assert worker.step(wiki, now_us=now) == 'repaired'
        else:
            assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)
            assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
            assert worker.step(wiki, now_us=now) == 'unknown'
        assert source.calls == []
        assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)
        assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (1,)
        assert store.db.execute('SELECT sum(count) FROM minutes').fetchone() == (1,)
        assert store.db.execute('SELECT page_id FROM revisions').fetchone() == (42 if page_ids else None,)
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (0,)


@pytest.mark.parametrize('defect', ['retention', 'gap_before_tx'])
def test_real_worker_refuses_unrecoverable_gap_before_source_io(tmp_path, defect):
    start, end, now = 100_000_000, 160_000_000, 161_000_000
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=start) as store:
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now)
        gap_start = start - 1 if defect == 'gap_before_tx' else start
        earliest = start + 1 if defect == 'retention' else 1
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         ('enwiki', 'c' * 64, 3, gap_start, end, 'a' * 64, 'sse_gap', 'caught_up', earliest))
        source = SyntheticPages()
        with pytest.raises(ValueError):
            Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now).step('enwiki', now_us=now)
        assert source.calls == []
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        assert store.db.execute('SELECT count(*) FROM dispatch_job').fetchone() == (0,)


def test_real_worker_source_epoch_change_during_fetch_keeps_fence(tmp_path):
    from ingestion.collector.app.history_continuity_v2_store import PendingDispatch

    start, end, now = 100_000_000, 160_000_000, 161_000_000
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=start) as store:
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         ('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1))
        class ChangedEpoch(SyntheticPages):
            def fetch(self, wiki, start, end, cursor):
                rows = super().fetch(wiki, start, end, cursor)
                store.db.execute('UPDATE dispatch_source SET epoch=4')
                return rows
        source = ChangedEpoch()
        with pytest.raises(ValueError, match='stale'):
            Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now).step('enwiki', now_us=now)
        assert len(source.calls) == 1
        assert store.db.execute('SELECT count(*) FROM dispatch_flight').fetchone() == (1,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        with pytest.raises(PendingDispatch):
            store.read_observed(start, end)


def test_real_worker_deduplicates_duplicate_revisions_in_page(tmp_path):
    start, end, now = 100_000_000, 160_000_000, 161_000_000
    class DuplicatePage(PageAdapter):
        def fetch(self, wiki, start, end, cursor):
            row = {'wiki': wiki, 'revision_id': 1, 'event_time': start + 1, 'event_type': 'edit'}
            return [row, row.copy()], None
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=start) as store:
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         ('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1))
        assert Policy2Worker(tmp_path, None, gate=gate, page_adapter=DuplicatePage(),
                             clock=lambda: now).step('enwiki', now_us=now) == 'repaired'
        assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
        assert store.db.execute('SELECT sum(count) FROM minutes').fetchone() == (1,)


def test_real_worker_conflict_blocks_without_advancing(tmp_path):
    from ingestion.collector.app.history_continuity_v2_store import Conflict

    start, end, now = 100_000_000, 160_000_000, 161_000_000
    with Policy2Store.create(tmp_path / 'store.sqlite', wiki='enwiki', scope=1, tx=start) as store:
        store.db.execute("INSERT INTO revisions VALUES(1,?,NULL,'edit')", (start + 2,))
        store.db.execute('INSERT INTO minutes VALUES(?,1)', ((start + 2) // 60_000_000 * 60_000_000,))
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now)
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         ('enwiki', 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', 1))
        source = SyntheticPages()
        with pytest.raises(Conflict):
            Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now).step('enwiki', now_us=now)
        assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)
        assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (0,)
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
def test_schema12_worker_waits_for_kafka_then_repairs_across_restart(tmp_path, wiki):
    """All source proofs in this test are synthetic; no LIVE source is involved."""
    from types import SimpleNamespace

    from ingestion.collector.app.history_continuity_v2_kafka import (
        Policy2KafkaConsumer,
        Policy2KafkaWriter,
    )
    from ingestion.collector.tests.test_history_continuity_kafka import Consumer, event
    from ingestion.collector.tests.test_history_continuity_v2_kafka import Identity

    start = 1_000_000_000_123_456
    end = start + 650_000_000
    now = end + 1_000_000
    path = tmp_path / 'store.sqlite'
    source = SyntheticPages()
    with Policy2Store.create(path, wiki=wiki, scope=start - 1_000_000, tx=start) as store:
        store.initialize_offset('raw', 0, 10)
        gate = DispatchGate.install(store, adapter=SyntheticEvidence(store), clock=lambda: now)
        writer = Policy2KafkaWriter.install(store, identity_adapter=Identity())
        store.db.execute('INSERT INTO dispatch_source VALUES(1,?,?,?,?,?,?,?,?,?)',
                         (wiki, 'c' * 64, 3, start, end, 'a' * 64, 'sse_gap', 'caught_up', start - 1))
        broker = Consumer()
        other_wiki = 'viwiki' if wiki == 'enwiki' else 'enwiki'
        broker.records = [SimpleNamespace(offset=10, value=event(wiki=other_wiki))]
        kafka = Policy2KafkaConsumer(broker, writer, 'raw', wiki)
        kafka.initialize()
        assert kafka.poll_once(timeout_ms=0) == 1
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now)
        assert worker.step(wiki, now_us=now) == 'unknown'
        assert source.calls == []
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start,)
        # Synthetic boundary simulates fresh evidence; this is not a broker proof.
        store.db.execute("UPDATE dispatch_source SET kafka='caught_up'")
        assert worker.step(wiki, now_us=now) == 'repaired'
        assert store.db.execute('SELECT tx FROM state').fetchone() == (start + 300_000_000,)

    with Policy2Store.open(path) as store:
        gate = DispatchGate.open(store, adapter=SyntheticEvidence(store), clock=lambda: now)
        worker = Policy2Worker(tmp_path, None, gate=gate, page_adapter=source, clock=lambda: now)
        assert worker.step(wiki, now_us=now) == 'repaired'
        assert worker.step(wiki, now_us=now) == 'repaired'
        assert store.db.execute('SELECT tx FROM state').fetchone() == (end,)
        assert store.db.execute('SELECT next_offset FROM offsets').fetchone() == (11,)
        assert store.db.execute('SELECT count(*) FROM dispatch_commits').fetchone() == (3,)
        assert [(call[1], call[2]) for call in source.calls] == [
            (start, start + 300_000_000), (start + 300_000_000, start + 600_000_000),
            (start + 600_000_000, end)]
