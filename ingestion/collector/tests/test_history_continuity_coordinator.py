"""Synthetic observations only; no upstream provenance is established."""
import sqlite3
from dataclasses import replace

import pytest

from ingestion.collector.app.history_continuity_coordinator import Coordinator
from ingestion.collector.app.history_continuity_scheduler import Gap, Observation


def observation(kafka):
    return Observation('live', 2, 2, kafka, 1_000, 1_061, None,
                       Gap(1_000, 1_060, 'sse_disconnect'), 0)


def test_backlog_wait_then_gap_reserves_once_and_survives_restart(tmp_path):
    path = tmp_path / 'coordinator.sqlite'
    c = Coordinator(path, verify_observation=lambda _: True)
    assert c.plan(observation('backlog'), expected_generation=0)['action'] == 'wait'
    assert c.db.execute('SELECT count(*) FROM coordinator_attempt').fetchone() == (0,)
    result = c.plan(observation('caught_up'), expected_generation=1)
    assert result['action'] == 'recover_gap' and result['interval'] == (1_000, 1_060)
    c.close()
    c = Coordinator(path, verify_observation=lambda _: True)
    try:
        assert c.plan(observation('caught_up'), expected_generation=2) == {
            'action': 'inflight', 'attempt': result['attempt'], 'dispatch': False}
        assert c.state()[2] == 1_000
    finally:
        c.close()


def test_reserved_attempt_never_authorizes_dispatch_even_on_epoch_or_backlog_change(tmp_path):
    c = Coordinator(tmp_path / 'coordinator.sqlite', verify_observation=lambda _: True)
    try:
        result = c.plan(observation('caught_up'), expected_generation=0)
        assert result['dispatch'] is False
        later = replace(observation('backlog'), source_epoch=3, processed_epoch=3)
        assert c.plan(later, expected_generation=1) == {
            'action': 'inflight', 'attempt': result['attempt'], 'dispatch': False}
        assert c.state()[1] == 2
    finally:
        c.close()


def test_rejects_schema_or_state_tamper_before_planning(tmp_path):
    path = tmp_path / 'coordinator.sqlite'
    c = Coordinator(path, verify_observation=lambda _: True)
    c.plan(observation('backlog'), expected_generation=0)
    c.db.execute('UPDATE coordinator_state SET source_epoch=99')
    c.close()
    with pytest.raises(ValueError, match='state'):
        Coordinator(path, verify_observation=lambda _: True)


def test_unknown_stale_epoch_and_rejected_verifier_never_reserve(tmp_path):
    c = Coordinator(tmp_path / 'coordinator.sqlite', verify_observation=lambda _: True)
    try:
        assert c.plan(observation('unknown'), expected_generation=0)['action'] == 'unknown'
        with pytest.raises(ValueError, match='stale'):
            c.plan(observation('caught_up'), expected_generation=0)
        with pytest.raises(ValueError, match='epoch'):
            c.plan(replace(observation('caught_up'), source_epoch=1, processed_epoch=1),
                   expected_generation=1)
        c.verify_observation = lambda _: False
        with pytest.raises(ValueError, match='authenticated'):
            c.plan(observation('caught_up'), expected_generation=1)
        assert c.db.execute('SELECT count(*) FROM coordinator_attempt').fetchone() == (0,)
        assert c.state()[2] == 1_000
    finally:
        c.close()


def test_attempt_insert_failure_rolls_back_state_and_can_retry(tmp_path):
    c = Coordinator(tmp_path / 'coordinator.sqlite', verify_observation=lambda _: True)
    try:
        c.plan(observation('backlog'), expected_generation=0)
        before = c.state()
        c.db.execute("CREATE TRIGGER synthetic_crash BEFORE INSERT ON coordinator_attempt "
                     "BEGIN SELECT RAISE(ABORT, 'failure'); END")
        with pytest.raises(sqlite3.IntegrityError):
            c.plan(observation('caught_up'), expected_generation=1)
        assert c.state() == before
        assert c.db.execute('SELECT count(*) FROM coordinator_attempt').fetchone() == (0,)
        c.db.execute('DROP TRIGGER synthetic_crash')
        assert c.plan(observation('caught_up'), expected_generation=1)['action'] == 'recover_gap'
    finally:
        c.close()


def test_concurrent_generation_cas_reserves_only_one_attempt(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    path = tmp_path / 'coordinator.sqlite'
    Coordinator(path, verify_observation=lambda _: True).close()
    barrier = Barrier(2)
    def run():
        c = Coordinator(path, verify_observation=lambda _: True)
        try:
            barrier.wait(timeout=3)
            try:
                return c.plan(observation('caught_up'), expected_generation=0)['action']
            except ValueError:
                return 'stale'
        finally:
            c.close()
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(lambda _: run(), range(2))) == ['recover_gap', 'stale']
    with sqlite3.connect(path) as db:
        assert db.execute('SELECT count(*) FROM coordinator_attempt').fetchone() == (1,)
