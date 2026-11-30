"""Pure policy decisions: no real SSE, Kafka, RecentChanges or LIVE state."""
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import replace

import pytest

from ingestion.collector.app.history_continuity_scheduler import Gap, Observation, decide


@pytest.fixture
def live():
    return Observation(source='live', source_epoch=4, processed_epoch=4, kafka='caught_up',
                       tx=100, now=120, confirmed_through=115, gap=None,
                       source_recentchanges_earliest=80)


def test_caught_up_returns_bounded_candidate_without_mutating_tx(live):
    result = decide(live)
    assert (result.action, result.candidate) == ('advance_candidate', 115)
    assert live.tx == 100


@pytest.mark.parametrize('source', ['live', 'sse_disconnected', 'app_stopped', 'unknown'])
def test_backlog_always_waits_without_requesting_recovery(live, source):
    result = decide(replace(live, source=source, kafka='backlog', gap=Gap(100, 110, 'sse_disconnect')))
    assert result.action == 'wait'
    assert result.interval is None


def test_confirmed_closed_sse_gap_recovers_after_reconnect(live):
    result = decide(replace(live, gap=Gap(100, 110, 'sse_disconnect')))
    assert (result.action, result.interval) == ('recover_gap', (100, 110))


def test_app_stop_gap_recovers_only_after_bounded_gap(live):
    assert decide(replace(live, source='app_stopped', gap=Gap(100, None, 'app_stop'))).action == 'wait'
    result = decide(replace(live, gap=Gap(100, 120, 'app_stop')))
    assert (result.action, result.interval) == ('recover_gap', (100, 120))


def test_unknown_and_epoch_mismatch_do_not_request_recentchanges(live):
    assert decide(replace(live, source='unknown', gap=Gap(100, 110, 'sse_disconnect'))).action == 'unknown'
    assert decide(replace(live, processed_epoch=3)).action == 'unknown'
    assert decide(replace(live, kafka='unknown')).action == 'unknown'


def test_gap_ahead_of_frontier_waits_until_other_data_processed(live):
    result = decide(replace(live, gap=Gap(110, 120, 'sse_disconnect')))
    assert (result.action, result.candidate) == ('advance_candidate', 110)


@pytest.mark.parametrize('change', [
    {'source_epoch': True}, {'tx': True}, {'now': 99}, {'confirmed_through': 121},
    {'gap': Gap(90, 110, 'sse_disconnect')}, {'gap': Gap(100, 100, 'app_stop')},
    {'gap': Gap(100, 110, 'kafka_backlog')}, {'source': 'connected'}, {'kafka': 'healthy'},
])
def test_invalid_input_never_produces_action(live, change):
    with pytest.raises(ValueError):
        decide(replace(live, **change))


def test_missing_source_evidence_and_clock_regression_fail_closed(live):
    assert decide(replace(live, source='sse_disconnected', gap=None)).action == 'unknown'
    assert decide(replace(live, confirmed_through=None)).action == 'unknown'
    assert decide(replace(live, confirmed_through=99)).action == 'unknown'


@pytest.mark.parametrize('change', [{'source': []}, {'kafka': {}}, {'gap': Gap(100, 110, [])}])
def test_unhashable_malformed_values_rejected(live, change):
    with pytest.raises(ValueError):
        decide(replace(live, **change))


def test_gap_outside_retention_requires_snapshot(live):
    result = decide(replace(live, gap=Gap(100, 110, 'sse_disconnect'),
                            source_recentchanges_earliest=101))
    assert result.action == 'snapshot_required'
    assert result.interval is None


def test_gap_at_exact_retention_boundary_can_be_recovered(live):
    result = decide(replace(live, gap=Gap(100, 110, 'sse_disconnect'),
                            source_recentchanges_earliest=100))
    assert (result.action, result.interval) == ('recover_gap', (100, 110))


def test_gap_splits_into_maximum_five_minute_half_open_interval(live):
    result = decide(replace(live, now=1000, gap=Gap(100, 900, 'app_stop')))
    assert (result.action, result.interval) == ('recover_gap', (100, 400))


def test_missing_retention_evidence_never_requests_recovery(live):
    result = decide(replace(live, gap=Gap(100, 110, 'app_stop'), source_recentchanges_earliest=None))
    assert result.action == 'unknown'


def test_backlog_still_waits_when_gap_outside_retention(live):
    result = decide(replace(live, kafka='backlog', gap=Gap(100, 110, 'app_stop'),
                            source_recentchanges_earliest=101))
    assert result.action == 'wait'


@pytest.mark.parametrize('earliest', [True, -1, 121, '100'])
def test_invalid_retention_boundary_is_rejected(live, earliest):
    with pytest.raises(ValueError):
        decide(replace(live, source_recentchanges_earliest=earliest))


def test_simulated_gap_is_recovered_in_contiguous_chunks(live, tmp_path):
    """Toy SQLite transaction only; this does not exercise an operational store."""
    path = tmp_path / 'synthetic-chunks.sqlite'
    with closing(sqlite3.connect(path)) as db:
        with db:
            db.execute('CREATE TABLE progress (tx INTEGER NOT NULL, gap_start INTEGER NOT NULL, gap_end INTEGER NOT NULL)')
            db.execute('INSERT INTO progress VALUES (100, 100, 1050)')
        intervals = []
        while True:
            tx, gap_start, gap_end = db.execute('SELECT tx,gap_start,gap_end FROM progress').fetchone()
            assert tx == gap_start
            if tx == gap_end:
                break
            observation = replace(live, tx=tx, now=1100, confirmed_through=1090,
                                  gap=Gap(gap_start, gap_end, 'app_stop'))
            decision = decide(observation)
            assert decision.action == 'recover_gap'
            left, right = decision.interval
            with db:
                changed = db.execute('UPDATE progress SET tx=?,gap_start=? '
                                     'WHERE tx=? AND gap_start=? AND gap_end=?',
                                     (right, right, left, left, gap_end)).rowcount
                assert changed == 1
            intervals.append((left, right))
        assert intervals == [(100, 400), (400, 700), (700, 1000), (1000, 1050)]
        assert db.execute('SELECT tx,gap_start,gap_end FROM progress').fetchone() == (1050, 1050, 1050)


def test_simulated_crash_before_commit_retries_same_chunk(live, tmp_path):
    """Only validates SQLite rollback on this toy table, not operational recovery."""
    path = tmp_path / 'synthetic-crash.sqlite'
    with closing(sqlite3.connect(path)) as db:
        with db:
            db.execute('CREATE TABLE progress (tx INTEGER NOT NULL, gap_start INTEGER NOT NULL, gap_end INTEGER NOT NULL)')
            db.execute('INSERT INTO progress VALUES (100, 100, 1050)')
    code = '''import os,sqlite3,sys
db=sqlite3.connect(sys.argv[1], isolation_level=None)
db.execute('BEGIN IMMEDIATE')
db.execute('UPDATE progress SET tx=400,gap_start=400')
os._exit(23)
'''
    assert subprocess.run([sys.executable, '-c', code, str(path)], check=False).returncode == 23
    with closing(sqlite3.connect(path)) as db:
        tx, gap_start, gap_end = db.execute('SELECT tx,gap_start,gap_end FROM progress').fetchone()
    assert (tx, gap_start, gap_end) == (100, 100, 1050)
    observation = replace(live, tx=tx, now=1100, confirmed_through=1090,
                          gap=Gap(gap_start, gap_end, 'app_stop'))
    assert decide(observation).interval == (100, 400)
    assert decide(replace(observation, kafka='backlog')).action == 'wait'
    assert decide(replace(observation, kafka='unknown')).action == 'unknown'
