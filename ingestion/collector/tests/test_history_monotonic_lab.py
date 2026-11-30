"""Synthetic-only monotonic continuity exercise; no LIVE state or source calls."""
import sqlite3
import subprocess
import sys
from contextlib import closing

import pytest

from ingestion.collector.app.history_monotonic_lab import LabConflict, MonotonicLab


def test_late_revision_does_not_rewind_and_duplicate_is_idempotent():
    with MonotonicLab(tx=100) as lab:
        lab.observe([(1, 90)])
        assert lab.state() == (100, 2, 1)
        lab.observe([(1, 90)])
        assert lab.state() == (100, 2, 1)
        assert lab.minutes() == [(60, 1)]


def test_conflict_durable_and_blocks_reads_without_rewinding():
    with MonotonicLab(tx=100) as lab:
        lab.observe([(1, 90)])
        with pytest.raises(LabConflict):
            lab.observe([(2, 91), (1, 92)])
        assert lab.raw_state() == (100, 3, 1)
        assert lab.conflicts() == [(1, 90, 92)]
        with pytest.raises(LabConflict):
            lab.state()
        with pytest.raises(LabConflict):
            lab.advance(110)


def test_open_gap_blocks_advance_and_repair_commits_atomically():
    with MonotonicLab(tx=100) as lab:
        lab.open_gap(110, 120)
        lab.advance(110)
        with pytest.raises(ValueError):
            lab.advance(121)
        with pytest.raises(ValueError):
            lab.repair(110, 120, [(1, 115)], complete=False)
        assert lab.raw_state() == (110, 3, 0)
        assert lab.gaps() == [(110, 120)]
        lab.repair(110, 120, [(1, 115)], complete=True)
        assert lab.state() == (120, 4, 1)
        assert lab.gaps() == []


def test_injected_error_rolls_back_repair_and_leaves_gap():
    with MonotonicLab(tx=100) as lab:
        lab.open_gap(100, 110)
        lab.db.execute("CREATE TRIGGER fail_delete BEFORE DELETE ON gaps "
                       "BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END")
        with pytest.raises(sqlite3.IntegrityError):
            lab.repair(100, 110, [(1, 105)], complete=True)
        assert lab.raw_state() == (100, 2, 0)
        assert lab.gaps() == [(100, 110)]


def test_process_death_rolls_back_uncommitted_revision_gap_and_tx():
    with MonotonicLab(tx=100) as lab:
        lab.open_gap(100, 110)
        code = '''import os,sqlite3,sys
db=sqlite3.connect(sys.argv[1], isolation_level=None)
db.execute('BEGIN IMMEDIATE')
db.execute('INSERT INTO revisions VALUES(1,105)')
db.execute('DELETE FROM gaps')
db.execute('UPDATE state SET tx=110,generation=generation+1')
os._exit(23)
'''
        result = subprocess.run([sys.executable, '-c', code, str(lab.path)], check=False)
        assert result.returncode == 23
        assert lab.raw_state() == (100, 2, 0)
        assert lab.gaps() == [(100, 110)]


def test_conflict_remains_after_lab_connection_reopens():
    with MonotonicLab(tx=200, scope=100) as lab:
        lab.observe([(1, 150)])
        with pytest.raises(LabConflict):
            lab.observe([(1, 151)])
        lab.reopen()
        assert lab.raw_state() == (200, 3, 1)
        with pytest.raises(LabConflict):
            lab.state()


def test_scope_rejects_revision_before_bootstrap_and_rewind():
    with MonotonicLab(tx=200, scope=100) as lab:
        with pytest.raises(ValueError):
            lab.observe([(1, 99)])
        with pytest.raises(ValueError):
            lab.advance(199)
        assert lab.state() == (200, 1, 0)


def test_lab_refuses_caller_path_without_touching_database(tmp_path):
    path = tmp_path / 'other.sqlite'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE important(value INTEGER)')
    before = path.read_bytes()
    with pytest.raises(TypeError):
        MonotonicLab(tx=100, path=path)
    assert path.read_bytes() == before


def test_conflict_is_recorded_without_separate_post_rollback_step(monkeypatch):
    with MonotonicLab(tx=100) as lab:
        lab.observe([(1, 90)])
        def crash_before_marker(_):
            raise RuntimeError('crash before conflict marker')
        monkeypatch.setattr(lab, '_persist_conflict', crash_before_marker, raising=False)
        with pytest.raises(LabConflict):
            lab.observe([(2, 91), (1, 92)])
        lab.reopen()
        assert lab.conflicts() == [(1, 90, 92)]
        assert lab.raw_state() == (100, 3, 1)


def test_conflict_in_repair_preserves_gap_and_records_marker():
    with MonotonicLab(tx=100) as lab:
        lab.observe([(1, 105)])
        lab.open_gap(100, 110)
        with pytest.raises(LabConflict):
            lab.repair(100, 110, [(2, 106), (1, 107)], complete=True)
        lab.reopen()
        assert lab.conflicts() == [(1, 105, 107)]
        assert lab.raw_state() == (100, 4, 1)
        assert lab.gaps() == [(100, 110)]


def test_state_and_conflict_share_one_read_snapshot(monkeypatch):
    with MonotonicLab(tx=100) as lab:
        lab.db.execute('PRAGMA journal_mode=WAL')
        original_check = lab._check
        def check_then_concurrent_conflict():
            original_check()
            with closing(sqlite3.connect(lab.path)) as writer:
                with writer:
                    writer.execute('INSERT INTO conflicts VALUES(1,90,91)')
                    writer.execute('UPDATE state SET generation=generation+1')
        monkeypatch.setattr(lab, '_check', check_then_concurrent_conflict)
        assert lab.state() == (100, 1, 0)
        monkeypatch.setattr(lab, '_check', original_check)
        with pytest.raises(LabConflict):
            lab.state()
