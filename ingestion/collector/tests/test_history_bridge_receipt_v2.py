"""Synthetic tests for an isolated bridge logical identity receipt."""

import sqlite3
from datetime import datetime, timezone

import pytest

from ingestion.collector.app.history_bridge import Bridge
from ingestion.collector.app.history_bridge_receipt_v2 import create_receipt, verify_receipt
from ingestion.collector.tests.test_history_bridge import FakeSession


@pytest.fixture
def stage(tmp_path, monkeypatch):
    path = tmp_path / 'bridge.sqlite'
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    end = datetime(2026, 11, 2, tzinfo=timezone.utc)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now',
                        lambda: datetime(2026, 11, 26, tzinfo=timezone.utc))
    session = FakeSession([{'query': {'recentchanges': [
        {'type': 'edit', 'revid': 12, 'pageid': 101, 'timestamp': '2026-11-01T01:00:00Z'},
        {'type': 'new', 'revid': 13, 'timestamp': '2026-11-01T02:00:00Z'},
    ]}}])
    with Bridge(path, 'enwiki', start, end, session, page_ids=True) as bridge:
        assert bridge.step()
    return path


def test_receipt_is_versioned_counted_and_verifiable(stage):
    receipt = create_receipt(stage)
    assert receipt['receipt_version'] == 2
    assert receipt['wiki'] == 'enwiki'
    assert receipt['rows'] == 2
    assert len(receipt['logical_sha256']) == 64
    assert verify_receipt(stage, receipt) is True


@pytest.mark.parametrize('sql', [
    'UPDATE revisions SET page_id=102 WHERE revision_id=12',
    "UPDATE revisions SET event_type='new' WHERE revision_id=12",
    "UPDATE revisions SET event_time='2026-11-01T01:01:00Z' WHERE revision_id=12",
    'UPDATE revisions SET revision_id=14 WHERE revision_id=12',
    "UPDATE run SET start='2026-10-31T00:00:00Z' WHERE id=1",
    'DELETE FROM revisions WHERE revision_id=12',
])
def test_receipt_detects_tampered_rows_and_scope(stage, sql):
    receipt = create_receipt(stage)
    with sqlite3.connect(stage) as db:
        db.execute(sql)
    with pytest.raises(ValueError):
        verify_receipt(stage, receipt)


@pytest.mark.parametrize('sql', [
    'PRAGMA user_version=0', 'PRAGMA user_version=3',
    'UPDATE run SET complete=0', "UPDATE run SET cursor='pending'",
    'UPDATE run SET missing=1', 'INSERT INTO bridge_conflict VALUES(1)',
    "UPDATE revisions SET event_type='log' WHERE revision_id=12",
    'UPDATE revisions SET page_id=0 WHERE revision_id=12',
])
def test_invalid_stage_never_produces_receipt(stage, sql):
    with sqlite3.connect(stage) as db:
        db.execute(sql)
    with pytest.raises(ValueError):
        create_receipt(stage)


def test_legacy_or_caller_mutated_receipt_is_not_authorized(stage):
    receipt = create_receipt(stage)
    for bad in ({'wiki': 'enwiki', 'logical_sha256': receipt['logical_sha256']},
                {**receipt, 'receipt_version': 1}, {**receipt, 'rows': True},
                {**receipt, 'wiki': 'viwiki'}, {**receipt, 'unexpected': 'x'}):
        with pytest.raises(ValueError):
            verify_receipt(stage, bad)


def test_fingerprint_uses_one_consistent_snapshot_even_if_writer_commits(stage, monkeypatch):
    import ingestion.collector.app.history_bridge_receipt_v2 as module

    expected = create_receipt(stage)
    original, updates = module._add, []

    def write_after_first_row(digest, value):
        original(digest, value)
        if isinstance(value, list) and len(value) == 5 and not updates:
            with sqlite3.connect(stage) as writer:
                writer.execute('UPDATE revisions SET page_id=555 WHERE revision_id=13')
            updates.append(True)

    monkeypatch.setattr(module, '_add', write_after_first_row)
    assert create_receipt(stage) == expected
    assert updates == [True]
    monkeypatch.setattr(module, '_add', original)
    with pytest.raises(ValueError, match='mismatch'):
        verify_receipt(stage, expected)
