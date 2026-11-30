"""Index experiment: a private synthetic SQLite copy, never LIVE."""
import hashlib

import pytest

from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_eks_snapshot import snapshot_canonical
from ingestion.collector.app.history_pageid_snapshot_scan import SnapshotScan


@pytest.fixture
def source(tmp_path):
    original, snapshot = tmp_path / 'source.sqlite', tmp_path / 'snapshot.sqlite'
    with ContinuityStore(original) as store:
        store.bootstrap('viwiki', '2026-01-01T00:00:00Z', '2026-01-03T00:00:00Z', [
            {'revision_id': 101, 'event_time': '2026-01-01T23:59:59Z', 'page_id': 9},
            {'revision_id': 102, 'event_time': '2026-01-02T00:00:00Z', 'page_id': None},
            {'revision_id': 103, 'event_time': '2026-01-02T00:00:01Z', 'page_id': 9},
        ])
        report = snapshot_canonical(original, snapshot, wiki='viwiki')
    with SnapshotScan(snapshot, wiki='viwiki', receipt=report['capture_receipt'],
                      receipt_sha256=report['capture_receipt_sha256'], snapshot_sha256=report['sha256']) as scan:
        yield snapshot, scan


def test_initial_index_is_transactional_and_source_unchanged(source):
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    snapshot, scan = source
    before = hashlib.sha256(snapshot.read_bytes()).digest()
    with CopyPageIndex(scan) as index:
        assert index.totals() == [(20454, 1, 1), (20455, 2, 1)]
        assert index.pages() == [(20454, 9, 1), (20455, 9, 1)]
        assert index.store.db.execute('SELECT count(*) FROM copy_index_meta').fetchone() == (1,)
    assert hashlib.sha256(snapshot.read_bytes()).digest() == before


def test_insert_and_page_enrichment_update_index_without_double_count(source):
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        db = index.store.db
        with index.store._transaction():
            db.execute("INSERT INTO revisions VALUES ('viwiki',104,1767312002,NULL,2)")
            db.execute("UPDATE revisions SET page_id=10 WHERE wiki='viwiki' AND revision_id=102")
            db.execute("UPDATE revisions SET page_id=10 WHERE wiki='viwiki' AND revision_id=102")
            db.execute("UPDATE state SET generation=generation+1 WHERE wiki='viwiki'")
        assert index.totals() == [(20454, 1, 1), (20455, 3, 2)]
        assert index.pages() == [(20454, 9, 1), (20455, 9, 1), (20455, 10, 1)]


def test_rollback_preserves_index_and_canonical_copy(source):
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        before = index.totals(), index.pages()
        with pytest.raises(RuntimeError):
            with index.store._transaction():
                index.store.db.execute("UPDATE revisions SET page_id=10 WHERE revision_id=102")
                raise RuntimeError('simulated failure')
        assert (index.totals(), index.pages()) == before
        assert index.store.db.execute('SELECT page_id FROM revisions WHERE revision_id=102').fetchone() == (None,)


def test_normal_worker_metadata_only_commit_updates_index_and_generation(source):
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        store = index.store
        before = store.db.execute("SELECT tx,generation FROM state WHERE wiki='viwiki'").fetchone()
        minutes = store.db.execute('SELECT * FROM minutes ORDER BY minute').fetchall()
        store.begin_reconciliation('viwiki', frontier='2026-01-03T00:00:00Z',
                                   query_start='2026-01-02T00:00:00Z', query_end='2026-01-03T00:05:00Z')
        store.commit_interval('viwiki', '2026-01-03T00:00:00Z', '2026-01-03T00:05:00Z', [
            {'revision_id': 102, 'event_time': '2026-01-02T00:00:00Z', 'page_id': 10},
        ])
        after = store.db.execute("SELECT tx,generation FROM state WHERE wiki='viwiki'").fetchone()
        assert after[0] == before[0] + 300 and after[1] > before[1]
        assert store.db.execute('SELECT * FROM minutes ORDER BY minute').fetchall() == minutes
        assert index.totals() == [(20454, 1, 1), (20455, 2, 2)]
        assert index.pages() == [(20454, 9, 1), (20455, 9, 1), (20455, 10, 1)]


def test_normal_sse_insert_and_duplicate_are_indexed_once(source):
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        row = {'revision_id': 104, 'event_time': '2026-01-03T00:00:01Z', 'page_id': 12}
        index.store.observe('viwiki', [row], 'sse')
        index.store.observe('viwiki', [row], 'sse')
        assert index.totals() == [(20454, 1, 1), (20455, 2, 1), (20456, 1, 1)]
        assert index.pages() == [(20454, 9, 1), (20455, 9, 1), (20456, 12, 1)]
        assert index.store.db.execute("SELECT sum(count) FROM minutes WHERE wiki='viwiki'").fetchone() == (4,)


def test_conflict_does_not_change_index_and_blocks_reader(source):
    from ingestion.collector.app.history_continuity import ContinuityConflict
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        before = index.totals(), index.pages()
        with pytest.raises(ContinuityConflict):
            index.store.observe('viwiki', [
                {'revision_id': 101, 'event_time': '2026-01-01T23:59:59Z', 'page_id': 11},
            ], 'sse')
        assert (index.totals(), index.pages()) == before
        assert index.store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)


def test_page_enrichment_fails_when_day_total_is_missing(source):
    import sqlite3

    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        index.store.db.execute('DELETE FROM copy_day_totals WHERE day=20455')
        index.store.db.commit()
        before = index.pages()
        with pytest.raises(sqlite3.IntegrityError):
            with index.store._transaction():
                index.store.db.execute('UPDATE revisions SET page_id=10 WHERE revision_id=102')
        assert index.pages() == before
        assert index.store.db.execute('SELECT page_id FROM revisions WHERE revision_id=102').fetchone() == (None,)


@pytest.mark.parametrize('sql', [
    "UPDATE revisions SET page_id=11 WHERE revision_id=101",
    "UPDATE revisions SET event_time=event_time+1 WHERE revision_id=101",
    "DELETE FROM revisions WHERE revision_id=101",
    "INSERT INTO revisions VALUES ('enwiki',201,1767312000,1,2)",
    "INSERT INTO revisions VALUES ('viwiki',201,-1,1,2)",
    "INSERT INTO revisions VALUES ('viwiki',201,1767312000,0,2)",
    "INSERT OR REPLACE INTO revisions VALUES ('viwiki',101,1767311999,10,2)",
    "INSERT OR IGNORE INTO revisions VALUES ('viwiki',101,1767311999,9,2)",
    "INSERT INTO revisions VALUES ('viwiki',101,1767311999,9,2) ON CONFLICT DO UPDATE SET sources=2",
])
def test_unsupported_mutations_fail_without_partial_index(source, sql):
    import sqlite3

    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        before = index.totals(), index.pages()
        with pytest.raises(sqlite3.IntegrityError):
            with index.store._transaction():
                index.store.db.execute(sql)
        assert (index.totals(), index.pages()) == before


def test_pre_epoch_scope_is_rejected_instead_of_truncating_day(tmp_path):
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    source, snapshot = tmp_path / 'negative.sqlite', tmp_path / 'snapshot.sqlite'
    with ContinuityStore(source) as store:
        store.bootstrap('viwiki', '1969-12-31T00:00:00Z', '1970-01-02T00:00:00Z', [
            {'revision_id': 1, 'event_time': '1969-12-31T23:59:59Z', 'page_id': 9},
        ])
        report = snapshot_canonical(source, snapshot, wiki='viwiki')
    with SnapshotScan(snapshot, wiki='viwiki', receipt=report['capture_receipt'],
                      receipt_sha256=report['capture_receipt_sha256'], snapshot_sha256=report['sha256']) as scan:
        with pytest.raises(ValueError, match='scope'):
            CopyPageIndex(scan)


def test_mismatched_daily_minutes_are_rejected_even_when_total_matches(tmp_path):
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    source, snapshot = tmp_path / 'source.sqlite', tmp_path / 'snapshot.sqlite'
    with ContinuityStore(source) as store:
        store.bootstrap('viwiki', '2026-01-01T00:00:00Z', '2026-01-03T00:00:00Z', [
            {'revision_id': 1, 'event_time': '2026-01-01T12:00:00Z', 'page_id': 9},
            {'revision_id': 2, 'event_time': '2026-01-02T12:00:00Z', 'page_id': 9},
            {'revision_id': 3, 'event_time': '2026-01-02T12:00:01Z', 'page_id': 9},
        ])
        store.db.execute('UPDATE minutes SET count=count+1 WHERE minute=1767268800')
        store.db.execute('UPDATE minutes SET count=count-1 WHERE minute=1767355200')
        store.db.commit()
        report = snapshot_canonical(source, snapshot, wiki='viwiki')
    with SnapshotScan(snapshot, wiki='viwiki', receipt=report['capture_receipt'],
                      receipt_sha256=report['capture_receipt_sha256'], snapshot_sha256=report['sha256']) as scan:
        with pytest.raises(ValueError, match='minute'):
            CopyPageIndex(scan)


@pytest.mark.parametrize('start,end', [
    ('2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z'),
    ('2026-01-01T23:59:59Z', '2026-01-02T00:00:01Z'),
    ('2026-01-01T00:00:01Z', '2026-01-02T12:00:00Z'),
    ('2026-01-02T00:00:00Z', '2026-01-03T00:00:00Z'),
])
def test_ranking_matches_direct_counts_at_partial_and_full_day_boundaries(source, start, end):
    from ingestion.collector.app.history_continuity import _seconds
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        result = index.query(start, end, '2026-01-04T00:00:00Z', limit=10)
        db = index.store.db
        expected_total, expected_known = db.execute('SELECT count(*),count(page_id) FROM revisions '
            'WHERE wiki=? AND event_time>=? AND event_time<?', ('viwiki', _seconds(start), _seconds(end))).fetchone()
        expected_pages = db.execute('SELECT page_id,count(*) AS n FROM revisions WHERE wiki=? AND event_time>=? '
            'AND event_time<? AND page_id IS NOT NULL GROUP BY page_id ORDER BY n DESC,page_id ASC LIMIT 10',
            ('viwiki', _seconds(start), _seconds(end))).fetchall()
        assert result['observed'] == expected_total
        assert result['indexed'] == expected_known
        assert result['missing'] == expected_total - expected_known
        assert result['data'] == expected_pages
        assert result['generation'] >= 1


def test_ranking_rejects_fence_or_conflict_and_mismatched_index(source):
    from ingestion.collector.app.history_continuity import ContinuityConflict
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        index.store.hold_reconciliation('viwiki')
        with pytest.raises(ContinuityConflict):
            index.query('2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z', '2026-01-04T00:00:00Z', limit=10)
    with CopyPageIndex(scan) as index:
        index.store.db.execute('UPDATE copy_day_pages SET revision_count=revision_count+1 WHERE day=20454')
        index.store.db.commit()
        with pytest.raises(ValueError, match='index'):
            index.query('2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z', '2026-01-04T00:00:00Z', limit=10)


def test_ranking_keeps_one_snapshot_when_writer_updates_page_id(source):
    import sqlite3
    from contextlib import closing

    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        original_read = index.store._read

        def with_concurrent_write(*args):
            value = original_read(*args)
            with closing(sqlite3.connect(index.store.path)) as writer:
                with writer:
                    writer.execute('UPDATE revisions SET page_id=10 WHERE revision_id=102')
                    writer.execute("UPDATE state SET generation=generation+1 WHERE wiki='viwiki'")
            return value

        index.store._read = with_concurrent_write
        result = index.query('2026-01-02T00:00:00Z', '2026-01-03T00:00:00Z', '2026-01-04T00:00:00Z', limit=10)
        assert result['observed'] == 2 and result['indexed'] == 1 and result['missing'] == 1
        assert result['data'] == [(9, 1)]


def test_ranking_ties_limit_and_unobserved_gap(source):
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        index.store.observe('viwiki', [
            {'revision_id': 104, 'event_time': '2026-01-03T00:00:01Z', 'page_id': 12},
            {'revision_id': 105, 'event_time': '2026-01-03T00:00:02Z', 'page_id': 10},
        ], 'sse')
        result = index.query('2026-01-03T00:00:00Z', '2026-01-03T00:02:00Z',
                             '2026-01-04T00:00:00Z', limit=1)
        assert result['observed'] == 2 and result['indexed'] == 2 and result['missing'] == 0
        assert result['data'] == [(10, 1)]
        assert [segment['status'] for segment in result['segments']] == ['data', 'gap']
        for invalid in (0, 101, True):
            with pytest.raises(ValueError, match='limit'):
                index.query('2026-01-03T00:00:00Z', '2026-01-03T00:02:00Z',
                            '2026-01-04T00:00:00Z', limit=invalid)


def test_ranking_frontier_midday_with_full_data_gap_and_exact_edges(tmp_path):
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    original, snapshot = tmp_path / 'source.sqlite', tmp_path / 'snapshot.sqlite'
    with ContinuityStore(original) as store:
        store.bootstrap('viwiki', '2026-01-01T00:00:00Z', '2026-01-02T12:00:00Z', [
            {'revision_id': 1, 'event_time': '2026-01-02T11:59:59Z', 'page_id': 9},
        ])
        store.observe('viwiki', [
            {'revision_id': 2, 'event_time': '2026-01-02T12:00:00Z', 'page_id': 10},
            {'revision_id': 3, 'event_time': '2026-01-02T12:02:00Z', 'page_id': 11},
        ], 'sse')
        report = snapshot_canonical(original, snapshot, wiki='viwiki')
    with SnapshotScan(snapshot, wiki='viwiki', receipt=report['capture_receipt'],
                      receipt_sha256=report['capture_receipt_sha256'], snapshot_sha256=report['sha256']) as scan:
        with CopyPageIndex(scan) as index:
            result = index.query('2026-01-02T11:59:59Z', '2026-01-02T12:02:00Z',
                                 '2026-01-03T00:00:00Z', limit=10)
            assert result['observed'] == 2
            assert result['data'] == [(9, 1), (10, 1)]
            assert [s['status'] for s in result['segments']] == ['full', 'data', 'gap']


def test_ranking_random_boundaries_match_direct_sql(source):
    import random
    from datetime import datetime, timedelta, timezone

    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    rng = random.Random(27)
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with CopyPageIndex(scan) as index:
        for _ in range(100):
            a, b = sorted(rng.sample(range(172801), 2))
            start, end = base + timedelta(seconds=a), base + timedelta(seconds=b)
            result = index.query(start.isoformat(), end.isoformat(), '2026-01-04T00:00:00Z', limit=10)
            params = ('viwiki', start.timestamp(), end.timestamp())
            total, known = index.store.db.execute('SELECT count(*),count(page_id) FROM revisions '
                'WHERE wiki=? AND event_time>=? AND event_time<?', params).fetchone()
            pages = index.store.db.execute('SELECT page_id,count(*) AS n FROM revisions WHERE wiki=? '
                'AND event_time>=? AND event_time<? AND page_id IS NOT NULL '
                'GROUP BY page_id ORDER BY n DESC,page_id ASC LIMIT 10', params).fetchall()
            assert (result['observed'], result['indexed'], result['missing'], result['data']) == (
                total, known, total - known, pages)


def test_ranking_rejects_corrupt_marker(source):
    from ingestion.collector.app.history_pageid_copy_index import CopyPageIndex

    _, scan = source
    with CopyPageIndex(scan) as index:
        index.store.db.execute("UPDATE copy_index_meta SET snapshot_sha256='invalid'")
        index.store.db.commit()
        with pytest.raises(ValueError, match='index'):
            index.query('2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z',
                        '2026-01-04T00:00:00Z', limit=10)
