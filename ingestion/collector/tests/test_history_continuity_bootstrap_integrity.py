import hashlib
import json
import sqlite3
from contextlib import closing

import pytest

from ingestion.collector.app.history_continuity import ContinuityStore


def snapshot_fixture(path):
    with closing(sqlite3.connect(path)) as db:
        db.executescript('CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT);'
                         'CREATE TABLE revisions(wiki,revision_id,event_time,page_id);')
        db.executemany('INSERT INTO metadata VALUES(?,?)', {
            'wiki': 'enwiki', 'partition_bounds': 'nominal', 'source_sha256': 'a' * 64,
            'snapshot': '2026-10', 'start_utc': '2026-10-01T00:00:00Z',
            'end_utc': '2026-11-01T00:00:00Z', 'counts': json.dumps({'inserted': 2}),
        }.items())
        db.executemany('INSERT INTO revisions VALUES(?,?,?,?)', [
            ('enwiki', 1, '2026-10-01T00:00:01Z', 10),
            ('enwiki', 2, '2026-10-02T00:00:01Z', 20),
        ])
        db.commit()
    return path


def receipt_for(path, *, rows=2):
    return {path.stem: {'result': 'PASS', 'manifest': {
        'wiki': 'enwiki', 'source_kind': 'snapshot', 'snapshot': '2026-10',
        'start_utc': '2026-10-01T00:00:00Z', 'end_utc': '2026-11-01T00:00:00Z',
        'source_sha256': 'a' * 64, 'source_index_sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
        'rows': rows,
    }}}


@pytest.mark.parametrize('defect', ['no_receipt', 'wrong_digest', 'truncated', 'wrong_row_count'])
def test_snapshot_bootstrap_rejects_untrusted_or_changed_staging(tmp_path, defect):
    path = snapshot_fixture(tmp_path / 'snapshot.sqlite')
    receipts = receipt_for(path)
    if defect == 'no_receipt':
        receipts = {}
    elif defect == 'wrong_digest':
        receipts[path.stem]['manifest']['source_index_sha256'] = '0' * 64
    elif defect == 'truncated':
        with closing(sqlite3.connect(path)) as db:
            db.execute('DELETE FROM revisions WHERE revision_id=2')
            db.commit()
    elif defect == 'wrong_row_count':
        receipts = receipt_for(path, rows=3)
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        with pytest.raises(ValueError):
            store.bootstrap_sources('enwiki', '2026-10-01T00:00:00Z',
                                    '2026-11-01T00:00:00Z', [path], receipts=receipts)
        with pytest.raises(KeyError):
            store.frontier('enwiki')


def test_snapshot_bootstrap_accepts_matching_prior_audit_without_mutating_source(tmp_path):
    path = snapshot_fixture(tmp_path / 'snapshot.sqlite')
    before = path.read_bytes()
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap_sources('enwiki', '2026-10-01T00:00:00Z',
                                '2026-11-01T00:00:00Z', [path], receipts=receipt_for(path))
        assert store.revisions('enwiki', '2026-10-01T00:00:00Z', '2026-11-01T00:00:00Z') == 2
    assert path.read_bytes() == before


def test_snapshot_bootstrap_rejects_active_wal(tmp_path):
    path = snapshot_fixture(tmp_path / 'snapshot.sqlite')
    receipts = receipt_for(path)
    with closing(sqlite3.connect(path)) as source:
        source.execute('PRAGMA journal_mode=WAL')
        source.execute("INSERT INTO revisions VALUES('enwiki',3,'2026-10-03T00:00:00Z',30)")
        source.commit()
        with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
            with pytest.raises(ValueError):
                store.bootstrap_sources('enwiki', '2026-10-01T00:00:00Z',
                                        '2026-11-01T00:00:00Z', [path], receipts=receipts)
            with pytest.raises(KeyError):
                store.frontier('enwiki')


def test_snapshot_bootstrap_rejects_mixed_snapshot_versions(tmp_path):
    paths, receipts = [], {}
    for month, start, end, revision in [
        ('2026-09', '2026-09-01T00:00:00Z', '2026-10-01T00:00:00Z', 1),
        ('2026-10', '2026-10-01T00:00:00Z', '2026-11-01T00:00:00Z', 2),
    ]:
        path = tmp_path / f'{month}.sqlite'
        with closing(sqlite3.connect(path)) as db:
            db.executescript('CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT);'
                             'CREATE TABLE revisions(wiki,revision_id,event_time,page_id);')
            db.executemany('INSERT INTO metadata VALUES(?,?)', {
                'wiki': 'enwiki', 'partition_bounds': 'nominal', 'source_sha256': 'a' * 64,
                'snapshot': month, 'start_utc': start, 'end_utc': end,
                'counts': json.dumps({'inserted': 1}),
            }.items())
            db.execute('INSERT INTO revisions VALUES(?,?,?,?)', ('enwiki', revision, start, 10))
            db.commit()
        receipts[path.stem] = {'result': 'PASS', 'manifest': {
            'source_kind': 'snapshot', 'wiki': 'enwiki', 'snapshot': month,
            'start_utc': start, 'end_utc': end, 'source_sha256': 'a' * 64, 'rows': 1,
            'source_index_sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
        }}
        paths.append(path)
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        with pytest.raises(ValueError, match='snapshot versions'):
            store.bootstrap_sources('enwiki', '2026-09-01T00:00:00Z',
                                    '2026-11-01T00:00:00Z', paths, receipts=receipts)
        with pytest.raises(KeyError):
            store.frontier('enwiki')
