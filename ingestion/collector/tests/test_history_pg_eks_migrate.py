"""Guard the snapshot hash before importing historical state."""

import pytest

from ingestion.collector.app.history_pg_eks_migrate import snapshot_target
from ingestion.collector.app.history_pg_migration import sqlite_source_rows, validated_snapshot


def test_snapshot_selection_targets_a_separate_schema_per_wiki():
    digest = 'a' * 64
    prefix = 'history/staging/continuity-shadow-20261201/'
    assert snapshot_target('enwiki', prefix + 'enwiki-' + digest + '.sqlite', 'version', digest) == (
        'wp_shadow_import_enwiki_20261201')
    with pytest.raises(ValueError):
        snapshot_target('enwiki', prefix + 'viwiki-' + digest + '.sqlite', 'version', digest)


def test_validated_snapshot_requires_matching_hash_and_no_sqlite_sidecars(tmp_path):
    import hashlib

    snapshot = tmp_path / 'source.sqlite'
    snapshot.write_bytes(b'validated snapshot')
    digest = hashlib.sha256(snapshot.read_bytes()).hexdigest()
    assert validated_snapshot(snapshot, digest) == snapshot
    with pytest.raises(ValueError, match='checksum'):
        validated_snapshot(snapshot, '0' * 64)
    (tmp_path / 'source.sqlite-wal').write_bytes(b'pending writes')
    with pytest.raises(ValueError, match='sidecar'):
        validated_snapshot(snapshot, digest)


def test_source_rows_use_wiki_index_and_reject_other_wikis():
    import sqlite3

    with sqlite3.connect(':memory:') as db:
        db.execute('CREATE TABLE revisions(wiki TEXT NOT NULL, revision_id INTEGER NOT NULL, '
                   'PRIMARY KEY(wiki,revision_id)) WITHOUT ROWID')
        db.executemany('INSERT INTO revisions VALUES(?,?)', [('enwiki', 2), ('enwiki', 1)])
        assert list(sqlite_source_rows(db, 'revisions', 'wiki,revision_id', 'revision_id', 'enwiki')) == [
            ('enwiki', 1), ('enwiki', 2),
        ]
        plan = db.execute('EXPLAIN QUERY PLAN SELECT wiki,revision_id FROM revisions '
                          'WHERE wiki=? ORDER BY revision_id', ('enwiki',)).fetchall()
        assert not any('TEMP B-TREE' in row[3] for row in plan)
        db.execute('INSERT INTO revisions VALUES(?,?)', ('viwiki', 3))
        with pytest.raises(ValueError, match='another wiki'):
            list(sqlite_source_rows(db, 'revisions', 'wiki,revision_id', 'revision_id', 'enwiki'))


def test_prechecked_shadow_migration_keeps_frontier_and_fence(tmp_path):
    import hashlib
    import os
    from uuid import uuid4

    import psycopg
    from psycopg import sql

    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.app.history_pg_migration import migrate_sqlite
    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

    dsn = os.environ.get('WIKIPULSE_TEST_PG_DSN')
    if not dsn:
        pytest.skip('isolated PostgreSQL DSN not configured')
    snapshot = tmp_path / 'verified.sqlite'
    with ContinuityStore(snapshot) as store:
        store.bootstrap('viwiki', '2026-11-01T00:00:00Z', '2026-11-01T01:00:00Z', [
            {'revision_id': 1, 'event_time': '2026-11-01T00:30:00Z', 'page_id': 7},
        ])
        assert store.db.execute('PRAGMA quick_check').fetchone() == ('ok',)
        tx = store.frontier('viwiki')[1].timestamp()
    import sqlite3
    with sqlite3.connect(snapshot) as db:
        assert db.execute('PRAGMA journal_mode=DELETE').fetchone() == ('delete',)
    digest = hashlib.sha256(snapshot.read_bytes()).hexdigest()
    schema = 'wp_shadow_fast_' + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            MonotonicCoordinator(db).initialize()
            with pytest.raises(ValueError, match='checksum'):
                migrate_sqlite(snapshot, db, wiki='viwiki', source_cluster='local-test', policy2=True,
                               prechecked_snapshot_sha256='0' * 64)
            assert db.execute('SELECT count(*) FROM state').fetchone() == (0,)
            result = migrate_sqlite(snapshot, db, wiki='viwiki', source_cluster='local-test', policy2=True,
                                    prechecked_snapshot_sha256=digest)
            assert result['revisions']['count'] == 1
            assert db.execute('SELECT tx FROM state WHERE wiki=%s', ('viwiki',)).fetchone() == (tx,)
            assert db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
        finally:
            db.execute('SET search_path TO public')
            db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))
