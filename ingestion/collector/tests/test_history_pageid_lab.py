"""In-memory synthetic exercise; never use a canonical SQLite database."""

import sqlite3

import pytest

from ingestion.collector.app.history_pageid_lab import (
    LabConflict,
    apply_page_ids,
    create_lab,
    initialize_lab,
    ranking,
)


@pytest.fixture
def db():
    with create_lab() as connection:
        initialize_lab(connection)
        connection.execute("INSERT INTO lab_state VALUES('enwiki', 2000, 1)")
        connection.executemany('INSERT INTO lab_revisions VALUES(?,?,?,?)', [
            ('enwiki', 1, 1900, None), ('enwiki', 2, 1950, None),
            ('enwiki', 3, 1900, 30),
        ])
        connection.execute("INSERT INTO lab_daily_pages VALUES('enwiki','1970-01-01',30,1)")
        yield connection


def snapshot(db):
    return [db.execute('SELECT * FROM ' + table + ' ORDER BY 1,2').fetchall()
            for table in ('lab_state', 'lab_revisions', 'lab_daily_pages')]


def test_enrich_changes_index_and_generation_without_changing_frontier_or_count(db):
    before_count = db.execute('SELECT count(*) FROM lab_revisions').fetchone()[0]
    apply_page_ids(db, 'enwiki', [(1, 1900, 10), (2, 1950, 10)])
    assert db.execute('SELECT tx,generation FROM lab_state').fetchone() == (2000, 2)
    assert db.execute('SELECT count(*) FROM lab_revisions').fetchone()[0] == before_count
    assert ranking(db, 'enwiki') == [('1970-01-01', 10, 2), ('1970-01-01', 30, 1)]


def test_enrich_repeated_is_idempotent(db):
    apply_page_ids(db, 'enwiki', [(1, 1900, 10)])
    before = snapshot(db)
    apply_page_ids(db, 'enwiki', [(1, 1900, 10)])
    assert snapshot(db) == before


@pytest.mark.parametrize('row', [(3, 1900, 31), (1, 1901, 10)])
def test_conflicting_page_or_timestamp_rolls_back_batch_and_blocks_ranking(db, row):
    before = snapshot(db)
    with pytest.raises(LabConflict):
        apply_page_ids(db, 'enwiki', [(2, 1950, 10), row])
    after = snapshot(db)
    assert after[0] == [('enwiki', 2000, 2)]
    assert after[1:] == before[1:]
    assert db.execute('SELECT count(*) FROM lab_conflicts').fetchone() == (1,)
    with pytest.raises(LabConflict):
        ranking(db, 'enwiki')


def test_failed_index_write_rolls_back_revision_and_generation(db):
    before = snapshot(db)
    db.execute("""CREATE TRIGGER reject_index BEFORE INSERT ON lab_daily_pages
                  BEGIN SELECT RAISE(ABORT,'synthetic failure'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        apply_page_ids(db, 'enwiki', [(1, 1900, 10)])
    assert snapshot(db) == before
    assert db.execute('SELECT count(*) FROM lab_conflicts').fetchone() == (0,)


def test_failed_conflict_marker_rolls_back_entire_batch(db):
    before = snapshot(db)
    db.execute("""CREATE TRIGGER reject_conflict BEFORE INSERT ON lab_conflicts
                  BEGIN SELECT RAISE(ABORT,'synthetic marker failure'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        apply_page_ids(db, 'enwiki', [(2, 1950, 10), (3, 1900, 31)])
    assert snapshot(db) == before
    assert db.execute('SELECT count(*) FROM lab_conflicts').fetchone() == (0,)


def test_conflict_does_not_block_other_wiki(db):
    db.execute("INSERT INTO lab_state VALUES('viwiki', 2000, 1)")
    db.execute("INSERT INTO lab_revisions VALUES('viwiki',1,1900,NULL)")
    with pytest.raises(LabConflict):
        apply_page_ids(db, 'enwiki', [(3, 1900, 31)])
    assert apply_page_ids(db, 'viwiki', [(1, 1900, 7)]) == 1
    assert ranking(db, 'viwiki') == [('1970-01-01', 7, 1)]


@pytest.mark.parametrize('row', [(99, 1900, 10), (1, 1900, 0), (True, 1900, 10),
                                 (1, 1900, True), (1, 1900, 2**63)])
def test_bad_or_unknown_identity_rolls_back(db, row):
    before = snapshot(db)
    with pytest.raises(ValueError):
        apply_page_ids(db, 'enwiki', [(2, 1950, 10), row])
    assert snapshot(db) == before


def test_disk_backed_or_attached_database_is_never_allowed(tmp_path):
    path = tmp_path / 'not-a-lab.sqlite'
    with sqlite3.connect(path, isolation_level=None) as disk:
        with pytest.raises(ValueError):
            initialize_lab(disk)
        assert disk.execute("SELECT name FROM sqlite_master").fetchall() == []
    with create_lab() as memory:
        memory.execute('ATTACH DATABASE ? AS outside', (str(path),))
        with pytest.raises(ValueError):
            initialize_lab(memory)


def test_temporary_filename_empty_connection_is_not_accepted():
    with sqlite3.connect('', isolation_level=None) as temporary:
        assert temporary.execute('PRAGMA database_list').fetchone()[2] == ''
        with pytest.raises(ValueError):
            initialize_lab(temporary)
