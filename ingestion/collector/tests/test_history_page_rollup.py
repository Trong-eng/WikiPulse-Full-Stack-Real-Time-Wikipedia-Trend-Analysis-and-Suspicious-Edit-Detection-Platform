import hashlib
import sqlite3
from datetime import datetime, timezone

import pytest


@pytest.fixture
def source(tmp_path):
    path = tmp_path / 'daily.sqlite'
    with sqlite3.connect(path) as db:
        db.executescript('''
            CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            CREATE TABLE daily_pages(day TEXT NOT NULL,page_id INTEGER NOT NULL,revision_count INTEGER NOT NULL,PRIMARY KEY(day,page_id)) WITHOUT ROWID;
            CREATE TABLE daily_totals(day TEXT PRIMARY KEY,with_page INTEGER NOT NULL,without_page INTEGER NOT NULL) WITHOUT ROWID;
        ''')
        db.executemany('INSERT INTO metadata VALUES (?,?)', [
            ('schema_version','1'), ('wiki','viwiki'), ('dataset_version','v1'),
            ('publication_start','2026-01-15T12:00:00Z'), ('publication_end','2026-04-03T08:00:00Z')])
        pages = [('2026-01-15', 1, 3), ('2026-01-31', 2, 4),
                 ('2026-02-01', 1, 4), ('2026-02-20', 3, 8),
                 ('2026-03-01', 1, 2), ('2026-03-20', 2, 2), ('2026-04-03', 3, 1)]
        db.executemany('INSERT INTO daily_pages VALUES (?,?,?)', pages)
        db.executemany('INSERT INTO daily_totals VALUES (?,?,?)', [(day, count, 2) for day, _, count in pages])
    return path, hashlib.sha256(path.read_bytes()).hexdigest()


def test_full_and_arbitrary_ranges_match_daily_index(source, tmp_path):
    from ingestion.collector.app.history_page_rollup import RollupReader, build_rollup
    path, sha = source
    out = tmp_path / 'rollup.sqlite'
    result = build_rollup(path, out, wiki='viwiki', version='v1', expected_source_sha256=sha)
    with RollupReader(path, out, wiki='viwiki', version='v1', expected_source_sha256=sha,
                      expected_rollup_sha256=result['sha256']) as reader:
        with sqlite3.connect(path) as db:
            for start, end in [('2026-01-15T12:00:00Z','2026-04-03T08:00:00Z'),
                               ('2026-01-20T00:00:00Z','2026-03-21T00:00:00Z'),
                               ('2026-01-31T00:00:00Z','2026-03-01T00:00:00Z'),
                               ('2026-02-28T00:00:00Z','2026-04-01T00:00:00Z'),
                               ('2026-02-01T00:00:00Z','2026-03-01T00:00:00Z'),
                               ('2026-02-02T00:00:00Z','2026-02-03T00:00:00Z')]:
                lower = start[:10]
                upper = '2026-04-04' if end.endswith('08:00:00Z') else end[:10]
                expected = db.execute('SELECT page_id,sum(revision_count) AS n FROM daily_pages WHERE day>=? AND day<? '
                                      'GROUP BY page_id ORDER BY n DESC,page_id ASC LIMIT 20', (lower,upper)).fetchall()
                assert reader.query(start,end,limit=20) == expected


def test_refuses_unpinned_wrong_metadata_existing_destination_and_bad_counts(source, tmp_path):
    from ingestion.collector.app.history_page_rollup import build_rollup
    path, sha = source
    for wiki, version, digest in [('enwiki','v1',sha), ('viwiki','v2',sha), ('viwiki','v1','0'*64)]:
        with pytest.raises(ValueError):
            build_rollup(path,tmp_path/'out.sqlite',wiki=wiki,version=version,expected_source_sha256=digest)
    output=tmp_path/'exists.sqlite'
    output.write_bytes(b'keep')
    with pytest.raises(FileExistsError):
        build_rollup(path,output,wiki='viwiki',version='v1',expected_source_sha256=sha)
    assert output.read_bytes()==b'keep'
    with sqlite3.connect(path) as db:
        db.execute('UPDATE daily_totals SET with_page=99 WHERE day=?',('2026-02-01',))
    digest=hashlib.sha256(path.read_bytes()).hexdigest()
    with pytest.raises(ValueError):
        build_rollup(path,tmp_path/'bad.sqlite',wiki='viwiki',version='v1',expected_source_sha256=digest)
    assert not (tmp_path/'bad.sqlite').exists()


def test_rejects_tamper_wrong_bounds_and_source_sidecars(source,tmp_path):
    from ingestion.collector.app.history_page_rollup import RollupReader, build_rollup
    path, sha = source
    out=tmp_path/'rollup.sqlite'
    result=build_rollup(path,out,wiki='viwiki',version='v1',expected_source_sha256=sha)
    with RollupReader(path,out,wiki='viwiki',version='v1',expected_source_sha256=sha,
                      expected_rollup_sha256=result['sha256']) as reader:
        for start,end in [('2026-01-15T00:00:00Z','2026-02-01T00:00:00Z'),
                          ('2026-04-03T00:00:00Z','2026-04-04T00:00:00Z'),
                          ('2026-02-01T00:00:00Z','2026-02-01T00:00:00Z')]:
            with pytest.raises(ValueError):
                reader.query(start,end,limit=20)
    with sqlite3.connect(out) as db:
        db.execute('UPDATE page_totals SET revision_count=revision_count+1')
    with pytest.raises(ValueError):
        RollupReader(path,out,wiki='viwiki',version='v1',expected_source_sha256=sha,
                     expected_rollup_sha256=result['sha256'])
    (tmp_path/'daily.sqlite-wal').write_bytes(b'old')
    with pytest.raises(ValueError):
        build_rollup(path,tmp_path/'other.sqlite',wiki='viwiki',version='v1',expected_source_sha256=sha)


def test_default_calendar_range_and_year_boundary_preserve_exact_order(tmp_path):
    from ingestion.collector.app.history_page_rollup import RollupReader, build_rollup

    path = tmp_path / 'year.sqlite'
    with sqlite3.connect(path) as db:
        db.executescript('''
            CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            CREATE TABLE daily_pages(day TEXT NOT NULL,page_id INTEGER NOT NULL,revision_count INTEGER NOT NULL,PRIMARY KEY(day,page_id)) WITHOUT ROWID;
            CREATE TABLE daily_totals(day TEXT PRIMARY KEY,with_page INTEGER NOT NULL,without_page INTEGER NOT NULL) WITHOUT ROWID;
        ''')
        db.executemany('INSERT INTO metadata VALUES (?,?)', [
            ('schema_version', '1'), ('wiki', 'viwiki'), ('dataset_version', 'v1'),
            ('publication_start', '2025-01-15T12:00:00Z'), ('publication_end', '2026-03-29T08:00:00Z')])
        db.executemany('INSERT INTO daily_pages VALUES (?,?,?)', [
            ('2025-02-28', 3, 100), ('2025-04-01', 1, 2),
            ('2025-12-31', 2, 4), ('2026-01-01', 1, 2), ('2026-03-29', 2, 1)])
        db.executemany('INSERT INTO daily_totals VALUES (?,?,0)', [
            ('2025-02-28', 100), ('2025-04-01', 2), ('2025-12-31', 4),
            ('2026-01-01', 2), ('2026-03-29', 1)])
    sha = hashlib.sha256(path.read_bytes()).hexdigest()
    out = tmp_path / 'rollup.sqlite'
    built = build_rollup(path, out, wiki='viwiki', version='v1', expected_source_sha256=sha)
    with RollupReader(path, out, wiki='viwiki', version='v1', expected_source_sha256=sha,
                      expected_rollup_sha256=built['sha256']) as reader:
        assert reader.query('2025-04-01T00:00:00Z', '2026-03-29T08:00:00Z', limit=20) == [(2, 5), (1, 4)]
        assert reader.query('2025-12-31T00:00:00Z', '2026-01-02T00:00:00Z', limit=20) == [(2, 4), (1, 2)]
        with sqlite3.connect(out) as db:
            plan = db.execute('EXPLAIN QUERY PLAN SELECT page_id,revision_count FROM default_totals '
                              'ORDER BY revision_count DESC,page_id ASC LIMIT 20').fetchall()
        assert any('default_rank' in row[-1] for row in plan)


def test_datetime_input_and_ties_match_direct(source, tmp_path):
    from ingestion.collector.app.history_page_rollup import RollupReader, build_rollup

    path, sha = source
    out = tmp_path / 'rollup.sqlite'
    built = build_rollup(path, out, wiki='viwiki', version='v1', expected_source_sha256=sha)
    with RollupReader(path, out, wiki='viwiki', version='v1', expected_source_sha256=sha,
                      expected_rollup_sha256=built['sha256']) as reader:
        start = datetime(2026, 3, 1, tzinfo=timezone.utc)
        end = datetime(2026, 4, 1, tzinfo=timezone.utc)
        assert reader.query(start, end, limit=20) == [(1, 2), (2, 2)]
        with pytest.raises(ValueError):
            reader.query(datetime(2026, 3, 1), end, limit=20)
