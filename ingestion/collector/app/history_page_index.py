"""Build a separate, version-bound daily page index from a verified publication."""

import argparse
import json
import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ingestion.collector.app.history_merge import verify_publication


def build_index(publication, output, *, wiki, version, batch_size=50_000):
    publication, output = Path(publication).resolve(), Path(output).resolve()
    if output == publication or publication in output.parents:
        raise ValueError('index must be outside the publication')
    if output.exists():
        raise FileExistsError(output)
    if not isinstance(batch_size, int) or batch_size < 1:
        raise ValueError('batch_size must be positive')

    names = ('_manifest.json', 'counts.parquet', 'revisions.parquet', 'observations.parquet')
    def fingerprints():
        return [(s.st_size, s.st_mtime_ns, s.st_ctime_ns, s.st_ino)
                for s in ((publication / name).stat() for name in names)]

    before = fingerprints()
    report = verify_publication(publication, expected_version=version)
    manifest = json.loads((publication / '_manifest.json').read_text(encoding='utf-8'))
    request = manifest['request']
    if report['wiki'] != wiki or request['wiki'] != wiki:
        raise ValueError('wiki does not match publication')
    daily = {row['bucket_start'].strftime('%Y-%m-%d'): row['revision_count']
             for row in pq.read_table(publication / 'counts.parquet').to_pylist()
             if row['period'] == 'day'}
    if sum(daily.values()) != report['revision_count']:
        raise ValueError('publication daily counts do not match')
    output.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(prefix='.page-index-', suffix='.sqlite', dir=output.parent)
    os.close(descriptor)
    temp = Path(temp_name)
    try:
        with closing(sqlite3.connect(temp)) as db:
            db.executescript('''
                PRAGMA journal_mode=OFF;
                PRAGMA synchronous=OFF;
                CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
                CREATE TABLE daily_pages(day TEXT NOT NULL,page_id INTEGER NOT NULL,
                    revision_count INTEGER NOT NULL,PRIMARY KEY(day,page_id)) WITHOUT ROWID;
                CREATE TABLE daily_totals(day TEXT PRIMARY KEY,with_page INTEGER NOT NULL,
                    without_page INTEGER NOT NULL) WITHOUT ROWID;
            ''')
            db.executemany('INSERT INTO metadata VALUES (?,?)', {
                'schema_version': '1', 'wiki': wiki, 'dataset_version': version,
                'publication_start': request['start_utc'], 'publication_end': request['end_utc'],
            }.items())
            db.executemany('INSERT INTO daily_totals VALUES (?,0,0)', ((day,) for day in daily))
            pages_sql = ('INSERT INTO daily_pages VALUES (?,?,?) ON CONFLICT(day,page_id) '
                         'DO UPDATE SET revision_count=revision_count+excluded.revision_count')
            totals_sql = ('UPDATE daily_totals SET with_page=with_page+?, '
                          'without_page=without_page+? WHERE day=?')
            with pq.ParquetFile(publication / 'revisions.parquet') as parquet:
                for batch in parquet.iter_batches(batch_size=batch_size,
                                                  columns=['status', 'event_time', 'page_id']):
                    batch = batch.filter(pc.equal(batch.column('status'), 'eligible'))
                    if not batch.num_rows:
                        continue
                    day = pc.strftime(batch.column('event_time'), format='%Y-%m-%d')
                    page = batch.column('page_id')
                    has_page = pc.fill_null(pc.greater(page, 0), False)
                    with_pages = pa.table({'day': pc.filter(day, has_page),
                                           'page_id': pc.filter(page, has_page)})
                    if with_pages.num_rows:
                        grouped = with_pages.group_by(['day', 'page_id']).aggregate([('page_id', 'count')])
                        db.executemany(pages_sql, zip(*(grouped.column(name).to_pylist() for name in
                                                        ('day', 'page_id', 'page_id_count'))))
                    without_pages = pa.table({'day': pc.filter(day, pc.invert(has_page))})
                    increments = {}
                    for table, present in ((with_pages, True), (without_pages, False)):
                        if table.num_rows:
                            counts = table.group_by('day').aggregate([('day', 'count')])
                            for when, count in zip(counts['day'].to_pylist(), counts['day_count'].to_pylist()):
                                pair = increments.setdefault(when, [0, 0])
                                pair[0 if present else 1] += count
                    db.executemany(totals_sql, ((v[0], v[1], k) for k, v in increments.items()))
            actual = {day: yes + no for day, yes, no in db.execute('SELECT * FROM daily_totals')}
            if actual != daily or before != fingerprints():
                raise ValueError('publication changed or index totals mismatch')
            db.commit()
        # Hard-link creation is atomic and fails if another process created the target.
        os.link(temp, output)
        return {'wiki': wiki, 'dataset_version': version, 'revision_count': report['revision_count'],
                'output': str(output)}
    finally:
        temp.unlink(missing_ok=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('publication', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--wiki', required=True)
    parser.add_argument('--version', required=True)
    args = parser.parse_args(argv)
    try:
        print(json.dumps(build_index(args.publication, args.output, wiki=args.wiki, version=args.version)))
        return 0
    except (ValueError, OSError, sqlite3.Error, pa.ArrowException):
        print(json.dumps({'status': 'failed', 'error': 'invalid_input_or_publication'}))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
