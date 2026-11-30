import json
import sqlite3

import pytest

pytest.importorskip('pyarrow')

from ingestion.collector.app.history_export import export_parquet
from ingestion.collector.app.history_merge import merge_bundles


@pytest.fixture
def publication(tmp_path):
    source = tmp_path / 'source.sqlite'
    with sqlite3.connect(source) as db:
        db.execute('CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT, page_id INTEGER)')
        db.executemany('INSERT INTO revisions VALUES (?, ?, ?, ?)', [
            ('viwiki', 1, '2026-11-01T12:00:00Z', 100),
            ('viwiki', 2, '2026-11-01T13:00:00Z', 100),
            ('viwiki', 3, '2026-11-01T14:00:00Z', None),
            ('viwiki', 4, '2026-11-02T01:00:00Z', 200),
            ('viwiki', 5, '2026-11-02T12:00:00Z', None),
        ])
        db.execute('CREATE TABLE metadata (key TEXT, value TEXT)')
        db.executemany('INSERT INTO metadata VALUES (?, ?)', {
            'wiki': 'viwiki', 'start_utc': '2026-11-01T00:00:00Z',
            'end_utc': '2026-11-03T00:00:00Z', 'snapshot': '2026-10',
            'source_file': '2026-10.viwiki.2026.tsv.bz2',
        }.items())
    export_parquet(source, tmp_path / 'bundle', 'snapshot')
    result = merge_bundles([tmp_path / 'bundle'], tmp_path / 'published', wiki='viwiki',
                           start='2026-11-01T10:00:00Z', end='2026-11-02T10:00:00Z',
                           t0='2026-11-02T10:00:00Z')
    return tmp_path / 'published' / result['version_id'], result['version_id']


def test_index_counts_only_eligible_rows_and_keeps_partial_scope(publication, tmp_path):
    from ingestion.collector.app.history_page_index import build_index

    directory, version = publication
    output = tmp_path / 'index.sqlite'
    result = build_index(directory, output, wiki='viwiki', version=version, batch_size=2)
    assert result['revision_count'] == 4
    with sqlite3.connect(output) as db:
        metadata = dict(db.execute('SELECT key,value FROM metadata'))
        assert metadata['dataset_version'] == version
        assert metadata['publication_start'] == '2026-11-01T10:00:00.000000Z'
        assert metadata['publication_end'] == '2026-11-02T10:00:00.000000Z'
        assert db.execute('SELECT * FROM daily_pages ORDER BY day,page_id').fetchall() == [
            ('2026-11-01', 100, 2), ('2026-11-02', 200, 1)]
        assert db.execute('SELECT * FROM daily_totals ORDER BY day').fetchall() == [
            ('2026-11-01', 2, 1), ('2026-11-02', 1, 0)]


def test_index_rejects_wrong_identity_and_existing_output(publication, tmp_path):
    from ingestion.collector.app.history_page_index import build_index

    directory, version = publication
    output = tmp_path / 'index.sqlite'
    with pytest.raises(ValueError):
        build_index(directory, output, wiki='enwiki', version=version)
    with pytest.raises(ValueError):
        build_index(directory, output, wiki='viwiki', version='0' * 64)
    assert not output.exists()
    output.write_text('keep', encoding='utf8')
    with pytest.raises(FileExistsError):
        build_index(directory, output, wiki='viwiki', version=version)
    assert output.read_text(encoding='utf8') == 'keep'


def test_index_rejects_publication_changes_and_output_inside_publication(publication, tmp_path):
    from ingestion.collector.app.history_page_index import build_index

    directory, version = publication
    with pytest.raises(ValueError):
        build_index(directory, directory / 'index.sqlite', wiki='viwiki', version=version)
    manifest = json.loads((directory / '_manifest.json').read_text(encoding='utf8'))
    manifest['summary']['revision_count'] += 1
    (directory / '_manifest.json').write_text(json.dumps(manifest), encoding='utf8')
    with pytest.raises(ValueError):
        build_index(directory, tmp_path / 'index.sqlite', wiki='viwiki', version=version)
    assert not (tmp_path / 'index.sqlite').exists()
