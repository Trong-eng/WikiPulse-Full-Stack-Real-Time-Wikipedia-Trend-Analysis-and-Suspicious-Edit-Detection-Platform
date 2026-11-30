import json
import sqlite3
from datetime import datetime, timezone

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from ingestion.collector.app.history_export import export_parquet  # noqa: E402


def test_exports_keys_and_marks_snapshot_as_unverified(tmp_path):
    source, output = tmp_path / "stage.sqlite", tmp_path / "revision.parquet"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT, page_id INTEGER)")
        db.execute("INSERT INTO revisions VALUES ('viwiki', 12, '2026-11-01T01:00:00Z', 3)")
        db.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
        db.executemany("INSERT INTO metadata VALUES (?,?)", [
            ("wiki", "viwiki"), ("snapshot", "2026-10"),
            ("source_file", "2026-10.viwiki.2026.tsv.bz2"), ("coverage", "unverified"),
            ("start_utc", "2026-11-01T00:00:00Z"), ("end_utc", "2026-11-02T00:00:00Z")])
    result = export_parquet(source, output, "snapshot")
    assert result["rows"] == 1
    table = pq.read_table(output)
    row = table.to_pylist()[0]
    expected = {"wiki": "viwiki", "revision_id": 12,
                                 "event_time": datetime(2026, 11, 1, 1, tzinfo=timezone.utc),
                                 "page_id": 3, "source_kind": "snapshot", "coverage": "unverified",
                                 "snapshot_version": "2026-10", "bridge_pagination_complete": None,
                                 "bridge_missing_id": None, "time_basis": "snapshot_event_time"}
    assert {key: row[key] for key in expected} == expected
    assert len(row["export_id"]) == 36
    assert len(row["source_index_sha256"]) == 64
    metadata = json.loads(table.schema.metadata[b"wikipulse_history"])
    assert metadata["coverage"] == "unverified"


def test_does_not_overwrite_existing_target(tmp_path):
    source, output = tmp_path / "stage.sqlite", tmp_path / "existing.parquet"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
    output.write_bytes(b"keep")
    with pytest.raises(FileExistsError):
        export_parquet(source, output, "snapshot")
    assert output.read_bytes() == b"keep"


def test_live_export_marks_per_row_time_fallback(tmp_path):
    source, output = tmp_path / "stage.sqlite", tmp_path / "live.parquet"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT, source_revision_time TEXT)")
        db.executemany("INSERT INTO revisions VALUES(?,?,?,?)", [
            ("viwiki", 1, "2026-11-01T01:00:03Z", "2026-11-01T01:00:00Z"),
            ("viwiki", 2, "2026-11-01T01:01:03Z", None)])
        db.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
        db.executemany("INSERT INTO metadata VALUES (?,?)", [("wiki", "viwiki"),
                       ("source", "live_bronze_file_sample"),
                       ("start_utc", "2026-11-01T00:00:00Z"),
                       ("end_utc", "2026-11-02T00:00:00Z")])
    export_parquet(source, output, "live")
    rows = pq.read_table(output).to_pylist()
    assert rows[0]["time_basis"] == "source_revision_time"
    assert rows[0]["event_time"] == datetime(2026, 11, 1, 1, tzinfo=timezone.utc)
    assert rows[1]["time_basis"] == "meta_dt_fallback"
    assert rows[1]["event_time"] == datetime(2026, 11, 1, 1, 1, 3, tzinfo=timezone.utc)


def test_bridge_export_exposes_incomplete_state_as_columns(tmp_path):
    source, output = tmp_path / "bridge.sqlite", tmp_path / "bridge.parquet"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
        db.execute("INSERT INTO revisions VALUES ('viwiki', 12, '2026-11-01T01:00:00Z')")
        db.execute("CREATE TABLE run (id INTEGER, wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
        db.execute("INSERT INTO run VALUES (1,'viwiki','2026-11-01T00:00:00Z','2026-11-02T00:00:00Z',0,2)")
    export_parquet(source, output, "bridge")
    row = pq.read_table(output).to_pylist()[0]
    assert row["bridge_pagination_complete"] is False
    assert row["bridge_missing_id"] == 2
    assert row["coverage"] == "unverified"
    assert row["source_index_sha256"] is None


def test_opt_in_bridge_page_id_export_redacts_id_without_v2_source_proof(tmp_path, monkeypatch):
    from ingestion.collector.app.history_bridge import Bridge
    from ingestion.collector.tests.test_history_bridge import FakeSession
    source, output = tmp_path / 'bridge-v2.sqlite', tmp_path / 'out.parquet'
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    end = datetime(2026, 11, 2, tzinfo=timezone.utc)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now',
                        lambda: datetime(2026, 11, 26, tzinfo=timezone.utc))
    session = FakeSession([{'query': {'recentchanges': [
        {'type': 'edit', 'revid': 12, 'pageid': 101, 'timestamp': '2026-11-01T01:00:00Z'},
        {'type': 'edit', 'revid': 13, 'timestamp': '2026-11-01T02:00:00Z'},
    ]}}])
    with Bridge(source, 'viwiki', start, end, session, page_ids=True) as bridge:
        assert bridge.step()
    export_parquet(source, output, 'bridge')
    rows = pq.read_table(output).to_pylist()
    assert [(row['revision_id'], row['page_id']) for row in rows] == [(12, None), (13, None)]


@pytest.mark.parametrize('version,with_page', [(0, True), (3, True), (3, False)])
def test_bridge_export_redacts_id_across_schema_versions(tmp_path, version, with_page):
    source, output = tmp_path / 'unknown-stage.sqlite', tmp_path / 'out.parquet'
    with sqlite3.connect(source) as db:
        db.execute('CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT, event_type TEXT)')
        if with_page:
            db.execute('ALTER TABLE revisions ADD COLUMN page_id INTEGER')
            db.execute("INSERT INTO revisions VALUES ('viwiki', 12, '2026-11-01T01:00:00Z', 'edit', 101)")
        else:
            db.execute("INSERT INTO revisions VALUES ('viwiki', 12, '2026-11-01T01:00:00Z', 'edit')")
        db.execute(f'PRAGMA user_version={version}')
        db.execute('CREATE TABLE run (id INTEGER, wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)')
        db.execute("INSERT INTO run VALUES (1,'viwiki','2026-11-01T00:00:00Z','2026-11-02T00:00:00Z',1,0)")
    export_parquet(source, output, 'bridge')
    assert pq.read_table(output).to_pylist()[0]['page_id'] is None


def test_export_rejects_rows_from_another_wiki(tmp_path):
    source, output = tmp_path / "bridge.sqlite", tmp_path / "bridge.parquet"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
        db.execute("INSERT INTO revisions VALUES ('enwiki', 12, '2026-11-01T01:00:00Z')")
        db.execute("CREATE TABLE run (id INTEGER, wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
        db.execute("INSERT INTO run VALUES (1,'viwiki','2026-11-01T00:00:00Z','2026-11-02T00:00:00Z',0,0)")
    with pytest.raises(ValueError, match="wiki"):
        export_parquet(source, output, "bridge")
    assert not output.exists()


def test_empty_export_has_manifest_with_interval_and_no_false_completion(tmp_path):
    source, output = tmp_path / "bridge.sqlite", tmp_path / "empty.parquet"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
        db.execute("CREATE TABLE run (id INTEGER, wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
        db.execute("INSERT INTO run VALUES (1,'viwiki','2026-11-01T00:00:00Z','2026-11-02T00:00:00Z',0,0)")
    export_parquet(source, output, "bridge")
    manifest = json.loads((output / "_manifest.json").read_text(encoding="utf-8"))
    assert manifest["rows"] == 0
    assert manifest["coverage"] == "unverified"
    assert manifest["pagination_complete"] is False
    assert manifest["start_utc"] == "2026-11-01T00:00:00Z"
    assert len(manifest["parquet_sha256"]) == 64


def test_existing_output_directory_prevents_export(tmp_path):
    source, output = tmp_path / "stage.sqlite", tmp_path / "out.parquet"
    output.mkdir()
    manifest = output / "_manifest.json"
    manifest.write_text("keep", encoding="utf-8")
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
    with pytest.raises(FileExistsError):
        export_parquet(source, output, "snapshot")
    assert manifest.read_text(encoding="utf-8") == "keep"
    assert output.is_dir()


def test_failed_manifest_publication_reports_incomplete_pair(tmp_path, monkeypatch):
    import ingestion.collector.app.history_export as module

    source, output = tmp_path / "bridge.sqlite", tmp_path / "out.parquet"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
        db.execute("CREATE TABLE run (id INTEGER, wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
        db.execute("INSERT INTO run VALUES (1,'viwiki','2026-11-01T00:00:00Z','2026-11-02T00:00:00Z',0,0)")
    monkeypatch.setattr(module, "_publish_directory", lambda *_: (_ for _ in ()).throw(OSError("simulated")))
    with pytest.raises(OSError):
        export_parquet(source, output, "bridge")
    assert not output.exists()


def test_snapshot_manifest_does_not_claim_unread_partitions(tmp_path):
    source, output = tmp_path / "stage.sqlite", tmp_path / "snapshot.parquet"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
        db.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
        db.executemany("INSERT INTO metadata VALUES (?,?)", [
            ("wiki", "enwiki"), ("snapshot", "2026-10"),
            ("source_file", "2026-10.enwiki.2026-10.tsv.bz2"),
            ("start_utc", "2026-09-01T00:00:00Z"), ("end_utc", "2026-11-03T00:00:00Z")])
    export_parquet(source, output, "snapshot")
    manifest = json.loads((output / "_manifest.json").read_text(encoding="utf-8"))
    assert manifest["start_utc"] == "2026-10-01T00:00:00+00:00"
    assert manifest["end_utc"] == "2026-11-01T00:00:00+00:00"
    assert manifest["coverage"] == "unverified"


def test_publication_race_never_replaces_existing_directory(tmp_path, monkeypatch):
    import ingestion.collector.app.history_export as module

    source, output = tmp_path / "bridge.sqlite", tmp_path / "out.parquet"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
        db.execute("CREATE TABLE run (id INTEGER, wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
        db.execute("INSERT INTO run VALUES (1,'viwiki','2026-11-01T00:00:00Z','2026-11-02T00:00:00Z',0,0)")
    publish = module._publish_directory

    def race(temporary, target):
        target.mkdir()
        return publish(temporary, target)

    monkeypatch.setattr(module, "_publish_directory", race)
    with pytest.raises(FileExistsError):
        export_parquet(source, output, "bridge")
    assert output.is_dir()
    assert list(output.iterdir()) == []


def test_manifest_preserves_requested_interval_from_staging(tmp_path):
    source, output = tmp_path / "stage.sqlite", tmp_path / "snapshot.parquet"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
        db.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
        db.executemany("INSERT INTO metadata VALUES (?,?)", [
            ("wiki", "viwiki"), ("snapshot", "2026-10"),
            ("source_file", "2026-10.viwiki.2026.tsv.bz2"),
            ("start_utc", "2026-01-01T00:00:00Z"), ("end_utc", "2026-11-01T00:00:00Z"),
            ("requested_start_utc", "2025-11-01T00:00:00Z"),
            ("requested_end_utc", "2026-11-01T00:00:00Z")])
    export_parquet(source, output, "snapshot")
    manifest = json.loads((output / "_manifest.json").read_text(encoding="utf-8"))
    assert manifest["requested_start_utc"] == "2025-11-01T00:00:00Z"
    assert manifest["start_utc"] == "2026-01-01T00:00:00+00:00"
