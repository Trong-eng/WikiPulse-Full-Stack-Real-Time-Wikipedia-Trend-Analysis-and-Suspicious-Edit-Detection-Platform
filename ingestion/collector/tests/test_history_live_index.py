import hashlib
import json
import sqlite3
from datetime import datetime, timezone

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from ingestion.collector.app.history_live_index import index_live  # noqa: E402
from ingestion.collector.app.history_reconcile import compare  # noqa: E402


def test_index_live_drops_raw_user_and_only_keeps_revision_keys(tmp_path):
    source = tmp_path / "bronze"
    source.mkdir()
    event = {"wiki": "viwiki", "type": "edit", "revision": {"new": 11},
             "page_id": 4, "meta": {"dt": "2026-11-01T01:00:00.500Z"},
             "timestamp": int(datetime(2026, 11, 1, 1, tzinfo=timezone.utc).timestamp()),
             "user": "private"}
    pq.write_table(pa.table({"raw_payload": [json.dumps(event), json.dumps(event), "not json"]}),
                   source / "part-000.parquet")
    output = tmp_path / "live.sqlite"
    result = index_live(source, output, "viwiki", datetime(2026, 11, 1, tzinfo=timezone.utc),
                        datetime(2026, 11, 2, tzinfo=timezone.utc))
    assert result["inserted"] == 1
    assert result["duplicates"] == 1
    assert result["invalid_json"] == 1
    with sqlite3.connect(output) as db:
        assert db.execute("select wiki, revision_id, page_id from revisions").fetchall() == [
            ("viwiki", 11, 4)
        ]
        assert db.execute("select source_revision_time from revisions").fetchone()[0] == (
            "2026-11-01T01:00:00Z"
        )
        sources = db.execute("select relative_path, size_bytes, sha256 from source_files").fetchall()
        parquet = source / "part-000.parquet"
        assert sources == [("part-000.parquet", parquet.stat().st_size,
                            hashlib.sha256(parquet.read_bytes()).hexdigest())]
    assert b"private" not in output.read_bytes()


def test_detects_conflicting_duplicate_without_claiming_coverage(tmp_path):
    source = tmp_path / "bronze"
    source.mkdir()
    event = {"wiki": "viwiki", "type": "edit", "revision": {"new": 11},
             "meta": {"dt": "2026-11-01T01:00:00Z"}}
    changed = dict(event, meta={"dt": "2026-11-01T02:00:00Z"})
    pq.write_table(pa.table({"raw_payload": [json.dumps(event), json.dumps(changed)]}),
                   source / "part-000.parquet")
    output = tmp_path / "live.sqlite"
    result = index_live(source, output, "viwiki", datetime(2026, 11, 1, tzinfo=timezone.utc),
                        datetime(2026, 11, 2, tzinfo=timezone.utc))
    assert result["conflicting"] == 1
    with sqlite3.connect(output) as db:
        assert db.execute("select value from metadata where key='coverage'").fetchone()[0] == "unverified"


def test_existing_output_is_not_replaced(tmp_path):
    source, output = tmp_path / "bronze", tmp_path / "existing.sqlite"
    source.mkdir()
    pq.write_table(pa.table({"raw_payload": ["{}"]}), source / "part-000.parquet")
    output.write_bytes(b"keep")
    with pytest.raises(FileExistsError):
        index_live(source, output, "viwiki", datetime(2026, 11, 1, tzinfo=timezone.utc),
                   datetime(2026, 11, 2, tzinfo=timezone.utc))
    assert output.read_bytes() == b"keep"


def test_live_source_must_be_selected_explicitly_in_reconcile(tmp_path):
    source = tmp_path / "bronze"
    source.mkdir()
    event = {"wiki": "viwiki", "type": "edit", "revision": {"new": 11},
             "meta": {"dt": "2026-11-01T01:00:00Z"}}
    pq.write_table(pa.table({"raw_payload": [json.dumps(event)]}), source / "part-000.parquet")
    live, bridge = tmp_path / "live.sqlite", tmp_path / "bridge.sqlite"
    start, end = datetime(2026, 11, 1, tzinfo=timezone.utc), datetime(2026, 11, 2, tzinfo=timezone.utc)
    index_live(source, live, "viwiki", start, end)
    with sqlite3.connect(bridge) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
        db.execute("INSERT INTO revisions VALUES ('viwiki', 11, '2026-11-01T01:00:00Z')")
        db.execute("CREATE TABLE run (wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
        db.execute("INSERT INTO run VALUES (?,?,?,?,?)", ("viwiki", "2026-11-01T00:00:00Z",
                   "2026-11-02T00:00:00Z", 1, 0))
    with pytest.raises(ValueError, match="LIVE sample"):
        compare(live, bridge, "viwiki", start, end)
    result = compare(live, bridge, "viwiki", start, end, left_kind="live")
    assert result["live"] == result["matched"] == 1
    assert result["left_source"] == "live_bronze_file_sample"
    assert result["matched_source_revision_time_missing"] == 1
    assert result["live_source_revision_time_missing"] == 1
    assert result["declared_interval_padding_seconds"] == 0
    assert result["mismatch_scope"] == "retained_keys_only"
    assert result["coverage"] == "unverified"


def test_live_overlap_filters_by_source_revision_time_when_available(tmp_path):
    source = tmp_path / "bronze"
    source.mkdir()
    source_time = datetime(2026, 11, 1, 1, tzinfo=timezone.utc)
    event = {"wiki": "viwiki", "type": "edit", "revision": {"new": 11},
             "timestamp": int(source_time.timestamp()),
             "meta": {"dt": "2026-11-01T01:00:04Z"}}
    pq.write_table(pa.table({"raw_payload": [json.dumps(event)]}), source / "part-000.parquet")
    live, bridge = tmp_path / "live.sqlite", tmp_path / "bridge.sqlite"
    start, end = datetime(2026, 11, 1, tzinfo=timezone.utc), datetime(2026, 11, 1, 1, 0, 2, tzinfo=timezone.utc)
    assert index_live(source, live, "viwiki", start, end)["inserted"] == 1
    with sqlite3.connect(bridge) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
        db.execute("INSERT INTO revisions VALUES ('viwiki', 11, '2026-11-01T01:00:00Z')")
        db.execute("CREATE TABLE run (wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
        db.execute("INSERT INTO run VALUES (?,?,?,?,?)", ("viwiki", start.isoformat(), end.isoformat(), 1, 0))
    result = compare(live, bridge, "viwiki", start, end, left_kind="live")
    assert result["matched"] == result["matched_source_revision_time_match"] == 1
    assert result["timestamp_mismatch"] == 1


def test_invalid_source_timestamp_uses_meta_and_is_counted(tmp_path):
    source = tmp_path / "bronze"
    source.mkdir()
    event = {"wiki": "viwiki", "type": "edit", "revision": {"new": 11},
             "timestamp": -1, "meta": {"dt": "2026-11-01T01:00:00Z"}}
    pq.write_table(pa.table({"raw_payload": [json.dumps(event)]}), source / "part-000.parquet")
    result = index_live(source, tmp_path / "live.sqlite", "viwiki",
                        datetime(2026, 11, 1, tzinfo=timezone.utc),
                        datetime(2026, 11, 2, tzinfo=timezone.utc))
    assert result["inserted"] == 1
    assert result["invalid_source_revision_time"] == 1


def test_invalid_meta_time_falls_back_to_source_revision_time(tmp_path):
    source = tmp_path / "bronze"
    source.mkdir()
    event = {"wiki": "viwiki", "type": "edit", "revision": {"new": 11},
             "timestamp": int(datetime(2026, 11, 1, 1, tzinfo=timezone.utc).timestamp()),
             "meta": {"dt": "not-a-date"}}
    pq.write_table(pa.table({"raw_payload": [json.dumps(event)]}), source / "part-000.parquet")
    result = index_live(source, tmp_path / "live.sqlite", "viwiki",
                        datetime(2026, 11, 1, tzinfo=timezone.utc),
                        datetime(2026, 11, 2, tzinfo=timezone.utc))
    assert result["inserted"] == 1
    assert result["invalid_meta_time"] == 1


def test_revision_time_conflict_is_detected_across_window_boundary(tmp_path):
    source = tmp_path / "bronze"
    source.mkdir()
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    end = datetime(2026, 11, 1, 1, 0, 2, tzinfo=timezone.utc)
    event = {"wiki": "viwiki", "type": "edit", "revision": {"new": 11},
             "timestamp": int(datetime(2026, 11, 1, 1, 0, 1, tzinfo=timezone.utc).timestamp()),
             "meta": {"dt": "2026-11-01T01:00:04Z"}}
    pq.write_table(pa.table({"raw_payload": [json.dumps(event)]}), source / "part-000.parquet")
    live, bridge = tmp_path / "live.sqlite", tmp_path / "bridge.sqlite"
    index_live(source, live, "viwiki", start, end)
    with sqlite3.connect(bridge) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
        db.execute("INSERT INTO revisions VALUES ('viwiki', 11, '2026-11-01T01:00:02Z')")
        db.execute("CREATE TABLE run (wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
        db.execute("INSERT INTO run VALUES (?,?,?,?,?)", ("viwiki", start.isoformat(), end.isoformat(), 1, 0))
    result = compare(live, bridge, "viwiki", start, end, left_kind="live")
    assert result["matched"] == 0
    assert result["source_revision_time_mismatch_any_in_window"] == 1
