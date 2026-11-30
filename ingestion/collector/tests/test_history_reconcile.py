import sqlite3
from datetime import datetime, timezone

import pytest

from ingestion.collector.app.history_reconcile import compare


def test_reconcile_reports_both_sides_and_does_not_claim_verified(tmp_path):
    snapshot = tmp_path / "snapshot.sqlite"
    bridge = tmp_path / "bridge.sqlite"
    for path, rows in ((snapshot, [("viwiki", 1, "2026-11-01T01:00:00Z"),
                                   ("viwiki", 2, "2026-11-01T02:00:00Z")]),
                       (bridge, [("viwiki", 1, "2026-11-01T01:00:00Z"),
                                 ("viwiki", 3, "2026-11-01T03:00:00Z")])):
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
            db.executemany("INSERT INTO revisions VALUES(?,?,?)", rows)
            if path == snapshot:
                db.execute("CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT)")
                db.executemany("INSERT INTO metadata VALUES (?,?)", [
                    ("wiki", "viwiki"), ("start_utc", "2026-11-01T00:00:00+00:00"),
                    ("end_utc", "2026-11-02T00:00:00+00:00"), ("snapshot", "2026-10"),
                    ("source_file", "2026-10.viwiki.2026.tsv.bz2")])
            else:
                db.execute("CREATE TABLE run (wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
                db.execute("INSERT INTO run VALUES (?,?,?,?,?)", ("viwiki", "2026-11-01T00:00:00Z",
                           "2026-11-02T00:00:00Z", 0, 0))
    result = compare(snapshot, bridge, "viwiki", datetime(2026, 11, 1, tzinfo=timezone.utc),
                     datetime(2026, 11, 2, tzinfo=timezone.utc))
    assert result == {"snapshot": 2, "bridge": 2, "matched": 1, "snapshot_only": 1,
                      "bridge_only": 1, "timestamp_mismatch": 0, "coverage": "unverified",
                      "bridge_complete": False, "bridge_missing_id": 0,
                      "left_source": "mediawiki_history_dump", "left_snapshot": "2026-10"}


def test_rejects_files_without_provenance(tmp_path):
    paths = [tmp_path / "a.sqlite", tmp_path / "b.sqlite"]
    for path in paths:
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
    with pytest.raises(ValueError, match="metadata"):
        compare(*paths, "viwiki", datetime(2026, 11, 1, tzinfo=timezone.utc),
                datetime(2026, 11, 2, tzinfo=timezone.utc))


def test_detects_timestamp_conflict_across_window_boundary(tmp_path):
    a, b = tmp_path / "a.sqlite", tmp_path / "b.sqlite"
    for path, stamp in ((a, "2026-11-01T23:59:59Z"), (b, "2026-11-02T00:00:01Z")):
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
            db.execute("INSERT INTO revisions VALUES ('viwiki',1,?)", (stamp,))
            if path == a:
                db.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
                db.executemany("INSERT INTO metadata VALUES (?,?)", [
                    ("wiki", "viwiki"), ("start_utc", "2026-11-01T00:00:00Z"),
                    ("end_utc", "2026-11-03T00:00:00Z"), ("snapshot", "2026-10"),
                    ("source_file", "2026-10.viwiki.2026.tsv.bz2")])
            else:
                db.execute("CREATE TABLE run (wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
                db.execute("INSERT INTO run VALUES (?,?,?,?,?)", ("viwiki", "2026-11-01T00:00:00Z",
                           "2026-11-03T00:00:00Z", 0, 0))
    result = compare(a, b, "viwiki", datetime(2026, 11, 1, tzinfo=timezone.utc),
                     datetime(2026, 11, 2, tzinfo=timezone.utc))
    assert result["timestamp_mismatch"] == 1
    assert result["snapshot_only"] == 1


def test_snapshot_partition_cannot_claim_previous_year(tmp_path):
    a, b = tmp_path / "a.sqlite", tmp_path / "b.sqlite"
    for path in (a, b):
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
            if path == a:
                db.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
                db.executemany("INSERT INTO metadata VALUES (?,?)", [
                    ("wiki", "viwiki"), ("start_utc", "2025-11-01T00:00:00Z"),
                    ("end_utc", "2026-11-03T00:00:00Z"), ("snapshot", "2026-10"),
                    ("source_file", "2026-10.viwiki.2026.tsv.bz2")])
            else:
                db.execute("CREATE TABLE run (wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
                db.execute("INSERT INTO run VALUES (?,?,?,?,?)", ("viwiki", "2025-11-01T00:00:00Z",
                           "2026-11-03T00:00:00Z", 0, 0))
    with pytest.raises(ValueError, match="partition"):
        compare(a, b, "viwiki", datetime(2025, 11, 1, tzinfo=timezone.utc),
                datetime(2025, 12, 1, tzinfo=timezone.utc))


def test_microsecond_boundary_and_timestamp_mismatch_are_exact(tmp_path):
    a, b = tmp_path / "a.sqlite", tmp_path / "b.sqlite"
    for path, stamp in ((a, "2026-11-01T00:00:00.000100Z"),
                        (b, "2026-11-01T00:00:00.000500Z")):
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
            db.execute("INSERT INTO revisions VALUES ('viwiki',1,?)", (stamp,))
            if path == a:
                db.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
                db.executemany("INSERT INTO metadata VALUES (?,?)", [
                    ("wiki", "viwiki"), ("start_utc", "2026-11-01T00:00:00Z"),
                    ("end_utc", "2026-11-02T00:00:00Z"), ("snapshot", "2026-10"),
                    ("source_file", "2026-10.viwiki.2026.tsv.bz2")])
            else:
                db.execute("CREATE TABLE run (wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
                db.execute("INSERT INTO run VALUES (?,?,?,?,?)", ("viwiki", "2026-11-01T00:00:00Z",
                           "2026-11-02T00:00:00Z", 1, 0))
    result = compare(a, b, "viwiki", datetime(2026, 11, 1, 0, 0, 0, 400, tzinfo=timezone.utc),
                     datetime(2026, 11, 1, 0, 0, 1, tzinfo=timezone.utc))
    assert result["snapshot"] == 0
    assert result["bridge"] == 1
    assert result["timestamp_mismatch"] == 1
