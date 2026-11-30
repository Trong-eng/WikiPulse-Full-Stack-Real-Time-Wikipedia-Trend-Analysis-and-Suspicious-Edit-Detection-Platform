"""Durable revision continuity: atomic progress, dedup and honest scope."""

import json
import sqlite3
from datetime import datetime

import pytest

from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore


def ts(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def row(rid, when, page=None):
    return {"revision_id": rid, "event_time": when, "page_id": page}


START = "2026-10-31T23:00:00Z"
TX = "2026-11-01T00:00:00Z"


@pytest.mark.parametrize("opt_in", [False, True])
def test_page_id_only_enrichment_below_frontier_default_rewinds(opt_in, tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite", experimental_metadata_only_page_id=opt_in) as store:
        store.bootstrap("enwiki", START, TX, [row(1, "2026-10-31T23:59:20Z")])
        before = store.db.execute("SELECT minute,count FROM minutes").fetchall()
        store.begin_reconciliation("enwiki", frontier=TX, query_start="2026-10-31T23:55:00Z",
                                   query_end="2026-11-01T00:05:00Z")
        generation = store._state("enwiki")[2]
        if opt_in:
            assert store.commit_interval("enwiki", TX, "2026-11-01T00:05:00Z",
                                         [row(1, "2026-10-31T23:59:20Z", 3)]) == {"inserted": 0, "duplicates": 1}
            assert store.frontier("enwiki")[1] == ts("2026-11-01T00:05:00Z")
            assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (0,)
        else:
            with pytest.raises(ContinuityConflict):
                store.commit_interval("enwiki", TX, "2026-11-01T00:05:00Z", [row(1, "2026-10-31T23:59:20Z", 3)])
            assert store.frontier("enwiki")[1] == ts("2026-10-31T23:59:00Z")
            assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
        assert store.db.execute("SELECT page_id FROM revisions").fetchone() == (3,)
        assert store.db.execute("SELECT minute,count FROM minutes").fetchall() == before
        assert store._state("enwiki")[2] == generation + 1


def test_opt_in_metadata_does_not_bypass_new_late_revision_rewind(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite", experimental_metadata_only_page_id=True) as store:
        store.bootstrap("enwiki", START, TX, [row(1, "2026-10-31T23:59:20Z")])
        store.begin_reconciliation("enwiki", frontier=TX, query_start="2026-10-31T23:55:00Z",
                                   query_end="2026-11-01T00:05:00Z")
        with pytest.raises(ContinuityConflict):
            store.commit_interval("enwiki", TX, "2026-11-01T00:05:00Z", [
                row(1, "2026-10-31T23:59:20Z", 3), row(2, "2026-10-31T23:58:20Z", 4)])
        assert store.frontier("enwiki")[1] == ts("2026-10-31T23:58:00Z")
        assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


def test_opt_in_conflict_rolls_back_metadata_enrichment(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite", experimental_metadata_only_page_id=True) as store:
        store.bootstrap("enwiki", START, TX, [row(1, "2026-10-31T23:59:20Z"),
                                               row(2, "2026-10-31T23:58:20Z", 4)])
        store.begin_reconciliation("enwiki", frontier=TX, query_start="2026-10-31T23:55:00Z",
                                   query_end="2026-11-01T00:05:00Z")
        before = store.db.execute("SELECT minute,count FROM minutes ORDER BY minute").fetchall()
        with pytest.raises(ContinuityConflict):
            store.commit_interval("enwiki", TX, "2026-11-01T00:05:00Z", [
                row(1, "2026-10-31T23:59:20Z", 3), row(2, "2026-10-31T23:58:20Z", 5)])
        assert store.db.execute("SELECT page_id FROM revisions WHERE revision_id=1").fetchone() == (None,)
        assert store.db.execute("SELECT minute,count FROM minutes ORDER BY minute").fetchall() == before
        assert store.frontier("enwiki")[1] == ts("2026-10-31T23:58:00Z")
        assert store.db.execute("SELECT count(*) FROM conflicts").fetchone() == (1,)
        assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)


def test_sse_then_recentchanges_idempotent_atomic_frontier(tmp_path):
    path = tmp_path / "continuity.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", START, TX, [row(1, "2026-10-31T23:30:00Z", 3)])
        store.observe("enwiki", [row(2, "2026-11-01T00:01:00Z", 4)], "sse")
        store.begin_reconciliation("enwiki", frontier=TX, query_start=TX,
                                   query_end="2026-11-01T00:05:00Z")
        assert store.commit_interval("enwiki", TX, "2026-11-01T00:05:00Z", [
            row(2, "2026-11-01T00:01:00Z"), row(3, "2026-11-01T00:02:00Z", 4),
        ]) == {"inserted": 1, "duplicates": 1}
        assert store.frontier("enwiki") == (ts(START), ts("2026-11-01T00:05:00Z"))
        assert store.revisions("enwiki", START, "2026-11-01T00:05:00Z") == 3
    with ContinuityStore(path) as store:
        assert store.revisions("enwiki", START, "2026-11-01T00:05:00Z") == 3
        assert store.frontier("enwiki")[1] == ts("2026-11-01T00:05:00Z")


@pytest.mark.parametrize("complete,missing", [(False, 0), (True, 1)])
def test_incomplete_page_or_missing_id_never_advances(tmp_path, complete, missing):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("viwiki", START, TX, [])
        store.begin_reconciliation("viwiki", frontier=TX, query_start=TX,
                                   query_end="2026-11-01T00:05:00Z")
        with pytest.raises(ValueError):
            store.commit_interval("viwiki", TX, "2026-11-01T00:05:00Z", [], complete=complete, missing=missing)
        assert store.frontier("viwiki")[1] == ts(TX)


def test_late_revision_rewinds_duplicate_does_not(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", START, TX, [row(1, "2026-10-31T23:30:00Z")])
        store.observe("enwiki", [row(1, "2026-10-31T23:30:00Z")], "sse")
        assert store.frontier("enwiki")[1] == ts(TX)
        store.observe("enwiki", [row(2, "2026-10-31T23:45:20Z")], "sse")
        assert store.frontier("enwiki")[1] == ts("2026-10-31T23:45:00Z")


def test_scope_segments_cut_at_tx_and_observed_minute(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", START, "2026-11-01T00:00:20Z", [])
        store.observe("enwiki", [row(2, "2026-11-01T00:00:30Z")], "sse")
        result = store.read("enwiki", "2026-11-01T00:00:00Z", "2026-11-01T00:02:00Z",
                            "2026-11-01T00:02:00Z")
        assert [(x["start"], x["end"], x["status"]) for x in result["segments"]] == [
            ("2026-11-01T00:00:00Z", "2026-11-01T00:00:20Z", "full"),
            ("2026-11-01T00:00:20Z", "2026-11-01T00:01:00Z", "data"),
            ("2026-11-01T00:01:00Z", "2026-11-01T00:02:00Z", "gap")]
        with pytest.raises(ValueError):
            store.read("enwiki", START, TX, "2026-10-31T23:59:00Z")


def test_observation_before_partial_frontier_does_not_mark_after_frontier_as_data(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", START, "2026-11-01T00:00:30Z", [
            row(1, "2026-11-01T00:00:10Z"),
        ])
        result = store.read("enwiki", "2026-11-01T00:00:30Z", "2026-11-01T00:01:00Z",
                            "2026-11-01T00:01:00Z")
        assert result["revision_count"] == 0
        assert result["segments"] == [{"start": "2026-11-01T00:00:30Z",
                                       "end": "2026-11-01T00:01:00Z", "status": "gap"}]


def test_partial_query_does_not_use_observation_outside_requested_interval(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", START, TX, [])
        store.observe("enwiki", [row(1, "2026-11-01T00:00:10Z")], "sse")
        result = store.read("enwiki", "2026-11-01T00:00:30Z", "2026-11-01T00:01:00Z",
                            "2026-11-01T00:01:00Z")
        assert result["revision_count"] == 0
        assert result["segments"][0]["status"] == "gap"


@pytest.mark.parametrize("start,end,status,count", [
    ("00:00:00", "00:00:30", "gap", 0),
    ("00:00:00", "00:00:31", "data", 1),
    ("00:00:30", "00:01:00", "data", 1),
    ("00:00:31", "00:01:00", "gap", 0),
    ("00:00:00", "00:01:00", "data", 1),
])
def test_partial_minute_uses_events_inside_exact_half_open_interval(tmp_path, start, end, status, count):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", START, TX, [])
        store.observe("enwiki", [row(1, "2026-11-01T00:00:30Z")], "sse")
        result = store.read("enwiki", f"2026-11-01T{start}Z", f"2026-11-01T{end}Z",
                            "2026-11-01T00:01:00Z")
        assert result["revision_count"] == count
        assert result["segments"][0]["status"] == status


@pytest.mark.parametrize("period", ["day", "week", "month"])
def test_series_marks_bucket_mixed_if_full_and_gap_coexist(tmp_path, period):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", "2026-11-01T00:00:00Z", "2026-11-01T12:00:00Z", [
            row(1, "2026-11-01T01:00:00Z"),
        ])
        result = store.series("enwiki", "2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z",
                              "2026-11-02T00:00:00Z", period=period)
        assert result["revision_count"] == 1
        assert result["data"][0]["revision_count"] is None
        assert result["data"][0]["observed_revision_count"] == 1
        assert result["data"][0]["coverage"] == "gap"


def test_series_mixed_data_and_gap_retains_observed_counts(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", START, TX, [row(1, "2026-10-31T23:59:00Z")])
        store.observe("enwiki", [row(2, "2026-11-01T00:00:30Z")], "sse")
        result = store.series("enwiki", "2026-10-31T23:59:00Z", "2026-11-01T00:02:00Z",
                              "2026-11-01T00:02:00Z", period="week")
        assert [s["status"] for s in result["segments"]] == ["full", "data", "gap"]
        assert result["data"][0]["coverage"] == "gap"
        assert result["data"][0]["revision_count"] is None
        assert result["data"][0]["observed_revision_count"] == result["revision_count"] == 2


def test_conflicting_timestamp_persists_and_blocks_progress(tmp_path):
    with ContinuityStore(tmp_path / "c.sqlite") as store:
        store.bootstrap("enwiki", START, TX, [row(1, "2026-10-31T23:30:00Z")])
        with pytest.raises(ContinuityConflict):
            store.observe("enwiki", [row(1, "2026-10-31T23:31:00Z")], "rc")
        assert store.frontier("enwiki")[1] == ts("2026-10-31T23:30:00Z")
        store.begin_reconciliation("enwiki", frontier="2026-10-31T23:30:00Z",
                                   query_start="2026-10-31T23:30:00Z", query_end=TX)
        with pytest.raises(ContinuityConflict):
            store.commit_interval("enwiki", "2026-10-31T23:30:00Z", TX, [])


def test_kafka_offsets_commit_atomically_and_reject_skips(tmp_path):
    path = tmp_path / "c.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", START, TX, [])
        store.apply_kafka([{**row(9, "2026-11-01T00:01:00Z"), "wiki": "enwiki"}],
                          topic="raw", partition=0, start_offset=10, end_offset=11)
        assert store.kafka_offset("raw", 0) == 11
        with pytest.raises(ValueError):
            store.apply_kafka([], topic="raw", partition=0, start_offset=12, end_offset=13)
    with ContinuityStore(path) as store:
        assert store.kafka_offset("raw", 0) == 11
        assert store.revisions("enwiki", START, "2026-11-01T00:05:00Z") == 1


def snapshot(path, start, end, rows):
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT)")
        connection.execute("CREATE TABLE revisions(wiki TEXT,revision_id INTEGER,"
                           "event_time TEXT,page_id INTEGER)")
        connection.executemany("INSERT INTO metadata VALUES(?,?)", {
            "wiki": "enwiki", "partition_bounds": "nominal", "source_sha256": "a" * 64,
            "snapshot": "2026-10", "start_utc": start, "end_utc": end,
            "counts": json.dumps({"inserted": len(rows)}),
        }.items())
        connection.executemany("INSERT INTO revisions VALUES(?,?,?,?)", rows)
    return path


def snapshot_receipt(path):
    import hashlib
    from contextlib import closing

    with closing(sqlite3.connect(path)) as db:
        metadata = dict(db.execute("SELECT key,value FROM metadata"))
        count = db.execute("SELECT count(*) FROM revisions").fetchone()[0]
    return {path.stem: {"result": "PASS", "manifest": {
        "source_kind": "snapshot", "wiki": metadata["wiki"], "snapshot": metadata["snapshot"],
        "start_utc": metadata["start_utc"], "end_utc": metadata["end_utc"],
        "source_sha256": metadata["source_sha256"], "rows": count,
        "source_index_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    }}}


def test_bootstrap_sources_imports_adjacent_partitions_readonly_and_clips_scope(tmp_path):
    first = snapshot(tmp_path / "first.sqlite", "2026-10-30T00:00:00Z", START, [
        ("enwiki", 1, "2026-10-30T00:00:00Z", 2),
    ])
    second = snapshot(tmp_path / "second.sqlite", START, TX, [
        ("enwiki", 2, "2026-10-31T23:30:00+00:00", 3),
        ("enwiki", 3, TX, 3),
    ])
    original = second.read_bytes()
    with ContinuityStore(tmp_path / "canonical.sqlite") as store:
        store.bootstrap_sources("enwiki", START, TX, [first, second],
                                receipts={**snapshot_receipt(first), **snapshot_receipt(second)})
        assert store.frontier("enwiki") == (ts(START), ts(TX))
        assert store.revisions("enwiki", START, TX) == 1
        assert store.read("enwiki", START, TX, TX)["revision_count"] == 1
    assert second.read_bytes() == original


def test_failed_snapshot_import_rolls_back_entire_bootstrap(tmp_path):
    source = snapshot(tmp_path / "bad.sqlite", START, TX, [
        ("enwiki", 2, "2026-10-31T23:30:00Z", 3),
        ("enwiki", -4, "2026-10-31T23:31:00Z", 3),
    ])
    with ContinuityStore(tmp_path / "canonical.sqlite") as store:
        with pytest.raises(ValueError):
            store.bootstrap_sources("enwiki", START, TX, [source], receipts=snapshot_receipt(source))
        with pytest.raises(KeyError):
            store.frontier("enwiki")
        assert store.revisions("enwiki", START, TX) == 0


def test_invalid_kafka_batch_preserves_rows_frontier_and_offset(tmp_path):
    with ContinuityStore(tmp_path / "canonical.sqlite") as store:
        store.bootstrap("enwiki", START, TX, [])
        store.apply_kafka([], topic="raw", partition=0, start_offset=10, end_offset=10)
        with pytest.raises(ValueError):
            store.apply_kafka([
                {**row(1, "2026-10-31T23:30:00Z"), "wiki": "enwiki"},
                {**row(-2, "2026-11-01T00:01:00Z"), "wiki": "enwiki"},
            ], topic="raw", partition=0, start_offset=10, end_offset=12)
        assert store.kafka_offset("raw", 0) == 10
        assert store.frontier("enwiki")[1] == ts(TX)
        assert store.revisions("enwiki", START, TX) == 0


def test_readonly_missing_database_and_competing_writer(tmp_path):
    path = tmp_path / "missing" / "canonical.sqlite"
    with pytest.raises(ValueError):
        ContinuityStore(path, readonly=True)
    assert not path.parent.exists()
    with ContinuityStore(path) as writer:
        writer.bootstrap("enwiki", START, TX, [])
        with pytest.raises(ValueError, match="writer"):
            ContinuityStore(path)
        with ContinuityStore(path, readonly=True) as reader:
            assert reader.frontier("enwiki") == (ts(START), ts(TX))


def test_series_distinguishes_full_zero_from_unknown_gap(tmp_path):
    with ContinuityStore(tmp_path / "canonical.sqlite") as store:
        store.bootstrap("enwiki", "2026-10-30T00:00:00Z", TX, [])
        result = store.series("enwiki", "2026-10-30T00:00:00Z", "2026-11-02T00:00:00Z",
                              "2026-11-02T00:00:00Z")
        assert [entry["revision_count"] for entry in result["data"]] == [0, 0, None]


def test_series_count_work_does_not_scale_with_revisions_in_complete_minutes(tmp_path):
    with ContinuityStore(tmp_path / "canonical.sqlite") as store:
        store.bootstrap("enwiki", START, TX, (
            row(revision, "2026-10-31T23:00:30Z") for revision in range(1, 5001)
        ))
        store.bootstrap("viwiki", START, TX, [
            {**row(1, "2026-10-31T23:00:30Z"), "wiki": "viwiki"}
        ])
        steps = 0

        def limit_work():
            nonlocal steps
            steps += 1
            return steps > 60

        store.db.set_progress_handler(limit_work, 100)
        try:
            result = store.series("enwiki", START, TX, TX)
        except sqlite3.OperationalError as error:
            pytest.fail(f"Range count exceeds SQLite work budget: {error}")
        finally:
            store.db.set_progress_handler(None, 0)
        assert result["revision_count"] == 5000
        assert [entry["revision_count"] for entry in result["data"]] == [5000]


@pytest.mark.parametrize("start,end,expected", [
    ("23:00:00", "23:02:00", 6),
    ("23:00:10.250000", "23:01:00.250000", 3),
    ("23:00:10.250000", "23:00:59.750000", 1),
    ("23:00:00.000001", "23:01:59.750000", 4),
    ("23:00:59.750000", "23:01:00", 1),
    ("23:02:00", "23:03:00", 1),
])
def test_revision_count_preserves_exact_partial_minute_bounds(tmp_path, start, end, expected):
    stamps = ["23:00:00", "23:00:10.250000", "23:00:59.750000", "23:01:00",
              "23:01:00.250000", "23:01:59.750000", "23:02:00"]
    with ContinuityStore(tmp_path / "canonical.sqlite") as store:
        store.bootstrap("enwiki", START, TX, [
            row(revision, f"2026-10-31T{stamp}Z")
            for revision, stamp in enumerate(stamps, start=1)
        ])
        assert store.revisions("enwiki", f"2026-10-31T{start}Z", f"2026-10-31T{end}Z") == expected


def test_standalone_revision_count_uses_one_snapshot_during_concurrent_commit(tmp_path):
    path = tmp_path / "canonical.sqlite"
    with ContinuityStore(path) as writer:
        writer.bootstrap("enwiki", START, TX, [])
        with ContinuityStore(path, readonly=True) as reader:
            inserted = False

            def commit_between_counts(statement):
                nonlocal inserted
                if not inserted and statement.startswith("SELECT count(*) FROM revisions"):
                    inserted = True
                    writer.observe("enwiki", [
                        row(1, "2026-10-31T23:00:30Z"),
                        row(2, "2026-10-31T23:01:30Z"),
                    ], "sse")

            reader.db.set_trace_callback(commit_between_counts)
            assert reader.revisions("enwiki", "2026-10-31T23:00:15Z", "2026-10-31T23:02:00Z") == 0
            reader.db.set_trace_callback(None)
            assert inserted
            assert reader.revisions("enwiki", "2026-10-31T23:00:15Z", "2026-10-31T23:02:00Z") == 2


def test_recentchanges_outside_upper_bound_rolls_back(tmp_path):
    with ContinuityStore(tmp_path / "canonical.sqlite") as store:
        store.bootstrap("enwiki", START, TX, [])
        store.begin_reconciliation("enwiki", frontier=TX, query_start=TX,
                                   query_end="2026-11-01T00:05:00Z")
        with pytest.raises(ValueError):
            store.commit_interval("enwiki", TX, "2026-11-01T00:05:00Z", [
                row(1, "2026-11-01T00:10:00Z"),
            ])
        assert store.frontier("enwiki")[1] == ts(TX)


@pytest.mark.parametrize("via_kafka", [False, True])
def test_conflict_retains_earliest_late_correction_and_does_not_count_it_as_full(tmp_path, via_kafka):
    path = tmp_path / "canonical.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", START, TX, [row(1, "2026-10-31T23:50:00Z")])
        events = [row(2, "2026-10-31T23:10:10Z"), row(1, "2026-10-31T23:51:00Z")]
        with pytest.raises(ContinuityConflict):
            if via_kafka:
                store.apply_kafka([{**entry, "wiki": "enwiki"} for entry in events],
                                  topic="raw", partition=0, start_offset=10, end_offset=12)
            else:
                store.observe("enwiki", events, "sse")
        assert store.frontier("enwiki")[1] == ts("2026-10-31T23:10:00Z")
        assert store.kafka_offset("raw", 0) is None
    with ContinuityStore(path, readonly=True) as store:
        with pytest.raises(ContinuityConflict):
            store.read("enwiki", START, TX, TX)
        with pytest.raises(ContinuityConflict):
            store.series("enwiki", START, TX, TX)
