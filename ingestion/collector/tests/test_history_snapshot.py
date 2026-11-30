import bz2
import hashlib
import sqlite3
from datetime import datetime, timezone

import pytest

from ingestion.collector.app.history_snapshot import SnapshotError, ingest_snapshot, main


def row(revision, when="2026-10-30 12:00:00.0", entity="revision", kind="create",
        deleted="false", hidden=""):
    values = [""] * 78
    for i, value in {0: "viwiki", 2: entity, 3: kind, 4: when, 8: "private-user",
                     28: "7", 60: str(revision), 63: hidden, 70: deleted}.items():
        values[i] = value
    return "\t".join(values) + "\n"


def test_filters_history_and_does_not_persist_identifiers(tmp_path):
    source, db = tmp_path / "input.tsv.bz2", tmp_path / "output.sqlite"
    contents = (row(11) + row(11) + row(12, hidden="user") + row(13, deleted="true")
                + row(14, entity="page") + row(15, when="2026-09-01 00:00:00.0"))
    source.write_bytes(bz2.compress(contents.encode()))
    result = ingest_snapshot(source, db, "viwiki", "2026-10",
                             datetime(2026, 10, 1, tzinfo=timezone.utc),
                             datetime(2026, 11, 1, tzinfo=timezone.utc))
    assert result["inserted"] == 1
    assert result["duplicates"] == 1
    assert result["excluded_hidden"] == 2
    with sqlite3.connect(db) as connection:
        assert connection.execute("select wiki, revision_id, page_id from revisions").fetchall() == [
            ("viwiki", 11, 7)
        ]
        metadata = dict(connection.execute("select key,value from metadata"))
    assert metadata["source_sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()
    assert b"private-user" not in db.read_bytes()


def test_malformed_row_rolls_back_instead_of_publishing_partial_output(tmp_path):
    source, db = tmp_path / "input.tsv.bz2", tmp_path / "output.sqlite"
    source.write_bytes(bz2.compress((row(11) + "short\trow\n").encode()))
    with pytest.raises(SnapshotError):
        ingest_snapshot(source, db, "viwiki", "2026-10",
                        datetime(2026, 10, 1, tzinfo=timezone.utc),
                        datetime(2026, 11, 1, tzinfo=timezone.utc))
    if db.exists():
        with sqlite3.connect(db) as connection:
            assert connection.execute("select count(*) from revisions").fetchone()[0] == 0


def test_existing_target_is_never_overwritten(tmp_path):
    source, db = tmp_path / "input.tsv.bz2", tmp_path / "output.sqlite"
    source.write_bytes(bz2.compress(row(11).encode()))
    db.write_bytes(b"keep")
    with pytest.raises(FileExistsError):
        ingest_snapshot(source, db, "viwiki", "2026-10",
                        datetime(2026, 10, 1, tzinfo=timezone.utc),
                        datetime(2026, 11, 1, tzinfo=timezone.utc))
    assert db.read_bytes() == b"keep"


def test_conflicting_duplicate_rolls_back(tmp_path):
    source, db = tmp_path / "input.tsv.bz2", tmp_path / "output.sqlite"
    source.write_bytes(bz2.compress((row(11) + row(11, when="2026-10-30 13:00:00.0")).encode()))
    with pytest.raises(SnapshotError, match="conflicting"):
        ingest_snapshot(source, db, "viwiki", "2026-10",
                        datetime(2026, 10, 1, tzinfo=timezone.utc),
                        datetime(2026, 11, 1, tzinfo=timezone.utc))


def test_cli_uses_dotenv_lookback_when_start_omitted(tmp_path, monkeypatch):
    source, db = tmp_path / "input.tsv.bz2", tmp_path / "output.sqlite"
    source.write_bytes(bz2.compress(row(11).encode()))
    (tmp_path / ".env").write_text("HISTORY_LOOKBACK_MONTHS=1\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("HISTORY_LOOKBACK_MONTHS", raising=False)
    monkeypatch.setattr("sys.argv", ["history_snapshot", "--source", str(source), "--output",
                                    str(db), "--wiki", "viwiki", "--snapshot", "2026-10",
                                    "--end", "2026-11-30T00:00:00Z"])
    main()
    with sqlite3.connect(db) as connection:
        start = connection.execute("select value from metadata where key='start_utc'").fetchone()[0]
    assert start == "2026-10-30T00:00:00+00:00"


def test_offset_timestamp_is_converted_to_utc(tmp_path):
    source, db = tmp_path / "input.tsv.bz2", tmp_path / "output.sqlite"
    source.write_bytes(bz2.compress(row(11, when="2026-10-30 12:00:00+07:00").encode()))
    ingest_snapshot(source, db, "viwiki", "2026-10",
                    datetime(2026, 10, 1, tzinfo=timezone.utc),
                    datetime(2026, 11, 1, tzinfo=timezone.utc))
    with sqlite3.connect(db) as connection:
        timestamp = connection.execute("select event_time from revisions").fetchone()[0]
    assert timestamp == "2026-10-30T05:00:00Z"


def test_snapshot_metadata_is_limited_to_actual_partition(tmp_path):
    source = tmp_path / "2026-10.viwiki.2026.tsv.bz2"
    output = tmp_path / "out.sqlite"
    source.write_bytes(bz2.compress(row(11).encode()))
    ingest_snapshot(source, output, "viwiki", "2026-10",
                    datetime(2025, 11, 1, tzinfo=timezone.utc),
                    datetime(2026, 11, 1, tzinfo=timezone.utc))
    with sqlite3.connect(output) as db:
        meta = dict(db.execute("SELECT key,value FROM metadata"))
    assert meta["start_utc"] == "2026-01-01T00:00:00+00:00"
    assert meta["requested_start_utc"] == "2025-11-01T00:00:00+00:00"
    assert meta["coverage"] == "unverified"
