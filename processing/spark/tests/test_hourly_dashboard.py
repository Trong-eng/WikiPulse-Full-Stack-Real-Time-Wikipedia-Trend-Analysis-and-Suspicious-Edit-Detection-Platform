from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession

from processing.spark.jobs.hourly_dashboard import _activity_history, snapshot
from processing.spark.wikipulse.scoring import load_scoring


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        yield session
    finally:
        session.stop()


def test_silver_hourly_counts_and_distinct_editors_across_midnight(spark):
    end = datetime(2026, 12, 5, 1, tzinfo=timezone.utc)
    for wiki in ("enwiki", "viwiki"):
        def event(id, minutes, actor, *, ns=0, kind="edit", page=1):
            stamp = end - timedelta(minutes=minutes)
            return (id, stamp, stamp.date().isoformat(), stamp.hour, wiki, kind, True, False,
                    page, f"Page {page}", ns, actor, -100)
        rows = [event("first", 75, "hash-one"), event("second", 40, "hash-one"),
                event("third", 10, "hash-two"), event("created", 20, "hash-three", kind="new"),
                event("talk", 15, "hash-three", ns=1, page=2),
                event("older", 180, "hash-four"), event("excluded", 0, "hash-five"),
                event("before-day", 25 * 60, "hash-four"),
                event("before-day", 25 * 60, "hash-four"),
                event("at-48-hours", 48 * 60, "hash-four"),
                event("outside", 48 * 60 + 1, "hash-four")]
        frame = spark.createDataFrame(rows, """event_id string, event_time timestamp, event_date string,
            event_hour int, wiki string, event_type string, is_anonymous boolean, is_bot boolean,
            page_id long, page_title string, namespace int, user_hash string, byte_delta long""")
        result = snapshot(frame, wiki, end, load_scoring())
        assert len(result["activity"]) == 3
        assert [row["window_start"] for row in result["activity_history"]] == [
            (end - timedelta(hours=hours)).isoformat() for hours in (48, 25)
        ]
        assert [row["event_count"] for row in result["activity_history"]] == [1, 1]
        assert sum(row["event_count"] for row in result["activity"]) == 6
        assert sum(row["new_page_count"] for row in result["activity"]) == 1
        ranked = result["rankings"]["2:all"][0]
        assert ranked["edit_count"] == 3 and ranked["unique_editors"] == 2
        assert ranked["abs_byte_delta"] == 300
        assert result["rankings"]["4:all"][0]["edit_count"] == 4
        assert [row["page_key"] for row in result["rankings"]["2:1"]] == ["2"]
        assert [row["edit_count"] for row in result["page_activity"]["1"]] == [1, 1, 2]
        assert "hash-one" not in str(result)


def test_prior_hourly_counts_move_into_history_and_age_out():
    end = datetime(2026, 12, 5, 1, tzinfo=timezone.utc)
    day, hour = timedelta(days=1), timedelta(hours=1)

    def row(stamp):
        return {"window_start": stamp.isoformat(), "event_count": 1}

    current = {"activity_history": [row(end - 2 * day), row(end - 2 * day + hour)],
               "activity": [row(end - day), row(end - day + hour)]}
    assert _activity_history(None, "enwiki", end - 2 * day + hour, end - day + hour, current) == [
        row(end - 2 * day + hour), row(end - day),
    ]
