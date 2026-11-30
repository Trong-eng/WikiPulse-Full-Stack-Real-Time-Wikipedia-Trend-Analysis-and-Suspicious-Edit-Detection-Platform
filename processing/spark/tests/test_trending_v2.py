"""Golden tests for independent per-page minutes and long trend windows."""

from datetime import datetime, timedelta, timezone

import pytest

from processing.spark.tests.test_week_two import analytics, config, sample


@pytest.mark.spark
def test_page_minutes_are_sparse_independent_and_only_count_edits(spark):
    _, silver = sample(spark)
    frame = analytics().page_activity_windows(silver, "10 minutes")
    rows = {(r.wiki, r.page_key, r.window_start): r for r in frame.collect()}
    assert len(rows) == 5
    for minute in (0, 1, 2):
        row = rows[("enwiki", "10", datetime(2026, 1, 1, 0, minute))]
        assert row.edit_count == 1
        assert row.window_end - row.window_start == timedelta(minutes=1)
    assert rows[("viwiki", "title:Beta", datetime(2026, 1, 1, 0, 1))].edit_count == 1
    assert {"user", "user_hash", "comment", "raw_payload"}.isdisjoint(frame.columns)


@pytest.mark.spark
@pytest.mark.parametrize("duration", [15, 30, 60])
def test_long_trends_recompute_distinct_editors_and_absolute_score(spark, duration):
    _, silver = sample(spark)
    frame = analytics().trend_windows_v2(silver, "10 minutes", config(), duration)
    rows = frame.filter("window_start = TIMESTAMP '2026-01-01 00:00:00'").collect()
    alpha = next(r for r in rows if r.wiki == "enwiki" and r.page_key == "10")
    assert alpha.window_end - alpha.window_start == timedelta(minutes=duration)
    assert alpha.duration_minutes == duration
    assert alpha.edit_count == 3
    assert alpha.unique_editors == 2
    assert alpha.abs_byte_delta == 600
    assert alpha.trend_score == pytest.approx(0.07)
    assert {"user", "user_hash", "comment", "raw_payload"}.isdisjoint(frame.columns)


def test_v2_writer_streams_utc_rows_and_is_replay_safe():
    from processing.spark.wikipulse.sinks import TrendingV2BatchWriter

    class Row(dict):
        def asDict(self, recursive=False):
            return dict(self)

    class Batch:
        def toLocalIterator(self):
            yield Row(window_start=datetime(2026, 1, 1), edit_count=1)

    class Store:
        def __init__(self):
            self.minute, self.trends = [], []

        def upsert_page_activity(self, rows):
            self.minute.extend(rows)

        def upsert_trends_v2(self, rows):
            self.trends.extend(rows)

    store = Store()
    writer = TrendingV2BatchWriter(store)
    writer.write_page_activity_batch(Batch(), 1)
    writer.write_page_activity_batch(Batch(), 1)
    writer.write_trends_v2_batch(Batch(), 1)
    assert store.minute[0] == store.minute[1] == store.trends[0]
    assert store.minute[0]["window_start"].tzinfo is timezone.utc
    with pytest.raises(ValueError, match="upsert_page_activity"):
        TrendingV2BatchWriter(object())


@pytest.mark.spark
@pytest.mark.parametrize("kind", ["minute", "60m"])
def test_v2_checkpoint_recovers_new_input_and_rejects_expired_late_events(spark, tmp_path, kind):
    from processing.spark.tests.test_transformations import (
        event,
        kafka_rows,
        settings,
        transformations,
    )
    from processing.spark.wikipulse.sinks import TrendingV2BatchWriter

    transform = transformations()
    source = tmp_path / "silver"
    batches = []

    def publish(identifier, timestamp):
        payload = event(meta={"id": identifier, "dt": timestamp}, user=identifier)
        transform.normalize_events(transform.parse_events(kafka_rows(spark, [payload])), settings())\
            .write.mode("append").parquet(str(source))

    class Store:
        def upsert_page_activity(self, rows):
            batches.append(list(rows))

        def upsert_trends_v2(self, rows):
            batches.append(list(rows))

    writer = TrendingV2BatchWriter(Store())

    def process():
        stream = spark.readStream.schema(transform.SILVER_SCHEMA).parquet(str(source))
        if kind == "minute":
            frame = analytics().page_activity_windows(stream, "10 minutes")
            callback = writer.write_page_activity_batch
        else:
            frame = analytics().trend_windows_v2(stream, "10 minutes", config(), 60)
            callback = writer.write_trends_v2_batch
        query = (frame.writeStream.outputMode("update").foreachBatch(callback)
                 .option("checkpointLocation", str(tmp_path / "checkpoint"))
                 .trigger(availableNow=True).start())
        try:
            assert query.awaitTermination(120)
            assert query.exception() is None
        finally:
            query.stop()

    target = datetime(2026, 1, 1, 0, 4 if kind == "minute" else 0, tzinfo=timezone.utc)

    def target_counts():
        return [row["edit_count"] for batch in batches for row in batch
                if row["wiki"] == "enwiki" and row["page_key"] == "10"
                and row["window_start"] == target]

    publish("first", "2026-01-01T00:04:30Z")
    process()
    assert target_counts() == [1]
    publish("late-open", "2026-01-01T00:04:20Z")
    process()  # The checkpoint is recovered, then a new file updates the same key.
    assert target_counts() == [1, 2]
    publish("advance", "2026-01-01T01:11:00Z")
    process()
    publish("too-late", "2026-01-01T00:04:25Z")
    process()
    assert target_counts() == [1, 2]


def test_v2_configuration_is_explicit_and_legacy_mode_remains_available():
    from processing.spark.wikipulse.analytics_queries import (
        parse_trending_v2_enabled,
        validate_v2_sink,
    )

    assert parse_trending_v2_enabled(None) is False
    assert parse_trending_v2_enabled("0") is False
    assert parse_trending_v2_enabled("1") is True
    with pytest.raises(ValueError, match="SPARK_TRENDING_V2_ENABLED"):
        parse_trending_v2_enabled("maybe")
    assert validate_v2_sink("parquet", None, True) is None
    assert validate_v2_sink("cassandra", object(), False) is None
    with pytest.raises(ValueError, match="upsert_page_activity"):
        validate_v2_sink("cassandra", object(), True)


@pytest.mark.spark
@pytest.mark.parametrize("kind", ["minute", "60m"])
def test_streaming_checkpoints_restart_with_absolute_totals(spark, tmp_path, kind):
    from processing.spark.wikipulse.sinks import TrendingV2BatchWriter
    from processing.spark.wikipulse.transformations import SILVER_SCHEMA

    _, silver = sample(spark)
    source = tmp_path / "silver"
    silver.write.mode("append").parquet(str(source))
    stream = spark.readStream.schema(SILVER_SCHEMA).parquet(str(source))
    batches = []

    class Store:
        def upsert_page_activity(self, rows):
            batches.append(list(rows))

        def upsert_trends_v2(self, rows):
            batches.append(list(rows))

    writer = TrendingV2BatchWriter(Store())
    if kind == "minute":
        frame = analytics().page_activity_windows(stream, "10 minutes")
        callback = writer.write_page_activity_batch
    else:
        frame = analytics().trend_windows_v2(stream, "10 minutes", config(), 60)
        callback = writer.write_trends_v2_batch

    def start():
        return (frame.writeStream.outputMode("update").foreachBatch(callback)
                .option("checkpointLocation", str(tmp_path / "checkpoint"))
                .trigger(processingTime="1 second").start())

    query = start()
    try:
        query.processAllAvailable()
        assert query.exception() is None
    finally:
        query.stop()
    first = [row for batch in batches for row in batch]
    assert first
    alpha = [row for row in first if row["wiki"] == "enwiki" and row["page_key"] == "10"]
    assert alpha and max(row["edit_count"] for row in alpha) == (1 if kind == "minute" else 3)
    before = len(batches)
    query = start()
    try:
        query.processAllAvailable()
        assert query.exception() is None
        assert len(batches) == before
    finally:
        query.stop()


@pytest.mark.spark
def test_v2_orchestrator_uses_independent_checkpoints_and_parquet_paths(spark, monkeypatch, tmp_path):
    from types import SimpleNamespace

    from pyspark.sql import functions as F

    from processing.spark.wikipulse import analytics as implementation
    from processing.spark.wikipulse.analytics_queries import start_analytics_queries

    starts = []

    class Writer:
        def __init__(self):
            self.options = {}

        def queryName(self, name):
            self.name = name
            return self

        def outputMode(self, mode):
            self.mode = mode
            return self

        def option(self, key, value):
            self.options[key] = value
            return self

        def trigger(self, **kwargs):
            return self

        def foreachBatch(self, callback):
            self.callback = callback
            return self

        def format(self, name):
            return self

        def partitionBy(self, *columns):
            return self

        def start(self):
            starts.append(self)
            return SimpleNamespace(name=self.name)

    class Frame:
        @property
        def writeStream(self):
            return Writer()

        def withColumn(self, *args):
            return self

    for name in ("trend_windows", "trend_windows_v2", "page_activity_windows", "score_events",
                 "suspicious_edits", "event_details"):
        monkeypatch.setattr(implementation, name, lambda *args: Frame())
    monkeypatch.setattr(F, "to_date", lambda *args: None)
    monkeypatch.setattr(F, "hour", lambda *args: None)
    settings = SimpleNamespace(
        data_base_path=str(tmp_path / "data"), spark_checkpoint_path=str(tmp_path / "checkpoints"),
        run_id="v2", watermark_delay="10 minutes", trigger_interval="10 seconds",
    )
    queries = []
    start_analytics_queries(Frame(), settings, queries, config=None, enable_trending_v2=True)
    expected = {"page_activity_v2", "trends_v2_15", "trends_v2_30", "trends_v2_60"}
    assert expected.issubset({query.name for query in queries})
    checkpoints = [start.options["checkpointLocation"] for start in starts]
    assert len(checkpoints) == len(set(checkpoints)) == 8
    for start in starts:
        if start.name in expected:
            assert start.mode == "update"
            assert start.callback.__self__.path.endswith(
                "page_activity_v2" if start.name == "page_activity_v2"
                else f"trends_v2/{start.name.rsplit('_', 1)[-1]}m"
            )
