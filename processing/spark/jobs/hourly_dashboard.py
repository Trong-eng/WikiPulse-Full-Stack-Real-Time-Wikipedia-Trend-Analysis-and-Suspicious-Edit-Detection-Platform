"""Publish hourly dashboard analytics from committed Silver Parquet."""

import argparse
import logging
import os
import time
from datetime import datetime, timedelta, timezone

from pyspark import StorageLevel
from pyspark.sql import Window, functions as F

from processing.spark.jobs.streaming_job import create_spark
from processing.spark.wikipulse.analytics import with_page_key
from processing.spark.wikipulse.paths import PipelinePaths
from processing.spark.wikipulse.scoring import DEFAULT_PATH, TREND_FEATURES, load_scoring
from wikipulse_core.config import Settings
from wikipulse_core.hourly import HOURLY_WINDOWS
from wikipulse_core.serving import CassandraActivityStore

LOGGER = logging.getLogger(__name__)
HOUR = timedelta(hours=1)


def _utc(value):
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def completed_hour(now):
    # Allow the Silver writer to flush the last microbatches before reading the hour.
    return (now - timedelta(minutes=5)).replace(minute=0, second=0, microsecond=0)


def _ranked(edits, end, scoring):
    hours = F.filter(F.array(*[F.lit(value) for value in HOURLY_WINDOWS]),
                     lambda value: F.col("hour") >= F.lit(end) - F.make_interval(hours=value))
    ranked = edits.withColumn("hours", F.explode(hours)).groupBy("hours", "page_key").agg(
        F.count("*").alias("edit_count"),
        F.approx_count_distinct("user_hash").alias("unique_editors"),
        F.coalesce(F.sum(F.abs("byte_delta")), F.lit(0)).alias("abs_byte_delta"),
        F.max(F.struct("event_time", "event_id", "page_title", "namespace")).alias("latest"),
    )
    score = sum(F.lit(scoring.trend_weights[name]) * F.least(
        F.col(name).cast("double") / F.lit(scoring.normalization_caps[name]), F.lit(1.0)
    ) for name in TREND_FEATURES)
    namespace = F.col("latest.namespace")
    buckets = F.array(F.lit("all"), F.when(namespace.isin(0, 1, 2, 3), namespace.cast("string")))
    return (ranked.withColumn("trend_score", score)
            .withColumn("bucket", F.explode(buckets)).where(F.col("bucket").isNotNull())
            .withColumn("rank", F.row_number().over(Window.partitionBy("hours", "bucket").orderBy(
                F.desc("trend_score"), F.desc("edit_count"), F.asc("page_key"))))
            .where(F.col("rank") <= 100)
            .select("hours", "bucket", "rank", "page_key", "latest.page_title", "latest.namespace",
                    *TREND_FEATURES, "trend_score"))


def _hourly_events(silver, wiki, start, end, columns):
    last = end - HOUR
    partition = (F.col("event_date").between(start.date().isoformat(), last.date().isoformat())
                 & ((F.col("event_date") != start.date().isoformat()) | (F.col("event_hour") >= start.hour))
                 & ((F.col("event_date") != last.date().isoformat()) | (F.col("event_hour") <= last.hour)))
    return (silver.where(partition & (F.col("wiki") == wiki) &
                         (F.col("event_time") >= F.lit(start)) & (F.col("event_time") < F.lit(end)))
            .select("event_id", "event_time", "event_type", "is_anonymous", "is_bot", *columns)
            .dropDuplicates(["event_id"])
            .withColumn("hour", F.date_trunc("hour", "event_time")))


def _activity_counts(events):
    edit = F.col("event_type") == "edit"
    counts = events.groupBy("hour").agg(
        F.count("*").alias("event_count"), F.count(F.when(edit, 1)).alias("edit_count"),
        F.count(F.when(F.col("event_type") == "new", 1)).alias("new_page_count"),
        F.count(F.when(edit & F.col("is_anonymous"), 1)).alias("anonymous_edit_count"),
        F.count(F.when(edit & F.col("is_bot"), 1)).alias("bot_edit_count"),
    )
    activity = []
    for row in counts.orderBy("hour").collect():
        fields = row.asDict()
        stamp = _utc(fields.pop("hour"))
        activity.append({**fields, "window_start": stamp.isoformat(),
                         "window_end": (stamp + HOUR).isoformat()})
    return activity


def _activity_history(silver, wiki, start, end, current):
    if current is None or "activity_history" not in current:
        # Bootstrap from Silver once. Subsequent runs retain the existing hourly counts.
        return _activity_counts(_hourly_events(silver, wiki, start, end, ()))
    return [row for row in current["activity_history"] + current["activity"]
            if start <= datetime.fromisoformat(row["window_start"]) < end]


def snapshot(silver, wiki, end, scoring, current=None):
    span = timedelta(hours=max(HOURLY_WINDOWS))
    start = end - span
    history = _activity_history(silver, wiki, start - span, start, current)
    events = _hourly_events(silver, wiki, start, end,
                            ("page_id", "page_title", "namespace", "user_hash", "byte_delta"))
    events.persist(StorageLevel.DISK_ONLY)
    rankings, page_activity = {}, {}
    try:
        activity = _activity_counts(events)
        edits = with_page_key(events.where(F.col("event_type") == "edit"))
        for row in _ranked(edits, end, scoring).orderBy("rank").collect():
            fields = row.asDict()
            key = f"{fields.pop('hours')}:{fields.pop('bucket')}"
            fields.pop("rank")
            rankings.setdefault(key, []).append(fields)

        page_keys = {row["page_key"] for rows in rankings.values() for row in rows}
        if page_keys:
            wanted = silver.sparkSession.createDataFrame([(key,) for key in sorted(page_keys)], ["page_key"])
            points = (edits.join(F.broadcast(wanted), "page_key")
                      .groupBy("page_key", "hour").count().orderBy("hour"))
            for row in points.collect():
                page_activity.setdefault(row.page_key, []).append({
                    "page_key": row.page_key, "window_start": _utc(row.hour).isoformat(), "edit_count": row["count"],
                })
    finally:
        events.unpersist()
    return {"end": end.isoformat(), "activity": activity, "activity_history": history,
            "rankings": rankings, "page_activity": page_activity}


def publish(spark, store, settings, end):
    # Reading the sink root uses Spark's committed FileStreamSink metadata.
    silver = spark.read.parquet(PipelinePaths.from_settings(settings).silver)
    scoring = load_scoring(os.environ.get("SPARK_SCORING_PATH", str(DEFAULT_PATH)))
    for wiki in settings.wiki_allowlist:
        current = store.get_hourly_snapshot(wiki)
        if current is not None:
            published_end = datetime.fromisoformat(current["end"])
            if published_end > end or (published_end == end and "activity_history" in current):
                continue
        payload = snapshot(silver, wiki, end, scoring, current)
        store.upsert_hourly_snapshot(wiki, payload)
        LOGGER.info("Published hourly Silver snapshot for %s ending %s (%d observed hours)",
                    wiki, end.isoformat(), len(payload["activity"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--watch", action="store_true", help="Refresh hourly while Compose is running")
    options = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    settings = Settings.from_env()
    store = CassandraActivityStore(settings)
    spark = create_spark(settings)
    last_end = None
    try:
        while True:
            end = completed_hour(datetime.now(timezone.utc))
            if end != last_end:
                try:
                    publish(spark, store, settings, end)
                    last_end = end
                except Exception:
                    if not options.watch:
                        raise
                    LOGGER.exception("Hourly Silver snapshot unavailable; will retry")
            if not options.watch:
                break
            time.sleep(60)
    finally:
        store.close()
        spark.stop()


if __name__ == "__main__":
    main()
