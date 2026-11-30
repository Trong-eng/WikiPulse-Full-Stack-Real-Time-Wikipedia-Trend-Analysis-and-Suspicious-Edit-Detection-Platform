"""Independent analytics checkpoints downstream of persisted, deduplicated Silver."""

from processing.spark.wikipulse.paths import PipelinePaths
from processing.spark.wikipulse.sinks import (
    AnalyticsBatchWriter,
    TrendChangelogWriter,
    TrendingV2BatchWriter,
)


def validate_sink(mode, store):
    if mode not in {"parquet", "cassandra"}:
        raise ValueError("SPARK_ANALYTICS_SINK must be parquet or cassandra")
    if mode == "cassandra":
        return AnalyticsBatchWriter(store)
    return None


def parse_trending_v2_enabled(value):
    """New stateful queries remain opt-in until their resource cost is verified."""
    if value is None or value == "0":
        return False
    if value == "1":
        return True
    raise ValueError("SPARK_TRENDING_V2_ENABLED must be 0 or 1")


def validate_v2_sink(mode, store, enabled):
    if not enabled or mode == "parquet":
        return None
    if mode == "cassandra":
        return TrendingV2BatchWriter(store)
    raise ValueError("SPARK_ANALYTICS_SINK must be parquet or cassandra")


def start_analytics_queries(
    silver, settings, queries, *, config, mode="parquet", store=None, enable_trending_v2=False
):
    from pyspark.sql import functions as F

    from processing.spark.wikipulse.analytics import (
        event_details,
        page_activity_windows,
        score_events,
        suspicious_edits,
        trend_windows,
        trend_windows_v2,
    )

    writer = validate_sink(mode, store)
    v2_writer = validate_v2_sink(mode, store, enable_trending_v2)
    paths = PipelinePaths.from_settings(settings)
    trends = trend_windows(silver, settings.watermark_delay, config)
    scored = score_events(silver, config)

    def builder(frame, name, output_mode):
        return (frame.writeStream.queryName(name).outputMode(output_mode)
                .option("checkpointLocation", paths.checkpoint(name))
                .trigger(processingTime=settings.trigger_interval))

    if enable_trending_v2:
        minute = page_activity_windows(silver, settings.watermark_delay)
        v2_frames = [
            (minute, "page_activity_v2", paths.provisional_page_activity,
             v2_writer.write_page_activity_batch if v2_writer else None)
        ]
        for duration in (15, 30, 60):
            frame = trend_windows_v2(silver, settings.watermark_delay, config, duration)
            v2_frames.append((
                frame, f"trends_v2_{duration}", paths.provisional_trends_v2(duration),
                v2_writer.write_trends_v2_batch if v2_writer else None,
            ))
        for frame, name, path, callback in v2_frames:
            if callback is None:
                callback = TrendChangelogWriter(path).write_batch
            queries.append(builder(frame, name, "update").foreachBatch(callback).start())

    if writer is None:
        queries.append(builder(trends, "trends_provisional_parquet", "update")
                       .foreachBatch(TrendChangelogWriter(paths.provisional_trends).write_batch)
                       .start())
        queries.append(builder(suspicious_edits(scored), "suspicious_parquet", "append")
                       .format("parquet").option("path", paths.suspicious).start())
        queries.append(builder(event_details(scored), "events_parquet", "append")
                       .format("parquet").option("path", paths.event_details).start())
    else:
        for frame, name, output_mode, callback in (
            (trends, "trends_cassandra", "update", writer.write_trends_batch),
            (suspicious_edits(scored), "suspicious_cassandra", "append",
             writer.write_suspicious_batch),
            (event_details(scored), "events_cassandra", "append", writer.write_events_batch),
        ):
            queries.append(builder(frame, name, output_mode).foreachBatch(callback).start())
    finalized = trends.withColumn("metric_date", F.to_date("window_start")).withColumn(
        "metric_hour", F.hour("window_start")
    )
    queries.append(builder(finalized, "trends_gold", "append").format("parquet")
                   .option("path", paths.gold_trends)
                   .partitionBy("metric_date", "metric_hour", "wiki").start())
