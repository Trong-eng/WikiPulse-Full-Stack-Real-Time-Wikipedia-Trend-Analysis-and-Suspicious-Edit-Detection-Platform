"""Điểm vào collector LIVE của Thành."""

import argparse
import json
import logging
import os
import signal
import sys
import threading
from pathlib import Path

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError
from wikipulse_core.config import Settings
from wikipulse_core.logging import configure_logging

from ingestion.collector.app.checkpoint import Checkpoint, CheckpointError
from ingestion.collector.app.collector import (
    Collector,
    PermanentStreamError,
    PublishFailure,
    run_collector,
)
from ingestion.collector.app.history_ack_retention import AckRetention
from ingestion.collector.app.history_live_observations import LiveObservations
from ingestion.collector.app.recording import Recorder, RecordingError

logger = logging.getLogger(__name__)
DEFAULT_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
CHECKPOINT_FAILURE_REASONS = {
    'source observation failed': 'source_observation_failed',
    'acknowledgement telemetry unavailable': 'ack_telemetry_unavailable',
    'invalid acknowledgement telemetry': 'invalid_ack_telemetry',
    'nonmonotonic acknowledgement': 'nonmonotonic_ack',
    'acknowledgement metadata unavailable': 'ack_metadata_unavailable',
    'acknowledgement telemetry marker unavailable': 'ack_marker_unavailable',
    'Checkpoint write failed': 'checkpoint_write_failed',
    'Checkpoint failed': 'checkpoint_already_failed',
    'stale epoch': 'stale_epoch',
    'observations closed': 'observations_closed',
    'epoch write failed': 'epoch_write_failed',
    'observations write failed': 'observations_write_failed',
}


def main(argv=()):
    configure_logging("collector")
    parser = argparse.ArgumentParser(description="Collect LIVE recent changes")
    parser.add_argument("--record", type=Path)
    parser.add_argument("--checkpoint", type=Path)
    parser.add_argument("--live-observations", type=Path)
    parser.add_argument("--ack-prefix-telemetry", action="store_true")
    parser.add_argument("--ack-prefix-flush-seconds", type=int, choices=range(61), default=0,
                        metavar="0..60")
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code)
    if args.ack_prefix_flush_seconds and not args.ack_prefix_telemetry:
        logger.error('ack_batch_requires_telemetry')
        return 2
    if args.ack_prefix_telemetry and args.live_observations is None:
        logger.error('telemetry_requires_observations')
        return 2
    root = Path(__file__).resolve().parents[3]
    record_root = root / "artifacts" / "recordings"
    if args.record is not None:
        try:
            record_root.resolve().relative_to(root)
            args.record.resolve().relative_to(record_root.resolve())
        except (ValueError, OSError):
            logger.error("invalid_record_path")
            return 2
    try:
        settings = Settings.from_env()
    except (TypeError, ValueError):
        logger.error("invalid_configuration")
        return 2
    if settings.pipeline_mode != "LIVE":
        logger.error("collector_requires_live_mode")
        return 2
    url = os.environ.get("WIKIMEDIA_STREAM_URL", DEFAULT_URL)
    if not url.startswith(("http://", "https://")):
        logger.error("invalid_stream_url")
        return 2
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda _signum, _frame: stop.set())
    try:
        checkpoint = Checkpoint(args.checkpoint, source=url,
                                broker=settings.kafka_bootstrap_servers,
                                topic=settings.kafka_raw_topic, run_id=settings.run_id
                                ) if args.checkpoint is not None else None
    except CheckpointError:
        logger.error('checkpoint_unavailable')
        return 2
    try:
        observations = (LiveObservations(args.live_observations, source=url,
                                         broker=settings.kafka_bootstrap_servers,
                                         topic=settings.kafka_raw_topic, run_id=settings.run_id,
                                         ack_telemetry=args.ack_prefix_telemetry,
                                         ack_flush_seconds=args.ack_prefix_flush_seconds)
                        if args.live_observations is not None else None)
    except CheckpointError:
        if checkpoint is not None:
            checkpoint.close()
        logger.error('observations_unavailable')
        return 2
    try:
        producer = KafkaProducer(bootstrap_servers=settings.kafka_bootstrap_servers,
                                 acks="all", retries=5, max_block_ms=1000)
    except KafkaError:
        logger.error("kafka_unavailable")
        if checkpoint is not None:
            checkpoint.close()
        if observations is not None:
            observations.close()
        return 3
    try:
        recorder = Recorder(args.record, record_root) if args.record is not None else None
    except RecordingError:
        logger.error("recording_create_failed")
        try:
            producer.close(timeout=5)
        except Exception:
            logger.error('kafka_close_failed')
        finally:
            if checkpoint is not None:
                checkpoint.close()
            if observations is not None:
                observations.close()
        return 2
    retention = None
    proofs = (os.getenv("COLLECTOR_ACK_PRUNE_ENWIKI"), os.getenv("COLLECTOR_ACK_PRUNE_VIWIKI"))
    if args.ack_prefix_flush_seconds and all(proofs):
        try:
            retention = AckRetention(observations, *(json.loads(proof) for proof in proofs))
        except ValueError:
            logger.warning("ack_prune skipped=invalid_configuration")
    collector = Collector(producer, settings.kafka_raw_topic, recorder=recorder,
                          checkpoint=checkpoint, observations=observations, retention=retention)
    result = 0
    try:
        with requests.Session() as session:
            run_collector(collector, session, url, stop)
    except PermanentStreamError:
        logger.error("stream_rejected")
        result = 2
    except PublishFailure:
        logger.error("kafka_unconfirmed_on_shutdown")
        result = 1
    except RecordingError:
        logger.error("recording_failed")
        result = 1
    except CheckpointError as exc:
        logger.error('checkpoint_failed reason=%s', CHECKPOINT_FAILURE_REASONS.get(str(exc), 'other'))
        result = 1
    finally:
        try:
            producer.flush(timeout=30)
            collector.poll()
            collector.save_checkpoint(force=True)
            if collector.acks.pending:
                result = 1
        except KafkaError:
            result = 1
            logger.error("kafka_flush_failed")
        except Exception:
            result = 1
            logger.error("kafka_ack_failed")
        finally:
            try:
                producer.close(timeout=30)
            except Exception:
                result = 1
                logger.error("kafka_close_failed")
            if recorder is not None:
                try:
                    recorder.close()
                except RecordingError:
                    result = 1
                    logger.error("recording_close_failed")
            collector.log_counters()
            if checkpoint is not None:
                try:
                    if not checkpoint.failed:
                        checkpoint.observe('stopped' if result == 0 else 'stopped_unconfirmed')
                except CheckpointError:
                    result = 1
                    logger.error('checkpoint_failed')
                finally:
                    checkpoint.close()
            if observations is not None:
                observations.close()
    return result


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
