"""Thành phần collector LIVE và theo dõi xác nhận Kafka."""

import json
import logging
import queue
import random
import threading
import time
from collections import deque
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from uuid import uuid4

import requests

from ingestion.collector.app.checkpoint import CheckpointError
from ingestion.collector.app.recording import RecordingError
from ingestion.collector.app.sse import parse_sse
from ingestion.envelope import encode_event

logger = logging.getLogger(__name__)


class PublishFailure(Exception):
    """Kafka không xác nhận một hoặc nhiều sự kiện."""


class PermanentStreamError(Exception):
    """Nguồn từ chối request hoặc cấu hình sai, không retry vô hạn."""


class AckTracker:
    """Chỉ tiến cursor qua tiền tố liên tiếp đã được broker xác nhận."""

    def __init__(self):
        self.cursor = None
        self.pending = deque()
        self.published = 0
        self.failed = False

    def add(self, event_id, future, on_ack=None):
        self.pending.append((event_id, future, on_ack))

    def poll(self):
        if self.failed:
            raise PublishFailure("Kafka publish failed")
        completed = 0
        while self.pending and (self.pending[0][1] is None or self.pending[0][1].is_done):
            event_id, future, on_ack = self.pending[0]
            if future is not None and future.exception is not None:
                self.failed = True
                raise PublishFailure("Kafka publish failed")
            if on_ack is not None:
                try:
                    on_ack()
                except RecordingError:
                    self.failed = True
                    raise
            self.pending.popleft()
            if event_id is not None:
                self.cursor = event_id
            if future is not None:
                self.published += 1
                completed += 1
        return completed


def prepare_event(line):
    """Dùng envelope hiện có và báo riêng JSON không phải object/không hợp lệ."""
    try:
        malformed = not isinstance(json.loads(line), dict)
    except (ValueError, TypeError):
        malformed = True
    key, payload = encode_event(line, datetime.now(timezone.utc), source="live")
    return key, payload, malformed


@dataclass
class Counters:
    received: int = 0
    published: int = 0
    publish_failed: int = 0
    parse_errors: int = 0
    reconnects: int = 0
    last_event_time: str | None = None


class Collector:
    def __init__(self, producer, topic, recorder=None, checkpoint=None, observations=None, retention=None):
        self.producer = producer
        self.topic = topic
        self.acks = AckTracker()
        self.counters = Counters()
        self.recorder = recorder
        self.checkpoint = checkpoint
        self.observations = observations
        self.retention = retention
        self._connection_epoch = None
        self._saved_published = 0
        self._checkpoint_at = time.monotonic() if checkpoint is not None else 0
        if checkpoint is not None:
            self.acks.cursor = checkpoint.cursor

    def publish(self, event, *, marker=None):
        telemetry = self.observations if getattr(self.observations, 'ack_telemetry', False) else None
        epoch = self._connection_epoch
        if telemetry is not None and (marker is None or epoch is None):
            raise CheckpointError('acknowledgement telemetry marker unavailable')
        def on_ack(future, record):
            if self.recorder is not None:
                self.recorder.write(record)
            if telemetry is not None:
                metadata = getattr(future, 'value', None) if future is not None else None
                if future is not None and metadata is None:
                    raise CheckpointError('acknowledgement metadata unavailable')
                if len(marker) == 5:
                    with marker[2]:
                        if marker[4].is_set():
                            raise CheckpointError('source observation failed')
                        if not marker[3].is_set():
                            telemetry.record_ack_prefix(epoch, marker[0], marker[1], event.id, metadata)
                else:
                    telemetry.record_ack_prefix(epoch, marker[0], marker[1], event.id, metadata)
        if event.data is None:
            self.acks.add(event.id, None, (lambda: on_ack(None, None)) if telemetry is not None else None)
            return
        self.counters.received += 1
        key, payload, malformed = prepare_event(event.data)
        self.counters.parse_errors += int(malformed)
        if not malformed:
            document = json.loads(event.data)
            meta = document.get("meta")
            if isinstance(meta, dict) and isinstance(meta.get("dt"), str):
                try:
                    timestamp = datetime.fromisoformat(meta["dt"].replace("Z", "+00:00"))
                    if timestamp.tzinfo is not None:
                        self.counters.last_event_time = timestamp.astimezone(timezone.utc).isoformat()
                except (ValueError, OverflowError):
                    pass
        record = self.recorder.prepare(event.data) if self.recorder is not None else None
        try:
            future = self.producer.send(self.topic, key=key, value=payload)
        except Exception as exc:
            self.counters.publish_failed += 1
            raise PublishFailure("Kafka send failed") from exc
        self.acks.add(event.id, future,
                      (lambda: on_ack(future, record)) if self.recorder is not None or telemetry is not None else None)

    def poll(self):
        if self.checkpoint is not None:
            self.checkpoint.check()
        try:
            self.acks.poll()
        except PublishFailure:
            self.counters.publish_failed += 1
            raise
        finally:
            self.counters.published = self.acks.published
        if getattr(self.observations, 'ack_flush_seconds', 0):
            self.observations.flush_ack_prefix()
        self.save_checkpoint()

    def save_checkpoint(self, *, force=False):
        if self.checkpoint is None:
            return
        self.checkpoint.check()
        acked = self.acks.published != self._saved_published
        dirty = acked or self.acks.cursor != self.checkpoint.cursor
        now = time.monotonic()
        if dirty and (force or now - self._checkpoint_at >= 1):
            self.checkpoint.save(self.acks.cursor, acked=acked)
            self._checkpoint_at = now
            self._saved_published = self.acks.published

    def log_counters(self):
        logger.info("counters %s", json.dumps(asdict(self.counters), sort_keys=True))


def consume_connection(response, collector, stop):
    """Đọc stream trên thread riêng để poll ACK và shutdown ngay cả khi SSE im lặng."""
    events = queue.Queue(maxsize=100)
    reader_stop = threading.Event()
    ended = object()
    observation_failed = threading.Event()
    observation_done = threading.Event()
    observation_done.set()
    reader_lifecycle = threading.Lock()
    epoch_closed = threading.Event()
    connection_epoch = collector._connection_epoch

    def put(item):
        while not reader_stop.is_set():
            try:
                events.put(item, timeout=0.2)
                return
            except queue.Full:
                if getattr(collector.observations, 'ack_telemetry', False):
                    logger.error('collector_observation_failed reason=queue_backpressure')
                    observation_failed.set()
                    with reader_lifecycle:
                        if connection_epoch is not None:
                            collector.observations.close_epoch_if_current(connection_epoch)
                    raise CheckpointError('telemetry queue backpressure')
                continue

    def read():
        end_reason = 'sse_eof'
        try:
            for event in parse_sse(response.iter_lines(decode_unicode=True),
                                   initial_id=collector.acks.cursor,
                                   include_id_changes=collector.checkpoint is not None or
                                   getattr(collector.observations, 'ack_telemetry', False)):
                if reader_stop.is_set():
                    break
                if getattr(collector.observations, 'ack_telemetry', False):
                    put((event, (uuid4().hex, datetime.now(timezone.utc).isoformat(),
                                 reader_lifecycle, epoch_closed, observation_failed)))
                else:
                    put(event)
        except (requests.exceptions.RequestException, OSError):
            end_reason = 'sse_transport_error'  # Không ghi raw exception.
        except Exception:
            end_reason = 'sse_reader_error'  # Parser hoặc lỗi chưa xác định, không suy SSE mất.
        finally:
            with reader_lifecycle:
                should_observe = (collector.observations is not None and not reader_stop.is_set()
                                  and not stop.is_set())
                if should_observe:
                    observation_done.clear()
            if should_observe:
                try:
                    with reader_lifecycle:
                        try:
                            batched = getattr(collector.observations, 'ack_flush_seconds', 0)
                            close = collector.observations.close_epoch_if_current
                            options = {'observation': end_reason} if batched else {}
                            if connection_epoch is not None and close(connection_epoch, **options):
                                epoch_closed.set()
                                if not batched:
                                    collector.observations.observe(end_reason)
                            elif getattr(collector.observations, 'ack_telemetry', False):
                                raise CheckpointError('stale observation epoch')
                        except BaseException:
                            observation_failed.set()
                finally:
                    observation_done.set()
            try:
                put(ended)
            except CheckpointError:
                observation_failed.set()

    thread = threading.Thread(target=read, daemon=True, name="sse-reader")
    thread.start()
    finished = False
    pending_since = None
    previous_head = None
    try:
        while True:
            if observation_failed.is_set():
                raise CheckpointError('source observation failed')
            collector.poll()
            now = time.monotonic()
            if collector.acks.pending:
                head = collector.acks.pending[0][1]
                if head is not previous_head:
                    pending_since = now
                    previous_head = head
                elif now - pending_since >= 30:
                    collector.counters.publish_failed += 1
                    raise PublishFailure("Kafka acknowledgement timed out")
            else:
                pending_since = None
                previous_head = None
            if (finished or stop.is_set()) and not collector.acks.pending:
                break
            if stop.is_set() or finished or len(collector.acks.pending) >= 100:
                time.sleep(0.05)
                continue
            try:
                event = events.get(timeout=1)
            except queue.Empty:
                continue
            if event is ended:
                finished = True
            else:
                if getattr(collector.observations, 'ack_telemetry', False):
                    collector.publish(event[0], marker=event[1])
                else:
                    collector.publish(event)
    finally:
        with reader_lifecycle:
            reader_stop.set()
        observation_done.wait()
        thread.join(timeout=0.2)
        if observation_failed.is_set():
            raise CheckpointError('source observation failed')


def report_counters(collector, stopped, stop=None):
    while not stopped.wait(30):
        try:
            collector.log_counters()
            if collector.retention is not None:
                collector.retention.tick()
            if collector.checkpoint is not None:
                collector.checkpoint.heartbeat()
        except CheckpointError:
            if stop is not None:
                stop.set()
            return


def run_collector(collector, session, url, stop, *, wait=None):
    """Kết nối lại trong cùng tiến trình, resume từ prefix ACK an toàn."""
    reporter_stop = threading.Event()
    reporter = threading.Thread(target=report_counters, args=(collector, reporter_stop, stop),
                                daemon=True, name="collector-counters")
    reporter.start()
    try:
        _run_collector(collector, session, url, stop, wait=wait)
    finally:
        reporter_stop.set()
        reporter.join()
        try:
            if collector.checkpoint is not None:
                collector.checkpoint.check()
        finally:
            if collector.observations is not None:
                collector.observations.observe('collector_stopped')


def _run_collector(collector, session, url, stop, *, wait=None):
    wait = wait or stop.wait
    delay = 1
    while not stop.is_set():
        if collector.checkpoint is not None:
            collector.checkpoint.observe('connecting')
        response = None
        connected = False
        connection_epoch = None
        published_before = collector.counters.published
        headers = {
            "Accept": "text/event-stream",
            "User-Agent": "WikiPulse/0.1 (https://github.com/Trong-eng/"
                          "WikiPulse-Full-Stack-Real-Time-Wikipedia-Trend-Analysis-and-Suspicious-Edit-Detection-Platform)",
        }
        if collector.acks.cursor:
            headers["Last-Event-ID"] = collector.acks.cursor
        try:
            response = session.get(url, headers=headers, stream=True, timeout=(10, 60))
            if 400 <= response.status_code < 500 and response.status_code not in (408, 429):
                if collector.checkpoint is not None:
                    collector.checkpoint.observe('source_rejected')
                if collector.observations is not None:
                    collector.observations.observe('sse_connect_error')
                raise PermanentStreamError(f"SSE HTTP {response.status_code}")
            if response.status_code != 200:
                raise ConnectionError("SSE unavailable")
            response.encoding = "utf-8"
            if collector.checkpoint is not None:
                collector.checkpoint.observe('connected')
            if collector.observations is not None:
                connection_epoch = collector.observations.begin_epoch()
                collector._connection_epoch = connection_epoch
                collector.observations.observe('sse_connected')
            connected = True
            consume_connection(response, collector, stop)
        except CheckpointError:
            raise
        except PermanentStreamError:
            raise
        except RecordingError:
            raise
        except (requests.exceptions.InvalidHeader, UnicodeEncodeError):
            raise PermanentStreamError('Invalid resume header') from None
        except (requests.exceptions.InvalidURL, requests.exceptions.InvalidSchema,
                requests.exceptions.MissingSchema):
            raise PermanentStreamError("Invalid stream URL") from None
        except Exception as exc:
            if isinstance(exc, PublishFailure):
                if collector.observations is not None:
                    if connection_epoch is not None:
                        collector.observations.close_epoch_if_current(connection_epoch)
                    collector.observations.observe('kafka_publish_failed')
                if stop.is_set():
                    raise
                collector.acks.pending.clear()
                collector.acks.failed = False
            elif not connected and collector.observations is not None:
                collector.observations.observe('sse_connect_error')
            elif collector.observations is not None:
                if connection_epoch is not None:
                    collector.observations.close_epoch_if_current(connection_epoch)
                collector.observations.observe('collector_error')
            logger.warning("collector_connection_failed type=%s", type(exc).__name__)
        finally:
            try:
                if collector.observations is not None and connection_epoch is not None:
                    if getattr(collector.observations, 'ack_flush_seconds', 0) and stop.is_set():
                        collector.observations.close_epoch_if_current(connection_epoch, observation='collector_stopped')
                    else:
                        collector.observations.close_epoch_if_current(connection_epoch)
            finally:
                collector._connection_epoch = None
                try:
                    if response is not None:
                        # requests.close() can wait for a reader blocked in iter_lines().
                        threading.Thread(target=response.close, daemon=True).start()
                finally:
                    if collector.checkpoint is not None:
                        collector.checkpoint.observe('disconnected')
        if stop.is_set():
            break
        collector.counters.reconnects += 1
        if collector.counters.published > published_before:
            delay = 1
        wait(min(60, delay + random.uniform(0, 0.25)))
        delay = min(60, delay * 2)
