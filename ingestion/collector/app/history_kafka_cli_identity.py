"""Read-only Kafka CLI identity observations; no provenance or cutover proof."""
import math
import re
import subprocess
import threading
from dataclasses import dataclass
from time import monotonic

from ingestion.collector.app.history_handover_guard import _kafka_id, _partition_ids, _topic_name

_PIPE_LOCK = threading.Lock()
_PIPE_QUARANTINED = threading.Event()


class IdentityError(ValueError):
    """Kafka identity could not be safely observed; never includes CLI output."""


@dataclass(frozen=True)
class IdentitySnapshot:
    cluster_id: str
    topic_id: str
    partitions: tuple[int, ...]
    topic_name: str
    race_free: bool = False
    cutover_allowed: bool = False


def _run(args, deadline):
    remaining = deadline - monotonic()
    if remaining <= 0 or not _PIPE_LOCK.acquire(timeout=remaining):
        raise IdentityError('Kafka metadata unavailable')
    try:
        if _PIPE_QUARANTINED.is_set():
            raise IdentityError('Kafka metadata unavailable')
        return _run_locked(args, deadline)
    finally:
        _PIPE_LOCK.release()


def _run_locked(args, deadline):
    process = None
    reader = None
    reader_started = False
    output = bytearray()
    overflow = threading.Event()
    read_failed = threading.Event()
    try:
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise IdentityError('Kafka metadata unavailable')
        process = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        if process.stdout is None:
            raise IdentityError('Kafka metadata unavailable')
        def read_output():
            try:
                while True:
                    chunk = process.stdout.read(8192)
                    if not chunk:
                        return
                    if len(output) + len(chunk) > 100_000:
                        overflow.set()
                        try:
                            process.kill()
                        except OSError:
                            pass
                        return
                    output.extend(chunk)
            except BaseException:
                read_failed.set()
            finally:
                try:
                    process.stdout.close()
                except (OSError, ValueError):
                    pass
        reader = threading.Thread(target=read_output, daemon=True)
        reader.start()
        reader_started = True
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise IdentityError('Kafka metadata unavailable')
        status = process.wait(timeout=remaining)
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise IdentityError('Kafka metadata unavailable')
        reader.join(timeout=remaining)
        if status != 0 or reader.is_alive() or overflow.is_set() or read_failed.is_set():
            raise IdentityError('Kafka metadata unavailable')
        return output.decode('utf-8', errors='strict')
    except (OSError, RuntimeError, UnicodeError, subprocess.SubprocessError):
        raise IdentityError('Kafka metadata unavailable') from None
    finally:
        if process is not None:
            try:
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=0.2)
            except (OSError, subprocess.SubprocessError):
                _PIPE_QUARANTINED.set()
        if reader_started:
            reader.join(timeout=0.2)
            if reader.is_alive():
                # A descendant may still hold stdout; do not create more readers.
                _PIPE_QUARANTINED.set()
        elif process is not None and process.stdout is not None:
            try:
                process.stdout.close()
            except (OSError, ValueError):
                pass


def _parse_cluster(text):
    match = re.fullmatch(r'Cluster ID: ([A-Za-z0-9_-]{22})\s*', text)
    if not match or not _kafka_id(match.group(1)):
        raise IdentityError('invalid Kafka metadata')
    return match.group(1)


def _parse_topic(text, topic):
    lines = text.splitlines()
    if not lines:
        raise IdentityError('invalid Kafka metadata')
    header = re.fullmatch(r'Topic: (\S+)\s+TopicId: (\S+)\s+PartitionCount: (\d+)'
                          r'\s+ReplicationFactor: (\d+)\s+Configs:.*', lines[0])
    if (not header or header[1] != topic or not _kafka_id(header[2])
            or not 1 <= int(header[3]) <= 10000 or int(header[4]) < 1):
        raise IdentityError('invalid Kafka metadata')
    count = int(header[3])
    if len(lines) != count + 1:
        raise IdentityError('invalid Kafka metadata')
    partitions = []
    for line in lines[1:]:
        row = re.fullmatch(r'\s*Topic: (\S+)\s+Partition: (\d+)\s+Leader: -?\d+'
                           r'\s+Replicas: [\d,]+\s+Isr:\s*[\d,]*'
                           r'(?:\s+Elr:\s*[\d,]*\s+LastKnownElr:\s*[\d,]*)?\s*', line)
        if not row or row[1] != topic:
            raise IdentityError('invalid Kafka metadata')
        partitions.append(int(row[2]))
    if sorted(partitions) != list(range(count)):
        raise IdentityError('invalid Kafka metadata')
    return header[2], tuple(sorted(partitions))


def inspect_identity(*, container, bootstrap, topic, expected_cluster, expected_topic_id,
                     expected_partitions, timeout=10):
    """Read twice and compare pinned IDs/partitions; never attest atomicity or provenance."""
    parts = _partition_ids(expected_partitions)
    if (not isinstance(container, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,127}', container)
            or not isinstance(bootstrap, str)
            or not re.fullmatch(r'(?:localhost|127\.0\.0\.1):[1-9][0-9]{0,4}', bootstrap)
            or int(bootstrap.rsplit(':', 1)[1]) > 65535 or not _topic_name(topic) or topic.startswith('-')
            or not _kafka_id(expected_cluster) or not _kafka_id(expected_topic_id) or parts is None
            or len(parts) > 10000
            or parts != frozenset(range(len(parts)))
            or type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 30):
        raise IdentityError('invalid Kafka inspection configuration')
    prefix = ['docker', 'exec', container]
    cluster_cmd = [*prefix, '/opt/kafka/bin/kafka-cluster.sh', 'cluster-id', '--bootstrap-server', bootstrap]
    topic_cmd = [*prefix, '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', bootstrap,
                 '--describe', '--topic', topic]
    observed = []
    deadline = monotonic() + timeout
    for _ in range(2):
        cluster = _parse_cluster(_run(cluster_cmd, deadline))
        topic_id, partitions = _parse_topic(_run(topic_cmd, deadline), topic)
        observed.append((cluster, topic_id, partitions))
    expected = (expected_cluster, expected_topic_id, tuple(sorted(parts)))
    if monotonic() > deadline or any(snapshot != expected for snapshot in observed):
        raise IdentityError('Kafka identity mismatch')
    return IdentitySnapshot(*expected, topic_name=topic)
