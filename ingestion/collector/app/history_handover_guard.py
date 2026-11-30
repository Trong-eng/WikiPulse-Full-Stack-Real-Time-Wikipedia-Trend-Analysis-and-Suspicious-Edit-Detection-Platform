"""Read-only handover preflight; no source evidence or cutover authorization.

The caller must obtain Kafka bounds and checkpoints from the named cluster.
This local consistency check does not prove their provenance, continuity, writer
quiescence, or that any RecentChanges request actually ran.
"""

import base64
import binascii
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import re


@dataclass(frozen=True)
class HandoverReport:
    checks_passed: bool
    reasons: tuple[str, ...]
    handover_proven: bool = False
    cutover_allowed: bool = False


@dataclass(frozen=True)
class KafkaIdentityObservation:
    """Metadata reported by a caller for one named instance; not provenance proof."""

    source: str
    cluster_id: str | None
    topic_name: str | None
    topic_id: str | None
    partitions: tuple[int, ...] | None


@dataclass(frozen=True)
class KafkaIdentityReport:
    checks_passed: bool
    reasons: tuple[str, ...]
    handover_proven: bool = field(default=False, init=False)
    cutover_allowed: bool = field(default=False, init=False)


def _kafka_id(value):
    # Kafka IDs are canonical, unpadded base64url encodings of 16-byte UUIDs.
    # The all-zero UUID is used as an unknown topic ID by older brokers.
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{22}", value):
        return False
    try:
        decoded = base64.b64decode(value + "==", altchars=b"-_", validate=True)
    except (binascii.Error, ValueError):
        return False
    return (len(decoded) == 16 and any(decoded)
            and base64.urlsafe_b64encode(decoded).rstrip(b"=").decode("ascii") == value)


def _topic_name(value):
    return (isinstance(value, str) and bool(re.fullmatch(r"[A-Za-z0-9._-]{1,249}", value))
            and value not in {".", ".."} and value.lower() not in {"unknown", "null", "none"})


def _partition_ids(value):
    if (not isinstance(value, (tuple, list)) or not value
            or any(type(item) is not int or not 0 <= item < 2**31 for item in value)
            or len(set(value)) != len(value)):
        return None
    return frozenset(value)


def assess_kafka_identity(observations, *, expected_topic, expected_partitions, expected_topic_ids):
    """Check caller-supplied metadata against explicit, per-source pinned baselines.

    Local and EKS labels describe declared distinct instances, not verified
    physical origin. Topic IDs normally differ across distinct clusters. Offsets,
    freshness, identity provenance and handover continuity are not checked.
    """
    if (not isinstance(observations, (tuple, list)) or len(observations) != 2
            or any(not isinstance(item, KafkaIdentityObservation) for item in observations)):
        raise ValueError("exactly two metadata observations are required")
    reasons = []

    def reject(reason):
        if reason not in reasons:
            reasons.append(reason)

    sources = [item.source for item in observations]
    if any(not isinstance(source, str) for source in sources) or set(sources) != {"local", "eks"}:
        reject("source_mismatch")
    topic_ok = _topic_name(expected_topic)
    partitions = _partition_ids(expected_partitions)
    baselines_ok = (isinstance(expected_topic_ids, dict)
                    and set(expected_topic_ids) == {"local", "eks"}
                    and all(_kafka_id(value) for value in expected_topic_ids.values()))
    if not topic_ok:
        reject("topic_baseline_missing")
    if partitions is None:
        reject("partition_baseline_missing")
    if not baselines_ok:
        reject("topic_id_baseline_missing")
    for item in observations:
        if not _kafka_id(item.cluster_id):
            reject("cluster_id_unknown")
        if not _topic_name(item.topic_name):
            reject("topic_unknown")
        elif topic_ok and item.topic_name != expected_topic:
            reject("topic_name_mismatch")
        if not _kafka_id(item.topic_id):
            reject("topic_id_unknown")
        elif (baselines_ok and isinstance(item.source, str) and item.source in expected_topic_ids
              and item.topic_id != expected_topic_ids[item.source]):
            reject("topic_id_mismatch")
        actual_partitions = _partition_ids(item.partitions)
        if actual_partitions is None:
            reject("partitions_unknown")
        elif partitions is not None and actual_partitions != partitions:
            reject("partition_mismatch")
    left, right = observations
    if _kafka_id(left.cluster_id) and _kafka_id(right.cluster_id):
        if left.cluster_id == right.cluster_id:
            reject("duplicate_cluster_id")
            if (left.topic_name == right.topic_name and _kafka_id(left.topic_id)
                    and _kafka_id(right.topic_id) and left.topic_id != right.topic_id):
                reject("duplicate_cluster_id_different_topic_id")
        elif _kafka_id(left.topic_id) and left.topic_id == right.topic_id:
            reject("topic_id_collision")
    return KafkaIdentityReport(not reasons, tuple(reasons))


def _utc(value):
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp requires timezone")
    return value.astimezone(timezone.utc)


def _offset(value):
    return type(value) is int and 0 <= value < 2**63


def assess_handover(*, wiki, tx, now, query_start, query_end, cluster_id, topic,
                    checkpoint_cluster, checkpoint_topic, partitions, checkpoints):
    """Check caller-supplied retention and per-partition offsets without side effects.

    A passing report is only a local preflight and can never permit cutover.
    Kafka end offsets are exclusive; a checkpoint equal to the end is valid.
    """
    tx, now, query_start, query_end = map(_utc, (tx, now, query_start, query_end))
    if (wiki not in {"enwiki", "viwiki"} or tx > now
            or any(not isinstance(value, str) or not value.strip()
                   for value in (cluster_id, topic, checkpoint_cluster, checkpoint_topic))
            or not isinstance(partitions, dict) or not isinstance(checkpoints, dict)):
        raise ValueError("invalid handover evidence")
    for partition, bounds in partitions.items():
        if (not _offset(partition) or not isinstance(bounds, (tuple, list)) or len(bounds) != 2
                or not all(_offset(value) for value in bounds) or bounds[0] > bounds[1]):
            raise ValueError("invalid Kafka bounds")
    if any(not _offset(partition) or not _offset(offset) for partition, offset in checkpoints.items()):
        raise ValueError("invalid Kafka checkpoint")

    reasons = []
    if query_start <= now - timedelta(days=29):
        reasons.append("recentchanges_outside_retention")
    if not query_start <= tx < query_end:
        reasons.append("query_does_not_cover_frontier")
    if query_end > now - timedelta(seconds=120):
        reasons.append("recentchanges_unsettled")
    if (checkpoint_cluster, checkpoint_topic) != (cluster_id, topic):
        reasons.append("checkpoint_identity_mismatch")
    if not partitions or set(partitions) != set(checkpoints):
        reasons.append("partition_mismatch")
    elif any(not low <= checkpoints[part] <= high for part, (low, high) in partitions.items()):
        reasons.append("checkpoint_outside_retention")
    return HandoverReport(not reasons, tuple(reasons))
