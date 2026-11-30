"""Kafka metadata sanity checks never prove offset continuity or cutover."""

import base64
from dataclasses import replace

import pytest

from ingestion.collector.app.history_handover_guard import (
    KafkaIdentityObservation,
    assess_kafka_identity,
)

def kafka_id(byte):
    return base64.urlsafe_b64encode(bytes([byte]) * 16).rstrip(b"=").decode("ascii")


LOCAL_CLUSTER = kafka_id(1)
EKS_CLUSTER = kafka_id(2)
LOCAL_TOPIC_ID = kafka_id(3)
EKS_TOPIC_ID = kafka_id(4)
TOPIC = "wikipedia.recentchange.raw"


def observations():
    return (
        KafkaIdentityObservation("local", LOCAL_CLUSTER, TOPIC, LOCAL_TOPIC_ID, (0, 1, 2)),
        KafkaIdentityObservation("eks", EKS_CLUSTER, TOPIC, EKS_TOPIC_ID, (0, 1, 2)),
    )


def check(items=None, **overrides):
    params = {"observations": observations() if items is None else items,
              "expected_topic": TOPIC, "expected_partitions": (0, 1, 2),
              "expected_topic_ids": {"local": LOCAL_TOPIC_ID, "eks": EKS_TOPIC_ID}}
    params.update(overrides)
    return assess_kafka_identity(**params)


def test_distinct_clusters_may_have_distinct_topic_ids_but_never_authorize():
    report = check()
    assert report.checks_passed and report.reasons == ()
    assert not report.handover_proven and not report.cutover_allowed


def test_same_cluster_id_across_declared_instances_and_different_topic_ids_is_blocked():
    local, eks = observations()
    report = check((local, replace(eks, cluster_id=LOCAL_CLUSTER)))
    assert not report.checks_passed
    assert "duplicate_cluster_id" in report.reasons
    assert "duplicate_cluster_id_different_topic_id" in report.reasons
    assert not report.handover_proven and not report.cutover_allowed


def test_same_cluster_id_and_same_topic_id_is_still_blocked():
    local, eks = observations()
    report = check((local, replace(eks, cluster_id=LOCAL_CLUSTER, topic_id=LOCAL_TOPIC_ID)),
                   expected_topic_ids={"local": LOCAL_TOPIC_ID, "eks": LOCAL_TOPIC_ID})
    assert not report.checks_passed and "duplicate_cluster_id" in report.reasons


def test_topic_recreation_is_detected_against_per_source_pinned_baseline():
    local, eks = observations()
    report = check((local, replace(eks, topic_id=kafka_id(5))))
    assert not report.checks_passed and "topic_id_mismatch" in report.reasons


def test_matching_topic_ids_across_distinct_clusters_is_a_conservative_collision():
    local, eks = observations()
    report = check((local, replace(eks, topic_id=LOCAL_TOPIC_ID)),
                   expected_topic_ids={"local": LOCAL_TOPIC_ID, "eks": LOCAL_TOPIC_ID})
    assert not report.checks_passed and "topic_id_collision" in report.reasons


@pytest.mark.parametrize("field,value,reason", [
    ("cluster_id", None, "cluster_id_unknown"),
    ("cluster_id", "unknown", "cluster_id_unknown"),
    ("cluster_id", "A" * 22, "cluster_id_unknown"),
    ("cluster_id", "A" * 21 + "B", "cluster_id_unknown"),
    ("cluster_id", "L" * 22, "cluster_id_unknown"),
    ("topic_name", None, "topic_unknown"),
    ("topic_name", "UNKNOWN", "topic_unknown"),
    ("topic_name", "different", "topic_name_mismatch"),
    ("topic_id", None, "topic_id_unknown"),
    ("topic_id", "AAAAAAAAAAAAAAAAAAAAAA", "topic_id_unknown"),
    ("topic_id", "A" * 21 + "B", "topic_id_unknown"),
    ("topic_id", "D" * 22, "topic_id_unknown"),
    ("partitions", None, "partitions_unknown"),
    ("partitions", (), "partitions_unknown"),
    ("partitions", (0, 1), "partition_mismatch"),
    ("partitions", (0, 1, 2, 3), "partition_mismatch"),
    ("partitions", (0, 1, 1), "partitions_unknown"),
    ("partitions", (0, True, 2), "partitions_unknown"),
])
def test_unknown_or_inconsistent_metadata_never_authorizes(field, value, reason):
    local, eks = observations()
    result = check((local, replace(eks, **{field: value})))
    assert not result.checks_passed and reason in result.reasons
    assert not result.handover_proven and not result.cutover_allowed


def test_baselines_are_mandatory_and_unknown_is_not_zero_or_success():
    result = check(expected_topic=None, expected_partitions=None, expected_topic_ids=None)
    assert not result.checks_passed
    assert {"topic_baseline_missing", "partition_baseline_missing", "topic_id_baseline_missing"} <= set(result.reasons)
    assert not result.cutover_allowed


def test_source_tags_must_identify_local_and_eks_once_each():
    local, eks = observations()
    report = check((local, replace(eks, source="local")))
    assert not report.checks_passed and "source_mismatch" in report.reasons


def test_invalid_source_tag_type_fails_closed_without_exception():
    local, eks = observations()
    report = check((local, replace(eks, source=["eks"])))
    assert not report.checks_passed and "source_mismatch" in report.reasons
    assert not report.cutover_allowed


def test_pinned_metadata_ids_must_be_complete():
    report = check(expected_topic_ids={"local": LOCAL_TOPIC_ID})
    assert not report.checks_passed and "topic_id_baseline_missing" in report.reasons


def test_noncanonical_topic_baseline_is_unknown_not_a_valid_identity():
    report = check(expected_topic_ids={"local": LOCAL_TOPIC_ID, "eks": "A" * 21 + "B"})
    assert not report.checks_passed and "topic_id_baseline_missing" in report.reasons


def test_invalid_observation_shapes_are_rejected():
    with pytest.raises(ValueError):
        check([observations()[0]])
    with pytest.raises(ValueError):
        check([observations()[0], {}])


def test_offsets_cannot_be_submitted_as_metadata_proof():
    with pytest.raises(TypeError):
        check(offsets={0: 1})
