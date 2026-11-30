"""Safety gates for the isolated EKS deployment skeleton."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_kafka_disables_automatic_topic_creation_and_can_write_pvc():
    stateful = (ROOT / "deploy/eks/stateful.yaml").read_text(encoding="utf-8")
    kafka = stateful.split("kind: StatefulSet", 2)[1]
    assert 'KAFKA_AUTO_CREATE_TOPICS_ENABLE, value: "false"' in kafka
    assert "fsGroup: 1000" in kafka


def test_pipeline_does_not_start_until_topic_initialization_is_verified():
    overlay = (ROOT / "deploy/eks/kustomization.yaml").read_text(encoding="utf-8")
    spark = (ROOT / "deploy/eks/spark.yaml").read_text(encoding="utf-8")
    init = (ROOT / "deploy/eks/init-topics.yaml").read_text(encoding="utf-8")
    assert "name: collector" in overlay and "value: 0" in overlay
    assert "replicas: 0" in spark
    assert "PartitionCount: *3" in init
    assert "retention.ms=604800000" in init
