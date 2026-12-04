"""Guard the EKS shadow worker's initial Kafka boundary."""

from datetime import datetime, timezone

import pytest

from ingestion.collector.app.history_pg_eks_shadow import initial_boundary


def test_initial_boundary_uses_ack_marker_and_all_partition_offsets():
    timestamp = datetime(2026, 12, 1, 14, 0, tzinfo=timezone.utc)
    snapshot = {'status': 'observed', 'marker_at': timestamp, 'vector': {'0': 10, '1': 20, '2': 30}}
    scope, frontier, offsets = initial_boundary(snapshot, (0, 1, 2))
    assert scope == timestamp.timestamp() - 366 * 86400
    assert frontier == timestamp.timestamp()
    assert offsets == {0: 10, 1: 20, 2: 30}


@pytest.mark.parametrize('snapshot', [
    {'status': 'unknown', 'marker_at': datetime(2026, 12, 1, tzinfo=timezone.utc), 'vector': {'0': 1}},
    {'status': 'observed', 'marker_at': datetime(2026, 12, 1), 'vector': {'0': 1}},
    {'status': 'observed', 'marker_at': datetime(2026, 12, 1, tzinfo=timezone.utc), 'vector': {'0': -1}},
    {'status': 'observed', 'marker_at': datetime(2026, 12, 1, tzinfo=timezone.utc), 'vector': {'1': 1}},
])
def test_initial_boundary_rejects_unknown_or_incomplete_ack(snapshot):
    with pytest.raises(ValueError):
        initial_boundary(snapshot, (0,))
