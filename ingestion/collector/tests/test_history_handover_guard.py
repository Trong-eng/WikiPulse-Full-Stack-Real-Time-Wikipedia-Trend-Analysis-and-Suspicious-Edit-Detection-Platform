"""Read-only preflight never authorizes a continuity cutover."""

from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app.history_handover_guard import assess_handover

NOW = datetime(2026, 11, 29, 3, 0, tzinfo=timezone.utc)
TX = NOW - timedelta(hours=2)


def check(**changes):
    values = dict(wiki="enwiki", tx=TX, now=NOW, query_start=TX-timedelta(minutes=5),
                  query_end=NOW-timedelta(minutes=2), cluster_id="eks", topic="raw",
                  checkpoint_cluster="eks", checkpoint_topic="raw",
                  partitions={0: (10, 100), 1: (20, 200)}, checkpoints={0: 10, 1: 150})
    values.update(changes)
    return assess_handover(**values)


def test_checks_pass_but_never_claim_quiescence_or_cutover():
    report = check()
    assert report.checks_passed and not report.handover_proven and not report.cutover_allowed
    assert report.reasons == ()


@pytest.mark.parametrize("changes,reason", [
    ({"query_start": NOW-timedelta(days=29)}, "recentchanges_outside_retention"),
    ({"query_start": TX+timedelta(seconds=1)}, "query_does_not_cover_frontier"),
    ({"query_end": NOW-timedelta(seconds=119)}, "recentchanges_unsettled"),
    ({"checkpoint_cluster": "local"}, "checkpoint_identity_mismatch"),
    ({"checkpoint_topic": "other"}, "checkpoint_identity_mismatch"),
    ({"checkpoints": {0: 9, 1: 150}}, "checkpoint_outside_retention"),
    ({"checkpoints": {0: 10, 1: 201}}, "checkpoint_outside_retention"),
    ({"checkpoints": {0: 10}}, "partition_mismatch"),
    ({"checkpoints": {0: 10, 1: 150, 2: 0}}, "partition_mismatch"),
    ({"partitions": {}, "checkpoints": {}}, "partition_mismatch"),
])
def test_bad_handover_conditions_fail_closed(changes, reason):
    report = check(**changes)
    assert not report.checks_passed and reason in report.reasons
    assert not report.handover_proven and not report.cutover_allowed


@pytest.mark.parametrize("changes", [
    {"wiki": "unknown"}, {"now": NOW.replace(tzinfo=None)},
    {"partitions": {True: (0, 1)}}, {"partitions": {0: (2, 1)}},
    {"checkpoints": {0: True}}, {"tx": NOW+timedelta(seconds=1)},
])
def test_invalid_evidence_is_rejected(changes):
    with pytest.raises(ValueError):
        check(**changes)
