"""Pure Kafka record classification; no source or cutover proof."""

from dataclasses import FrozenInstanceError
from datetime import datetime, timezone
import json
from pathlib import Path

import pytest

from ingestion.collector.app.history_kafka_batch_classifier import (
    BatchClassificationError,
    MAX_BATCH_BYTES,
    MAX_RECORD_BYTES,
    MAX_RECORDS,
    classify_batch,
)


def event(*, wiki="enwiki", typ="edit", revision=42, timestamp=1793577600, **extra):
    data = {"wiki": wiki, "type": typ, "revision": {"new": revision},
            "timestamp": timestamp, "page_id": 11, "collector_version": "live-0.1.0"}
    data.update(extra)
    return json.dumps(data).encode()


def canary(**extra):
    data = {"$schema": "/mediawiki/recentchange/1.0.1",
            "meta": {"domain": "canary", "stream": "mediawiki.recentchange"},
            "collector_version": "live-0.1.0"}
    data.update(extra)
    return json.dumps(data).encode()


def test_contiguous_batch_classifies_every_record_and_preserves_edit_type():
    records = [(10, event()), (11, event(wiki="viwiki")), (12, event(typ="log")), (13, canary()),
               (14, event(typ="new", revision=43))]
    batch = classify_batch("enwiki", 10, 15, records)
    assert batch.records_seen == 5 and batch.ignored_count == 3
    assert [(item.offset, item.revision_id, item.event_type) for item in batch.revisions] == [
        (10, 42, "edit"), (14, 43, "new")]
    assert batch.revisions[0].event_time == datetime.fromtimestamp(1793577600, tz=timezone.utc)
    assert batch.revisions[0].page_id == 11
    assert not batch.record_proof and not batch.cutover_allowed
    with pytest.raises(FrozenInstanceError):
        batch.records_seen = 0
    with pytest.raises(FrozenInstanceError):
        batch.revisions[0].event_type = "new"
    with pytest.raises(FrozenInstanceError):
        batch.record_proof = True
    with pytest.raises(FrozenInstanceError):
        batch.cutover_allowed = True


def test_empty_batch_and_all_filtered_batch_do_not_claim_proof():
    empty = classify_batch("viwiki", 8, 8, [])
    assert empty.records_seen == empty.ignored_count == 0 and empty.revisions == ()
    filtered = classify_batch("viwiki", 8, 10, [(8, event()), (9, canary())])
    assert filtered.records_seen == filtered.ignored_count == 2 and filtered.revisions == ()
    assert not empty.record_proof and not filtered.cutover_allowed


def test_repeated_revision_ids_are_preserved_for_later_reconciliation():
    batch = classify_batch("enwiki", 0, 2, [(0, event(revision=42)),
                                            (1, event(revision=42, typ="new"))])
    assert [(item.offset, item.revision_id, item.event_type) for item in batch.revisions] == [
        (0, 42, "edit"), (1, 42, "new")]
    assert not batch.record_proof and not batch.cutover_allowed


@pytest.mark.parametrize("payload", [
    event(wiki="viwiki", revision=None),
    event(wiki="viwiki", timestamp=None),
    event(wiki="viwiki", collector_version="replay-0.1.0"),
    event(wiki="viwiki", collector_version="live-"),
    event(wiki="viwiki", typ="log", collector_version="replay-0.1.0"),
    event(wiki="", typ="edit"),
    event(wiki="  ", typ="log"),
    event(wiki="enwiki", typ=""),
    event(wiki="viwiki", typ="  "),
    event(wiki="viwiki", typ="unrecognized_new_type"),
])
def test_unrelated_malformed_or_non_live_record_is_never_ignored(payload):
    with pytest.raises(BatchClassificationError):
        classify_batch("enwiki", 0, 1, [(0, payload)])


def test_valid_unrelated_revision_and_known_non_revision_types_may_be_ignored():
    records = [(0, event(wiki="viwiki")), (1, event(wiki="commonswiki", typ="new")),
               (2, event(typ="log")), (3, event(wiki="viwiki", typ="categorize"))]
    batch = classify_batch("enwiki", 0, 4, records)
    assert batch.records_seen == batch.ignored_count == 4 and batch.revisions == ()
    assert not batch.record_proof and not batch.cutover_allowed


@pytest.mark.parametrize("wiki,typ,timestamp", [
    ("enwiki", "log", None),
    ("viwiki", "log", True),
    ("viwiki", "categorize", 0),
    ("viwiki", "categorize", "1793577600"),
    ("commonswiki", "categorize", 10**30),
])
def test_nonrevision_record_missing_or_invalid_timestamp_never_ignored(wiki, typ, timestamp):
    with pytest.raises(BatchClassificationError) as exc:
        classify_batch("enwiki", 0, 1, [(0, event(wiki=wiki, typ=typ, timestamp=timestamp))])
    assert str(exc.value) == "invalid raw Kafka batch; classification refused"
    assert exc.value.__context__ is None and exc.value.__cause__ is None


def test_canary_is_still_valid_without_timestamp():
    result = classify_batch("enwiki", 0, 1, [(0, canary())])
    assert result.records_seen == result.ignored_count == 1 and result.revisions == ()


def test_log_and_categorize_sample_shapes_are_supported_without_new_fixture():
    fixture = Path(__file__).resolve().parents[3] / "tests/fixtures/recentchange_live_sample.jsonl"
    events = [json.loads(line) for line in fixture.read_text(encoding="utf-8").splitlines() if line.strip()]
    samples = [item for item in events if item.get("type") in {"log", "categorize"}]
    assert {item["type"] for item in samples} == {"log", "categorize"}
    records = [(index, json.dumps({**item, "collector_version": "live-0.1.0"}).encode())
               for index, item in enumerate(samples)]
    result = classify_batch("enwiki", 0, len(records), records)
    assert result.records_seen == result.ignored_count == len(records) and result.revisions == ()


@pytest.mark.parametrize("start,end,records", [
    (0, 3, [(0, event())]),  # Missing records despite plausible offset span.
    (0, 2, [(0, event()), (0, event())]),  # duplicate
    (0, 2, [(1, event()), (0, event())]),  # out of order
    (0, 2, [(0, event()), (2, event())]),  # gap
    (1, 0, []),
    (True, 1, []),
    (0, True, []),
    (0, 1, [(True, event())]),
    (0, 1, [(0, bytearray(event()))]),
    (0, 1, [(0, None)]),
    (0, MAX_RECORDS + 1, []),
])
def test_invalid_record_ranges_or_shapes_fail_closed(start, end, records):
    with pytest.raises(BatchClassificationError):
        classify_batch("enwiki", start, end, records)


@pytest.mark.parametrize("payload", [
    b"", b"{bad", b"\xff", b"[]",
    b'{"wiki":"enwiki","wiki":"viwiki","type":"edit"}',
    b'{"wiki":"enwiki","type":"edit","revision":{"new":1,"new":2}}',
    b'{"wiki":"enwiki","type":"edit","x":NaN}',
    b'{"wiki":"enwiki","type":"edit","x":Infinity}',
    b'{"wiki":"enwiki","type":"edit","x":1e999}',
])
def test_strict_utf8_json_rejects_duplicates_and_nonfinite_numbers(payload):
    with pytest.raises(BatchClassificationError):
        classify_batch("enwiki", 0, 1, [(0, payload)])


@pytest.mark.parametrize("payload", [
    event(revision=None), event(revision=True), event(revision=2**63),
    event(timestamp=None), event(timestamp=True), event(timestamp=10**30),
    event(collector_version="replay-0.1.0"),
    b'{"wiki":"enwiki","type":"edit","revision":{"new":1},"meta":{"dt":"2026-01-01T00:00:00Z"}}',
    canary(wiki="enwiki"), canary(collector_version="replay-0.1.0"),
    canary(collector_version="live-"),
    canary(meta={"domain": "canary", "stream": "other"}),
])
def test_invalid_relevant_revision_or_spoofed_canary_fails_closed(payload):
    with pytest.raises(BatchClassificationError):
        classify_batch("enwiki", 0, 1, [(0, payload)])


def test_payload_and_total_batch_limits_fail_before_processing():
    with pytest.raises(BatchClassificationError):
        classify_batch("enwiki", 0, 1, [(0, b"x" * (MAX_RECORD_BYTES + 1))])
    count = MAX_BATCH_BYTES // MAX_RECORD_BYTES + 1
    with pytest.raises(BatchClassificationError):
        classify_batch("enwiki", 0, count, [(i, b"x" * MAX_RECORD_BYTES) for i in range(count)])


def test_unknown_wiki_and_unbounded_iterators_are_rejected():
    with pytest.raises(BatchClassificationError):
        classify_batch("dewiki", 0, 0, [])
    with pytest.raises(BatchClassificationError):
        classify_batch("enwiki", 0, 1, iter([(0, event())]))


def test_generic_errors_do_not_expose_payload():
    secret = "SECRET_SENTINEL"
    with pytest.raises(BatchClassificationError) as exc:
        classify_batch("enwiki", 0, 1, [(0, ('{"wiki":"' + secret + '",').encode())])
    assert secret not in str(exc.value) and secret not in repr(exc.value)
    assert exc.value.__context__ is None and exc.value.__cause__ is None
