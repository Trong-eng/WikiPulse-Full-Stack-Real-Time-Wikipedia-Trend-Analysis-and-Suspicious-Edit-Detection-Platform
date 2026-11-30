"""Real Cassandra checks for what the driver fake cannot prove.

Run against any reachable node, e.g. a throwaway container:
CASSANDRA_IT_HOST=127.0.0.1 CASSANDRA_IT_PORT=19042 pytest -m integration api/tests
"""

import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest

pytestmark = pytest.mark.integration


@pytest.fixture
def real_store(activity_row):
    host = os.environ.get("CASSANDRA_IT_HOST")
    if not host:
        pytest.skip("Set CASSANDRA_IT_HOST to run real Cassandra integration tests")
    from wikipulse_core.config import Settings
    from wikipulse_core.serving import CassandraActivityStore, Cluster

    from api.app.init_db import initialize_database

    keyspace = f"wikipulse_it_{uuid.uuid4().hex[:12]}"
    settings = Settings(
        cassandra_host=host,
        cassandra_port=int(os.environ.get("CASSANDRA_IT_PORT", "9042")),
        cassandra_keyspace=keyspace,
    )
    initialize_database(settings, max_attempts=3, retry_delay=1)
    store = CassandraActivityStore(settings)
    yield store
    store.close()
    cluster = Cluster([settings.cassandra_host], port=settings.cassandra_port)
    try:
        cluster.connect().execute(f"DROP KEYSPACE IF EXISTS {keyspace}")
    finally:
        cluster.shutdown()


def shifted(row, minutes):
    return {
        **row,
        "window_start": row["window_start"] + timedelta(minutes=minutes),
        "window_end": row["window_end"] + timedelta(minutes=minutes),
    }


def test_schema_init_is_idempotent_on_a_real_node(real_store):
    from api.app.init_db import initialize_database

    initialize_database(real_store.settings, max_attempts=1)
    assert real_store.health() is True


def test_retries_replace_absolute_counts_on_the_real_primary_key(real_store, activity_row):
    real_store.upsert_activity([activity_row, activity_row])
    real_store.upsert_activity([{**activity_row, "event_count": 7, "edit_count": 5}])

    rows = real_store.get_activity("enwiki")
    assert len(rows) == 1
    assert (rows[0]["event_count"], rows[0]["edit_count"]) == (7, 5)


def test_latest_windows_come_first_with_bound_limit_and_utc_round_trip(
    real_store, activity_row
):
    real_store.upsert_activity([shifted(activity_row, minute) for minute in range(5)])
    real_store.upsert_activity([{**activity_row, "wiki": "viwiki"}])

    latest = real_store.get_activity("enwiki", limit=3)
    assert [row["window_start"] for row in latest] == [
        activity_row["window_start"] + timedelta(minutes=minute) for minute in (4, 3, 2)
    ]
    assert all(row["window_start"].tzinfo == timezone.utc for row in latest)
    assert all(row["wiki"] == "enwiki" for row in real_store.get_activity("enwiki", limit=100))


def test_exact_window_accepts_non_utc_offsets(real_store, activity_row):
    real_store.upsert_activity([activity_row])
    hanoi = timezone(timedelta(hours=7))

    exact = real_store.get_activity(
        "enwiki", window=activity_row["window_start"].astimezone(hanoi)
    )
    assert [row["window_start"] for row in exact] == [activity_row["window_start"]]
    assert real_store.get_activity("enwiki", window=shifted(activity_row, 9)["window_start"]) == []


# --- Contract v0.2 (W2-NHAN-01 / W3-NHAN-01)


def moved(row, minutes, **changes):
    return {
        **{k: v + timedelta(minutes=minutes) if hasattr(v, "tzinfo") else v for k, v in row.items()},
        **changes,
    }


def test_trend_retries_keep_one_row_per_page_and_latest_uses_the_index(real_store, trend_row):
    real_store.upsert_trends([trend_row, trend_row, {**trend_row, "page_key": "11",
                                                     "trend_score": 0.02}])
    real_store.upsert_trends([moved(trend_row, 1), {**moved(trend_row, 1), "edit_count": 9}])

    window, rows = real_store.get_trends("enwiki")
    assert window == moved(trend_row, 1)["window_start"].replace(tzinfo=timezone.utc)
    assert [(row["page_key"], row["edit_count"]) for row in rows] == [("10", 9)]
    window, rows = real_store.get_trends("enwiki", window=trend_row["window_start"])
    assert [row["page_key"] for row in rows] == ["10", "11"]


def test_trend_capacity_is_enforced_on_a_real_partition(real_store, trend_row):
    from wikipulse_core.serving import CAPACITY_LIMIT, CapacityExceeded

    real_store.upsert_trends({**trend_row, "page_key": str(n)} for n in range(CAPACITY_LIMIT))
    _, rows = real_store.get_trends("enwiki", limit=100)
    assert len(rows) == 100
    real_store.upsert_trends([{**trend_row, "page_key": "one-too-many"}])
    with pytest.raises(CapacityExceeded):
        real_store.get_trends("enwiki")


def test_suspicious_bucket_range_needs_no_allow_filtering(real_store, suspicious_row):
    real_store.upsert_suspicious_edits(
        moved(suspicious_row, minute, event_id=f"e{minute}") for minute in range(8)
    )
    rows = real_store.get_suspicious_edits("enwiki", minutes=3)
    assert [row["event_id"] for row in rows] == ["e7", "e6", "e5"]
    anchored = real_store.get_suspicious_edits(
        "enwiki", window=suspicious_row["bucket_start"] + timedelta(minutes=1), minutes=15
    )
    assert [row["event_id"] for row in anchored] == ["e1", "e0"]
    assert anchored[0]["risk_reasons"] == ["LARGE_DELETION"]


def test_suspicious_api_filters_before_limit_on_real_cassandra(real_store, suspicious_row):
    from fastapi.testclient import TestClient

    from api.app.main import create_app

    real_store.upsert_suspicious_edits([
        {**suspicious_row, "event_id": "fixture-bot", "is_bot": True, "risk_score": 90},
        {**suspicious_row, "event_id": "fixture-deletion", "risk_score": 80},
        {**suspicious_row, "event_id": "fixture-revert", "risk_score": 70,
         "risk_reasons": ["REVERT_PATTERN"]},
    ])
    with TestClient(create_app(settings=real_store.settings)) as client:
        default = client.get("/api/v1/suspicious-edits", params={"limit": 1})
        filtered = client.get("/api/v1/suspicious-edits", params={
            "limit": 1, "include_bots": "false", "min_score": 75,
        })
        reason = client.get("/api/v1/suspicious-edits", params={
            "limit": 1, "include_bots": "false", "risk_reason": "REVERT_PATTERN",
        })
    assert default.status_code == filtered.status_code == reason.status_code == 200
    assert [row["event_id"] for row in default.json()["data"]] == ["fixture-bot"]
    assert [(row["event_id"], row["risk_score"]) for row in filtered.json()["data"]] == [
        ("fixture-deletion", 80)
    ]
    assert [row["event_id"] for row in reason.json()["data"]] == ["fixture-revert"]


def test_event_detail_round_trip_ttl_and_empty_reason_set(real_store, event_row):
    real_store.upsert_events([{**event_row, "risk_score": 0, "risk_reasons": []}])
    detail = real_store.get_event("fixture-004")
    assert (detail["risk_score"], detail["risk_reasons"]) == (0, [])
    assert detail["event_time"] == event_row["event_time"]
    assert real_store.get_event("missing") is None
    ttl = real_store._connect().execute(
        "SELECT TTL(wiki) FROM events_by_id WHERE event_id = 'fixture-004'"
    ).one()[0]
    assert 604000 < ttl <= 604800


def test_trending_v2_real_cassandra_filters_before_limit_and_isolates_duration(real_store, trend_row):
    start = trend_row["window_start"].replace(tzinfo=timezone.utc)
    for duration in (15, 30, 60):
        common = {**trend_row, "window_start": start,
                  "window_end": start + timedelta(minutes=duration),
                  "duration_minutes": duration}
        rows = [
            {**common, "page_key": "a", "namespace": 0, "trend_score": 0.9},
            {**common, "page_key": "b", "namespace": 1, "trend_score": 0.8},
            {**common, "page_key": "c", "namespace": 1, "trend_score": 0.7},
        ]
        real_store.upsert_trends_v2(rows)
        real_store.upsert_trends_v2([rows[1], {**rows[1], "edit_count": duration}])
        window, ranked = real_store.get_trends_v2("enwiki", duration, start, 1, 1)
        assert window == start
        assert [(row["page_key"], row["edit_count"]) for row in ranked] == [("b", duration)]
        window, empty = real_store.get_trends_v2("enwiki", duration, start, 3, 10)
        assert window == start and empty == []

    assert real_store.get_trends_v2("viwiki", 15, start, None, 10) == (None, [])
    assert real_store.get_trends_v2("enwiki", 5, start, None, 10) == (None, [])


def test_page_activity_real_cassandra_sparse_midnight_retry_and_ttl(real_store):
    midnight = datetime(2026, 1, 1, tzinfo=timezone.utc)
    start, end = midnight - timedelta(minutes=1), midnight + timedelta(minutes=2)
    rows = [
        {"wiki": "enwiki", "page_key": "10", "window_start": minute,
         "window_end": minute + timedelta(minutes=1), "edit_count": count, "updated_at": midnight}
        for minute, count in ((start, 2), (midnight + timedelta(minutes=1), 3))
    ]
    real_store.upsert_page_activity(rows)
    real_store.upsert_page_activity([{**rows[0], "edit_count": 4}])
    observed = real_store.get_page_activity("enwiki", ["10"], start, end)
    assert [(row["window_start"], row["edit_count"]) for row in observed] == [
        (start, 4), (midnight + timedelta(minutes=1), 3)
    ]
    assert real_store.get_page_activity("viwiki", ["10"], start, end) == []
    statement = real_store._statement(
        "SELECT TTL(edit_count) FROM page_activity_by_minute "
        "WHERE wiki = ? AND page_key = ? AND event_day = ? AND window_start = ?"
    )
    ttl = real_store._connect().execute(statement, ("enwiki", "10", start.date(), start)).one()[0]
    assert 85700 < ttl <= 86400

    expire_soon = real_store._statement(
        "UPDATE page_activity_by_minute USING TTL 60 SET edit_count = ? "
        "WHERE wiki = ? AND page_key = ? AND event_day = ? AND window_start = ?"
    )
    real_store._connect().execute(expire_soon, (4, "enwiki", "10", start.date(), start))
    before = real_store._connect().execute(statement, ("enwiki", "10", start.date(), start)).one()[0]
    assert 0 < before <= 60
    real_store.upsert_page_activity([{**rows[0], "edit_count": 5}])
    after = real_store._connect().execute(statement, ("enwiki", "10", start.date(), start)).one()[0]
    assert 85700 < after <= 86400


def test_trending_v2_api_reads_legacy_five_minute_and_page_history_real_cassandra(
    real_store, trend_row
):
    from fastapi.testclient import TestClient

    from api.app.main import create_app

    start = trend_row["window_start"].replace(tzinfo=timezone.utc)
    real_store.upsert_trends([
        {**trend_row, "page_key": "a", "namespace": 0, "trend_score": 0.9},
        {**trend_row, "page_key": "b", "namespace": 1, "trend_score": 0.8},
    ])
    real_store.upsert_page_activity([{
        "wiki": "enwiki", "page_key": "b", "window_start": start,
        "window_end": start + timedelta(minutes=1), "edit_count": 3, "updated_at": start,
    }])
    with TestClient(create_app(settings=real_store.settings)) as client:
        result = client.get("/api/v2/trends", params={
            "duration_minutes": 5, "namespace": 1, "limit": 1,
            "window_start": start.isoformat(),
        })
        history = client.get("/api/v2/trends/page-activity", params={
            "wiki": "enwiki", "page_key": "b", "start": start.isoformat(),
            "end": (start + timedelta(minutes=2)).isoformat(),
        })
    assert result.status_code == 200
    assert result.json()["duration_minutes"] == 5
    assert [row["page_key"] for row in result.json()["data"]] == ["b"]
    assert history.status_code == 200
    assert [row["edit_count"] for row in history.json()["data"]] == [3]


def test_trending_v2_sixty_minute_real_partition_capacity(real_store, trend_row):
    from cassandra.concurrent import execute_concurrent_with_args
    from fastapi.testclient import TestClient
    from wikipulse_core.serving import CAPACITY_LIMIT, TREND_V2_FIELDS, CapacityExceeded

    from api.app.main import create_app

    start = trend_row["window_start"].replace(tzinfo=timezone.utc)
    row = {**trend_row, "window_start": start, "window_end": start + timedelta(minutes=60),
           "duration_minutes": 60, "page_key": "p0000"}
    # The regular sink establishes the index, while concurrent writes reduce fixture setup time.
    real_store.upsert_trends_v2([row])
    statement = real_store._statement(
        f"INSERT INTO page_trends_by_duration ({', '.join(TREND_V2_FIELDS)}) "
        f"VALUES ({', '.join('?' for _ in TREND_V2_FIELDS)})"
    )
    arguments = [tuple(({**row, "page_key": f"p{i:04d}"})[field]
                       for field in TREND_V2_FIELDS) for i in range(1, CAPACITY_LIMIT)]
    execute_concurrent_with_args(real_store._connect(), statement, arguments, concurrency=32)

    window, ranked = real_store.get_trends_v2("enwiki", 60, start, None, 100)
    assert window == start and len(ranked) == 100
    real_store.upsert_trends_v2([{**row, "page_key": "overflow"}])
    with pytest.raises(CapacityExceeded):
        real_store.get_trends_v2("enwiki", 60, start, None, 100)
    with TestClient(create_app(settings=real_store.settings)) as client:
        response = client.get("/api/v2/trends", params={
            "wiki": "enwiki", "duration_minutes": 60,
            "window_start": start.isoformat(), "limit": 100,
        })
    assert response.status_code == 503
    assert response.json()["detail"]["code"] == "CAPACITY_EXCEEDED"


def test_trending_v2_real_cassandra_partial_failure_and_full_retry(real_store, trend_row, monkeypatch):
    from wikipulse_core import serving

    start = trend_row["window_start"].replace(tzinfo=timezone.utc)
    base = {**trend_row, "window_start": start, "window_end": start + timedelta(minutes=60),
            "duration_minutes": 60}
    rows = [{**base, "page_key": f"p{i:03d}", "edit_count": i + 10} for i in range(150)]
    original = serving._execute_concurrent
    batches = 0

    def fail_second_batch(session, statement, parameters):
        nonlocal batches
        batches += 1
        if batches == 2:
            raise ConnectionError("injected failure between Cassandra batches")
        original(session, statement, parameters)

    monkeypatch.setattr(serving, "_execute_concurrent", fail_second_batch)
    with pytest.raises(ConnectionError, match="injected failure"):
        real_store.upsert_trends_v2(iter(rows))
    assert real_store.get_trends_v2("enwiki", 60, start, None, 100) == (None, [])
    statement = real_store._statement(
        "SELECT COUNT(*) FROM page_trends_by_duration "
        "WHERE wiki = ? AND duration_minutes = ? AND window_start = ?"
    )
    assert real_store._connect().execute(statement, ("enwiki", 60, start)).one()[0] == 128

    monkeypatch.setattr(serving, "_execute_concurrent", original)
    real_store.upsert_trends_v2(iter(rows))
    assert real_store._connect().execute(statement, ("enwiki", 60, start)).one()[0] == 150
    window, ranked = real_store.get_trends_v2("enwiki", 60, start, None, 100)
    assert window == start
    assert (ranked[0]["page_key"], ranked[0]["edit_count"]) == ("p149", 159)
