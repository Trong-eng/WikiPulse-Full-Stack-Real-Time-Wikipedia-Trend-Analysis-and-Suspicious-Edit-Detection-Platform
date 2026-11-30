"""Trending v2 ranking and minute-history contract at the Cassandra boundary."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from wikipulse_core.serving import CassandraActivityStore

from api.app.main import create_app


def test_v2_sink_bounded_concurrency_keeps_duplicate_order_and_writes_index_last(
    settings, cassandra_boundary, trend_row, monkeypatch
):
    from wikipulse_core import serving

    calls = []

    def concurrent(session, statement, parameters):
        calls.append(list(parameters))
        assert len(calls[-1]) <= 128
        assert not cassandra_boundary.tables["trend_windows_by_duration"]
        for params in reversed(calls[-1]):
            session.execute(statement, params)

    monkeypatch.setattr(serving, "_execute_concurrent", concurrent)
    store = CassandraActivityStore(settings)
    base = {**trend_row, "duration_minutes": 15,
            "window_end": trend_row["window_start"] + timedelta(minutes=15)}
    rows = [{**base, "page_key": str(i)} for i in range(300)]
    rows.insert(1, {**base, "page_key": "0", "edit_count": 7})
    store.upsert_trends_v2(iter(rows))
    assert max(map(len, calls)) <= 128 and len(calls) >= 3
    _, result = store.get_trends_v2("enwiki", 15, base["window_start"], None, 100)
    assert next(row for row in result if row["page_key"] == "0")["edit_count"] == 7


def test_v2_sink_failure_does_not_write_index_and_retry_is_idempotent(
    settings, cassandra_boundary, trend_row, monkeypatch
):
    from wikipulse_core import serving

    calls = 0

    def concurrent(session, statement, parameters):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise ConnectionError("synthetic Cassandra failure")
        for params in parameters:
            session.execute(statement, params)

    monkeypatch.setattr(serving, "_execute_concurrent", concurrent)
    store = CassandraActivityStore(settings)
    base = {**trend_row, "duration_minutes": 15,
            "window_end": trend_row["window_start"] + timedelta(minutes=15)}
    rows = [{**base, "page_key": str(i)} for i in range(200)]
    with pytest.raises(ConnectionError):
        store.upsert_trends_v2(iter(rows))
    assert not cassandra_boundary.tables["trend_windows_by_duration"]
    store.upsert_trends_v2(iter(rows))
    assert len(cassandra_boundary.tables["page_trends_by_duration"]) == 200
    assert len(cassandra_boundary.tables["trend_windows_by_duration"]) == 1


def test_concurrent_driver_waits_for_all_results_before_reporting_failure(monkeypatch):
    import cassandra.concurrent
    from wikipulse_core.serving import _execute_concurrent

    failure = ConnectionError("synthetic failure")
    completed = []

    def execute(session, statement, parameters, *, concurrency, raise_on_first_error):
        assert concurrency == 16 and raise_on_first_error is False
        completed.extend(parameters)
        return [(False, failure), (True, None)]

    monkeypatch.setattr(cassandra.concurrent, "execute_concurrent_with_args", execute)
    with pytest.raises(ConnectionError, match="synthetic failure"):
        _execute_concurrent(object(), object(), [(1,), (2,)])
    assert completed == [(1,), (2,)]


@pytest.mark.parametrize("duration", [5, 15, 30, 60])
def test_live_latest_ranking_uses_closed_utc_minute(settings, cassandra_boundary, trend_row,
                                                     monkeypatch, duration):
    import api.app.main as main

    anchor = datetime(2026, 1, 2, 0, 0, tzinfo=timezone.utc)
    store = CassandraActivityStore(settings)
    row = {**trend_row, "window_start": anchor - timedelta(minutes=duration), "window_end": anchor}
    if duration == 5:
        store.upsert_trends([row])
    else:
        store.upsert_trends_v2([{**row, "duration_minutes": duration}])
    application = create_app(settings=SimpleNamespace(**{**vars(settings), "pipeline_mode": "LIVE"}))

    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 1, 2, 0, 0, 43, tzinfo=timezone.utc)

    monkeypatch.setattr(main, "datetime", FixedDatetime)
    with TestClient(application) as client:
        response = client.get("/api/v2/trends", params={"duration_minutes": duration})
    assert response.status_code == 200
    assert response.json()["window_end"] == "2026-01-02T00:00:00Z"
    assert [row["page_key"] for row in response.json()["data"]] == ["10"]


@pytest.mark.parametrize("duration", [5, 15, 30, 60])
def test_replay_latest_ranking_uses_last_activity_end_not_latest_future_window(
    settings, cassandra_boundary, activity_row, trend_row, duration
):
    store = CassandraActivityStore(settings)
    anchor = trend_row["window_end"].replace(tzinfo=activity_row["window_end"].tzinfo)
    store.upsert_activity([{**activity_row, "window_start": anchor - timedelta(minutes=1),
                            "window_end": anchor}])
    past_start = trend_row["window_end"] - timedelta(minutes=duration)
    rows = [{**trend_row, "window_start": past_start, "duration_minutes": duration},
            {**trend_row, "page_key": "future", "window_start": past_start + timedelta(minutes=4),
             "window_end": trend_row["window_end"] + timedelta(minutes=4),
             "duration_minutes": duration}]
    if duration == 5:
        store.upsert_trends([{k: v for k, v in row.items() if k != "duration_minutes"} for row in rows])
    else:
        store.upsert_trends_v2(rows)
    with TestClient(create_app(settings=settings)) as client:
        response = client.get("/api/v2/trends", params={"duration_minutes": duration})
    assert response.status_code == 200
    assert response.json()["window_end"] == anchor.isoformat().replace("+00:00", "Z")
    assert [row["page_key"] for row in response.json()["data"]] == ["10"]


def test_empty_partition_with_index_is_not_comparable(settings, trend_row, monkeypatch):
    store = CassandraActivityStore(settings)
    monkeypatch.setattr(store, "_select", lambda query, values: (
        [SimpleNamespace(window_start=trend_row["window_start"])]
        if "FROM trend_windows_by_wiki" in query else []
    ))
    with pytest.raises(ValueError, match="empty"):
        store.get_trends_v2("enwiki", 5, trend_row["window_start"], None, 10)


def test_rankings_filter_before_limit_and_keep_empty_namespace_window(
    settings, cassandra_boundary, trend_row
):
    store = CassandraActivityStore(settings)
    rows = [
        {**trend_row, "page_key": "a", "trend_score": .9, "namespace": 0},
        {**trend_row, "page_key": "b", "trend_score": .8, "namespace": 1},
        {**trend_row, "page_key": "c", "trend_score": .7, "namespace": 1},
    ]
    store.upsert_trends(rows)
    with TestClient(create_app(settings=settings)) as client:
        result = client.get("/api/v2/trends", params={"namespace": 1, "limit": 1,
                                                     "window_start": "2026-01-01T00:00:00Z"})
        empty = client.get("/api/v2/trends", params={"namespace": 3,
                                                    "window_start": "2026-01-01T00:00:00Z"})
        absent = client.get("/api/v2/trends", params={"window_start": "2025-12-31T23:59:00Z"})
    assert result.status_code == 200
    assert result.json()["data"][0]["page_key"] == "b"
    assert empty.json()["data"] == [] and empty.json()["window_start"] is not None
    assert absent.json()["data"] == [] and absent.json()["window_start"] is None


def test_long_window_and_sparse_minutes_across_midnight(settings, cassandra_boundary, trend_row):
    store = CassandraActivityStore(settings)
    store.upsert_trends_v2([{**trend_row, "duration_minutes": 15,
                             "window_end": trend_row["window_start"] + timedelta(minutes=15)}])
    start = trend_row["window_start"]
    store.upsert_page_activity([
        {"wiki": "enwiki", "page_key": "10", "window_start": start - timedelta(minutes=1),
         "window_end": start, "edit_count": 2, "updated_at": start},
        {"wiki": "enwiki", "page_key": "10", "window_start": start + timedelta(minutes=1),
         "window_end": start + timedelta(minutes=2), "edit_count": 3, "updated_at": start},
    ])
    with TestClient(create_app(settings=settings)) as client:
        trends = client.get("/api/v2/trends", params={"duration_minutes": 15,
                                                     "window_start": "2026-01-01T00:00:00Z"})
        history = client.get("/api/v2/trends/page-activity", params=[
            ("page_key", "10"), ("start", "2025-12-31T23:59:00Z"),
            ("end", "2026-01-01T00:02:00Z"),
        ])
    assert trends.status_code == 200 and trends.json()["data"][0]["page_key"] == "10"
    assert history.status_code == 200
    assert [x["edit_count"] for x in history.json()["data"]] == [2, 3]


@pytest.mark.parametrize("params", [
    {"page_key": ["10", "10"], "start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:01:00Z"},
    {"page_key": "10", "start": "1767225600", "end": "2026-01-01T00:01:00Z"},
    {"page_key": "10", "start": "2026-01-01T00:00:00Z", "end": "2026-01-01T01:01:00Z"},
])
def test_invalid_history_queries_fail_422(settings, cassandra_boundary, params):
    with TestClient(create_app(settings=settings)) as client:
        result = client.get("/api/v2/trends/page-activity", params=params)
    assert result.status_code == 422
    assert result.json()["detail"]["code"] == "INVALID_QUERY"


def test_ranking_ties_prior_window_and_replay_safe_upsert(settings, cassandra_boundary, trend_row):
    store = CassandraActivityStore(settings)
    rows = [
        {**trend_row, "page_key": "b", "edit_count": 8, "trend_score": .5},
        {**trend_row, "page_key": "a", "edit_count": 8, "trend_score": .5},
        {**trend_row, "page_key": "c", "edit_count": 7, "trend_score": .5},
    ]
    store.upsert_trends(rows)
    store.upsert_trends(rows)
    with TestClient(create_app(settings=settings)) as client:
        response = client.get("/api/v2/trends", params={"window_start": "2026-01-01T07:00:00+07:00"})
        bad = client.get("/api/v2/trends", params={"window_start": "1767225600"})
        invalid = client.get("/api/v2/trends", params={"duration_minutes": 10})
    assert [row["page_key"] for row in response.json()["data"]] == ["a", "b", "c"]
    assert bad.status_code == invalid.status_code == 422


def test_page_minutes_no_duplicate_on_retry_and_no_zero_for_missing(
    settings, cassandra_boundary, trend_row
):
    store = CassandraActivityStore(settings)
    start = trend_row["window_start"]
    row = {"wiki": "enwiki", "page_key": "10", "window_start": start,
           "window_end": start + timedelta(minutes=1), "edit_count": 3, "updated_at": start}
    store.upsert_page_activity([row])
    store.upsert_page_activity([row])
    with TestClient(create_app(settings=settings)) as client:
        response = client.get("/api/v2/trends/page-activity", params={
            "page_key": "10", "start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:02:00Z"
        })
    assert response.status_code == 200
    assert len(response.json()["data"]) == 1
    assert response.json()["data"][0]["edit_count"] == 3


def test_ranking_rejects_capacity_before_namespace_filter(settings, trend_row, monkeypatch):
    store = CassandraActivityStore(settings)
    row = SimpleNamespace(**trend_row)
    monkeypatch.setattr(store, "_select", lambda query, values: (
        [SimpleNamespace(window_start=trend_row["window_start"])]
        if "FROM trend_windows_by_wiki" in query else [row] * 5001
    ))
    from wikipulse_core.serving import CapacityExceeded
    with pytest.raises(CapacityExceeded):
        store.get_trends_v2("enwiki", 5, None, 1, 10)


def test_backend_unavailable_and_more_than_five_pages(settings, cassandra_boundary):
    with TestClient(create_app(settings=settings)) as client:
        invalid = client.get("/api/v2/trends/page-activity", params=[
            ("page_key", str(i)) for i in range(6)
        ] + [("start", "2026-01-01T00:00:00Z"), ("end", "2026-01-01T00:01:00Z")])
        assert invalid.status_code == 422
        cassandra_boundary.query_failure = True
        error = client.get("/api/v2/trends")
        assert error.status_code == 503
