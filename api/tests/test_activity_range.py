"""Range reads use UTC-aligned, half-open minute windows without silent truncation."""

from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from wikipulse_core.serving import CassandraActivityStore

from api.app.main import create_app


def shifted(row, minutes, wiki="enwiki"):
    return {
        **row,
        "wiki": wiki,
        "window_start": row["window_start"] + timedelta(minutes=minutes),
        "window_end": row["window_end"] + timedelta(minutes=minutes),
    }


def test_range_returns_only_half_open_rows_for_wiki(settings, activity_row, cassandra_boundary):
    store = CassandraActivityStore(settings)
    store.upsert_activity([shifted(activity_row, n) for n in range(4)])
    store.upsert_activity([shifted(activity_row, 1, "viwiki")])
    with TestClient(create_app(settings=settings)) as client:
        response = client.get("/api/v1/activity/range", params={
            "wiki": "enwiki", "start": "2026-01-01T07:01:00+07:00",
            "end": "2026-01-01T00:03:00Z",
        })
    assert response.status_code == 200
    body = response.json()
    assert [x["window_start"] for x in body["data"]] == [
        "2026-01-01T00:02:00Z", "2026-01-01T00:01:00Z"
    ]
    assert (body["source"], body["pipeline_mode"], body["provisional"]) == (
        "cassandra", "REPLAY", True
    )


def test_range_returns_all_120_minutes(settings, activity_row, cassandra_boundary):
    CassandraActivityStore(settings).upsert_activity(shifted(activity_row, n) for n in range(120))
    with TestClient(create_app(settings=settings)) as client:
        response = client.get("/api/v1/activity/range", params={
            "start": "2026-01-01T00:00:00Z", "end": "2026-01-01T02:00:00Z"
        })
    assert response.status_code == 200
    assert len(response.json()["data"]) == 120


def test_range_across_midnight_and_empty(settings, activity_row, cassandra_boundary):
    CassandraActivityStore(settings).upsert_activity([
        shifted(activity_row, -1), shifted(activity_row, 0), shifted(activity_row, 1)
    ])
    with TestClient(create_app(settings=settings)) as client:
        response = client.get("/api/v1/activity/range", params={
            "start": "2025-12-31T23:59:00Z", "end": "2026-01-01T00:01:00Z"
        })
        empty = client.get("/api/v1/activity/range", params={
            "start": "2026-01-02T00:00:00Z", "end": "2026-01-02T00:01:00Z"
        })
    assert response.status_code == 200
    assert [row["window_start"] for row in response.json()["data"]] == [
        "2026-01-01T00:00:00Z", "2025-12-31T23:59:00Z"
    ]
    assert empty.status_code == 200 and empty.json()["data"] == []


@pytest.mark.parametrize("start,end", [
    ("2026-01-01T00:00:00", "2026-01-01T00:01:00Z"),
    ("2026-01-01T00:00:01Z", "2026-01-01T00:01:00Z"),
    ("2026-01-01T00:00:00Z", "2026-01-01T00:01:01Z"),
    ("2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z"),
    ("2026-01-01T00:01:00Z", "2026-01-01T00:00:00Z"),
    ("2026-01-01T00:00:00Z", "2026-01-01T02:01:00Z"),
    ("1767225600", "2026-01-01T00:01:00Z"),
    ("2026-01-01T00:00:00Z", "1767225660"),
])
def test_range_rejects_invalid_bounds(settings, cassandra_boundary, start, end):
    with TestClient(create_app(settings=settings)) as client:
        response = client.get("/api/v1/activity/range", params={"start": start, "end": end})
    assert response.status_code == 422
    assert response.json()["detail"]["code"] == "INVALID_QUERY"


def test_range_rejects_malformed_minute_in_storage(settings, activity_row, cassandra_boundary):
    bad = shifted(activity_row, 0)
    bad["window_start"] += timedelta(seconds=1)
    bad["window_end"] += timedelta(seconds=1)
    CassandraActivityStore(settings).upsert_activity([bad])
    with TestClient(create_app(settings=settings)) as client:
        response = client.get("/api/v1/activity/range", params={
            "start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:02:00Z"
        })
    assert response.status_code == 503
    assert response.json()["detail"]["code"] == "DEPENDENCY_UNAVAILABLE"


def test_range_handles_storage_unavailability_and_invalid_wiki(settings, cassandra_boundary):
    with TestClient(create_app(settings=settings)) as client:
        params = {"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T00:02:00Z"}
        response = client.get("/api/v1/activity/range", params={**params, "wiki": "otherwiki"})
        assert response.status_code == 422
        cassandra_boundary.query_failure = True
        response = client.get("/api/v1/activity/range", params=params)
        assert response.status_code == 503
        assert response.json()["detail"]["code"] == "DEPENDENCY_UNAVAILABLE"


@pytest.mark.parametrize("malformation", ["duplicate", "outside", "wrong_wiki", "duration"])
def test_store_range_fails_closed_on_invalid_rows(settings, activity_row, monkeypatch, malformation):
    start = activity_row["window_start"]
    end = start + timedelta(minutes=2)
    second = shifted(activity_row, 1)
    if malformation == "duplicate":
        second = dict(activity_row)
    elif malformation == "outside":
        second = shifted(activity_row, 2)
    elif malformation == "wrong_wiki":
        second["wiki"] = "viwiki"
    else:
        second["window_end"] += timedelta(minutes=1)

    class FakeSession:
        def execute(self, statement, parameters):
            assert "window_start >= ? AND window_start < ?" in statement
            assert parameters == ("enwiki", start, end, 121)
            return [SimpleNamespace(**activity_row), SimpleNamespace(**second)]

    store = CassandraActivityStore(settings)
    monkeypatch.setattr(store, "_connect", lambda: FakeSession())
    monkeypatch.setattr(store, "_statement", lambda query: query)
    with pytest.raises(ValueError, match="invalid activity window"):
        store.get_activity_range("enwiki", start, end)


def test_store_range_rejects_more_than_120_driver_rows(settings, activity_row, monkeypatch):
    start = activity_row["window_start"]
    rows = [shifted(activity_row, n) for n in range(120)]
    # An extra row within 120 minutes necessarily duplicates or violates the minute grid.
    rows.append(dict(rows[-1]))

    class FakeSession:
        def execute(self, statement, parameters):
            assert parameters[-1] == 121
            return [SimpleNamespace(**row) for row in rows]

    store = CassandraActivityStore(settings)
    monkeypatch.setattr(store, "_connect", lambda: FakeSession())
    monkeypatch.setattr(store, "_statement", lambda query: query)
    with pytest.raises(ValueError):
        store.get_activity_range("enwiki", start, start + timedelta(minutes=120))
