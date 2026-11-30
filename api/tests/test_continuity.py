"""HTTP continuity tests against the real durable SQLite store."""

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from api.app import continuity

START = "2026-10-31T23:00:00Z"
TX = "2026-11-01T00:00:20Z"
END = "2026-11-01T00:03:00Z"
NOW = datetime(2026, 11, 1, 0, 4, tzinfo=timezone.utc)
ROUTES = ("continuity", "continuous-revisions")


def revision(revision_id, event_time):
    return {"revision_id": revision_id, "event_time": event_time, "page_id": 7}


@pytest.fixture
def database(tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore

    path = tmp_path / "continuity.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", START, TX, [revision(1, "2026-10-31T23:30:00Z")])
        store.observe("enwiki", [revision(2, "2026-11-01T00:00:30Z")], "sse")
    return path


@contextmanager
def client(monkeypatch, settings, config):
    from api.app.main import create_app

    for name in ("HISTORY_CONTINUITY_DATABASES", "HISTORY_PUBLICATIONS", "HISTORY_RECOVERY_DB"):
        monkeypatch.delenv(name, raising=False)
    if config is not None:
        monkeypatch.setenv("HISTORY_CONTINUITY_DATABASES", config)
    monkeypatch.setattr(continuity, "utc_now", lambda: NOW)
    activity = SimpleNamespace(health=lambda: True, close=lambda: None)
    with TestClient(create_app(settings, store_factory=lambda _: activity)) as connection:
        yield connection


def get(connection, route="continuity", **params):
    return connection.get(f"/api/v1/history/{route}", params={
        "wiki": "enwiki", "start": START, "end": END, **params,
    })


def assert_error(response, status, code):
    assert response.status_code == status, response.text
    assert response.json()["detail"]["code"] == code
    assert "data" not in response.json()


def test_scope_locator_reads_consistent_state_and_never_caches(monkeypatch, settings, database):
    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        response = connection.get('/api/v2/history/continuity-scope', params={'wiki': 'enwiki'})
        assert response.status_code == 200
        assert response.headers['cache-control'] == 'no-store'
        body = response.json()
        assert body == {'wiki': 'enwiki', 'scope_start': START, 'tx': TX,
                        'as_of': '2026-11-01T00:04:00Z', 'generation': 2, 'policy_version': 1}


def test_scope_locator_fails_closed_for_fence_and_conflict(monkeypatch, settings, database):
    from ingestion.collector.app.history_continuity import ContinuityStore

    with ContinuityStore(database) as writer:
        writer.begin_reconciliation('enwiki', frontier=TX, query_start='2026-10-31T23:55:20Z', query_end=END)
        with client(monkeypatch, settings, json.dumps({'enwiki': str(database)})) as connection:
            response = connection.get('/api/v2/history/continuity-scope', params={'wiki': 'enwiki'})
            assert_error(response, 503, 'DEPENDENCY_UNAVAILABLE')
            assert response.headers['cache-control'] == 'no-store'
            writer.db.execute('DELETE FROM reconciliation_fences')
            writer.db.execute('INSERT INTO conflicts VALUES (?,?,?,?)', ('enwiki', 1, 1.0, 2.0))
            writer.db.commit()
            response = connection.get('/api/v2/history/continuity-scope', params={'wiki': 'enwiki'})
            assert_error(response, 503, 'DEPENDENCY_UNAVAILABLE')
            assert response.headers['cache-control'] == 'no-store'


def test_scope_locator_bad_query_missing_state_and_clock(monkeypatch, settings, database):
    with client(monkeypatch, settings, json.dumps({'enwiki': str(database)})) as connection:
        for params in ({}, {'wiki': 'dewiki'}, {'wiki': 'enwiki', 'start': START}):
            response = connection.get('/api/v2/history/continuity-scope', params=params)
            assert_error(response, 422, 'INVALID_QUERY')
            assert response.headers['cache-control'] == 'no-store'
        response = connection.get('/api/v2/history/continuity-scope', params=[('wiki', 'enwiki'), ('wiki', 'enwiki')])
        assert_error(response, 422, 'INVALID_QUERY')
        monkeypatch.setattr(continuity, 'utc_now', lambda: datetime(2026, 10, 1, tzinfo=timezone.utc))
        assert_error(connection.get('/api/v2/history/continuity-scope', params={'wiki': 'enwiki'}),
                     503, 'DEPENDENCY_UNAVAILABLE')
    with sqlite3.connect(database) as db:
        db.execute('DELETE FROM state')
    with client(monkeypatch, settings, json.dumps({'enwiki': str(database)})) as connection:
        assert_error(connection.get('/api/v2/history/continuity-scope', params={'wiki': 'enwiki'}),
                     503, 'DEPENDENCY_UNAVAILABLE')


def test_scope_locator_unconfigured_and_postgres_unavailable(monkeypatch, settings, database):
    with client(monkeypatch, settings, json.dumps({'viwiki': str(database)})) as connection:
        assert_error(connection.get('/api/v2/history/continuity-scope', params={'wiki': 'enwiki'}),
                     404, 'HISTORY_NOT_FOUND')
        connection.app.state.continuity_reader.postgres_dsn = 'not-a-secret'
        response = connection.get('/api/v2/history/continuity-scope', params={'wiki': 'viwiki'})
        assert_error(response, 503, 'DEPENDENCY_UNAVAILABLE')


def test_scope_locator_snapshot_can_precede_concurrent_fence(monkeypatch, settings, database):
    from ingestion.collector.app.history_continuity import ContinuityStore

    original = ContinuityStore._check_fence
    with sqlite3.connect(database, check_same_thread=False) as writer:
        triggered = []
        def concurrent_fence(reader, wiki):
            original(reader, wiki)
            if reader.readonly and not triggered:
                triggered.append(True)
                frontier = datetime.fromisoformat(TX).timestamp()
                with writer:
                    writer.execute('INSERT INTO reconciliation_fences VALUES (?,?,?,?)',
                                   ('enwiki', frontier, frontier - 300, datetime.fromisoformat(END).timestamp()))
                    writer.execute("UPDATE state SET generation=generation+1 WHERE wiki='enwiki'")
        monkeypatch.setattr(ContinuityStore, '_check_fence', concurrent_fence)
        with client(monkeypatch, settings, json.dumps({'enwiki': str(database)})) as connection:
            first = connection.get('/api/v2/history/continuity-scope', params={'wiki': 'enwiki'})
            assert first.status_code == 200
            assert_error(connection.get('/api/v2/history/continuity-scope', params={'wiki': 'enwiki'}),
                         503, 'DEPENDENCY_UNAVAILABLE')


@pytest.mark.parametrize("route", ROUTES)
def test_api_fails_closed_until_reconciliation_commits(monkeypatch, settings, database, route):
    from ingestion.collector.app.history_continuity import ContinuityStore

    query_start = "2026-10-31T23:55:20Z"
    with ContinuityStore(database) as writer:
        writer.begin_reconciliation("enwiki", frontier=TX, query_start=query_start, query_end=END)
        with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
            assert_error(get(connection, route), 503, "DEPENDENCY_UNAVAILABLE")
            writer.commit_interval("enwiki", TX, END, [revision(2, "2026-11-01T00:00:30Z")])
            assert get(connection, route).status_code == 200


def test_real_store_segments_and_one_clock_sample(monkeypatch, settings, database):
    samples = []
    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        def clock():
            samples.append(NOW)
            return NOW

        monkeypatch.setattr(continuity, "utc_now", clock)
        response = get(connection)
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["wiki"] == "enwiki"
        assert body["scope_start"] == START
        assert body["tx"] == TX
        assert body["as_of"] == "2026-11-01T00:04:00Z"
        assert body["lag_seconds"] == 220
        assert body["revision_count"] == 2
        assert body["conflict_count"] == 0
        assert body["policy_version"] == 1
        assert body["generation"] >= 1
        assert body["segments"] == [
            {"start": START, "end": TX, "status": "full"},
            {"start": TX, "end": "2026-11-01T00:01:00Z", "status": "data"},
            {"start": "2026-11-01T00:01:00Z", "end": END, "status": "gap"},
        ]
        assert samples == [NOW]


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("microsecond", [1, 123456, 999999])
def test_microsecond_clock_accepts_real_store_lag(monkeypatch, settings, database, route, microsecond):
    from ingestion.collector.app.history_continuity import ContinuityStore

    clock = NOW.replace(microsecond=microsecond)
    with ContinuityStore(database, readonly=True) as store:
        result = store.read("enwiki", START, END, clock)
    expected_lag = (clock - datetime.fromisoformat(TX)).total_seconds()
    assert result["lag_seconds"] != expected_lag
    assert abs(result["lag_seconds"] - expected_lag) <= 0.000001
    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        monkeypatch.setattr(continuity, "utc_now", lambda: clock)
        response = get(connection, route)
        assert response.status_code == 200, response.text
        assert response.json()["as_of"] == clock.isoformat().replace("+00:00", "Z")
        assert response.json()["lag_seconds"] == result["lag_seconds"]
        assert response.json()["revision_count"] == 2


@pytest.mark.parametrize("route", ROUTES)
def test_lag_mismatch_over_one_microsecond_fails_closed(monkeypatch, settings, database, route):
    from ingestion.collector.app.history_continuity import ContinuityStore

    original = ContinuityStore._read

    def inconsistent_read(store, *args):
        result = original(store, *args)
        result["lag_seconds"] += 0.000002
        return result

    monkeypatch.setattr(ContinuityStore, "_read", inconsistent_read)
    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        assert_error(get(connection, route), 503, "DEPENDENCY_UNAVAILABLE")


@pytest.mark.parametrize("period", ["day", "week", "month"])
def test_real_series_calendar_counts_and_clipped_bounds(monkeypatch, settings, database, period):
    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        response = get(connection, "continuous-revisions", period=period)
        assert response.status_code == 200, response.text
        body = response.json()
        assert sum(row["observed_revision_count"] for row in body["data"]) == 2
        assert all(row["revision_count"] is None for row in body["data"] if row["coverage"] == "gap")
        assert body["data"][0]["interval_start"] == START
        assert body["data"][-1]["interval_end"] == END
        assert body["tx"] == TX
        assert body["segments"][-1]["status"] == "gap"
        for row in body["data"]:
            assert row["bucket_start"] <= row["interval_start"]
            assert row["interval_end"] <= row["bucket_end"]
            assert row["coverage"] in {"full", "data", "gap"}


@pytest.mark.parametrize("route", ROUTES)
def test_unconfigured_is_503_and_live_stays_healthy(monkeypatch, settings, route):
    with client(monkeypatch, settings, None) as connection:
        assert_error(get(connection, route), 503, "DEPENDENCY_UNAVAILABLE")
        assert connection.get("/health").status_code == 200


@pytest.mark.parametrize("config", ["", "{broken", "[]", "null", "{}",
                                      '{"enwiki":1}', '{"enwiki":""}',
                                      '{"../wiki":"secret"}',
                                      '{"enwiki":"file:secret?mode=rw"}',
                                      '{"enwiki":"one","enwiki":"two"}'])
def test_bad_config_is_structured_and_private(monkeypatch, settings, config):
    with client(monkeypatch, settings, config) as connection:
        response = get(connection)
        assert_error(response, 503, "DEPENDENCY_UNAVAILABLE")
        assert "secret" not in response.text
        assert connection.get("/health").status_code == 200


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("params", [
    {"start": "2026-10-31T22:59:59Z"}, {"end": START},
    {"end": "2026-11-01T00:04:01Z"}, {"start": "2026-10-31T23:00:00"},
    {"start": "2026-10-31"}, {"start": "1793487600"},
    {"wiki": "dewiki"}, {"path": "secret.sqlite"}, {"as_of": END},
])
def test_invalid_ranges_and_request_paths_rejected(monkeypatch, settings, database, route, params):
    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        assert_error(get(connection, route, **params), 422, "INVALID_QUERY")


def test_equivalent_timezone_and_request_boundaries(monkeypatch, settings, database):
    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        response = get(connection, start="2026-11-01T06:00:00+07:00")
        assert response.status_code == 200, response.text
        assert response.json() == get(connection).json()
        assert_error(get(connection, "continuous-revisions", period="hour"), 422, "INVALID_QUERY")
        duplicate = connection.get("/api/v1/history/continuity", params=[
            ("wiki", "enwiki"), ("wiki", "viwiki"), ("start", START), ("end", END),
        ])
        assert_error(duplicate, 422, "INVALID_QUERY")


@pytest.mark.parametrize("route", ROUTES)
def test_clock_rollback_is_dependency_error(monkeypatch, settings, database, route):
    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        monkeypatch.setattr(continuity, "utc_now", lambda: datetime(2026, 11, 1, tzinfo=timezone.utc))
        response = get(connection, route, end="2026-11-01T00:00:00Z")
        assert_error(response, 503, "DEPENDENCY_UNAVAILABLE")
        assert "clock" in response.json()["detail"]["message"].lower()


def test_missing_wiki_and_unavailable_database(monkeypatch, settings, database, tmp_path):
    with client(monkeypatch, settings, json.dumps({"viwiki": str(database)})) as connection:
        assert_error(get(connection, wiki="viwiki"), 404, "HISTORY_NOT_FOUND")
        assert_error(get(connection), 404, "HISTORY_NOT_FOUND")
    path = tmp_path / "absent" / "private.sqlite"
    with client(monkeypatch, settings, json.dumps({"enwiki": str(path)})) as connection:
        assert_error(get(connection), 503, "DEPENDENCY_UNAVAILABLE")
    assert not path.parent.exists()
    path = tmp_path / "corrupt.sqlite"
    path.write_bytes(b"invalid SQLite")
    with client(monkeypatch, settings, json.dumps({"enwiki": str(path)})) as connection:
        response = get(connection)
        assert_error(response, 503, "DEPENDENCY_UNAVAILABLE")
        assert str(path) not in response.text


def test_reads_never_mutate_database_and_see_new_commits(monkeypatch, settings, database):
    from ingestion.collector.app.history_continuity import ContinuityStore

    with sqlite3.connect(database) as connection:
        before = list(connection.iterdump())
    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        old = get(connection).json()
        assert get(connection, "continuous-revisions").status_code == 200
        with sqlite3.connect(database) as sql:
            assert list(sql.iterdump()) == before
        with ContinuityStore(database) as store:
            store.begin_reconciliation("enwiki", frontier=TX, query_start="2026-10-31T23:55:20Z",
                                       query_end="2026-11-01T00:02:00Z")
            store.commit_interval("enwiki", TX, "2026-11-01T00:02:00Z", [
                revision(2, "2026-11-01T00:00:30Z"),
                revision(3, "2026-11-01T00:01:30Z"),
            ])
        new = get(connection).json()
        assert new["tx"] == "2026-11-01T00:02:00Z"
        assert new["revision_count"] == 3
        assert new["generation"] > old["generation"]


@pytest.mark.parametrize("route", ROUTES)
def test_unresolved_conflict_fails_closed_for_entire_wiki(monkeypatch, settings, database, route):
    from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore

    with ContinuityStore(database) as store:
        conflicting = {**revision(2, "2026-11-01T00:00:30Z"), "page_id": 8}
        with pytest.raises(ContinuityConflict):
            store.observe("enwiki", [conflicting], "rc")
    with sqlite3.connect(database) as sql:
        before = list(sql.iterdump())
    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        response = get(connection, route, end=TX)
        assert_error(response, 503, "DEPENDENCY_UNAVAILABLE")
        assert response.json()["detail"]["source"] == "history_continuity"
        assert "conflict" in response.json()["detail"]["message"].lower()
        assert "revision_count" not in response.json()
        assert str(database) not in response.text
    with sqlite3.connect(database) as sql:
        assert list(sql.iterdump()) == before


def test_oversized_range_rejected_before_opening_database(monkeypatch, settings, tmp_path):
    path = tmp_path / "missing.sqlite"
    with client(monkeypatch, settings, json.dumps({"enwiki": str(path)})) as connection:
        response = get(connection, start="2024-11-01T00:00:00Z", end="2026-11-01T00:00:01Z")
        assert_error(response, 422, "INVALID_QUERY")
    assert not path.exists()


def test_full_zero_is_known_and_gap_count_is_unknown(monkeypatch, settings, tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore

    path = tmp_path / "zero.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("viwiki", "2026-10-30T00:00:00Z", "2026-10-31T00:00:00Z", [])
    with client(monkeypatch, settings, json.dumps({"viwiki": str(path)})) as connection:
        response = get(connection, "continuous-revisions", wiki="viwiki",
                       start="2026-10-30T00:00:00Z", end="2026-11-01T00:00:00Z")
        assert response.status_code == 200, response.text
        rows = response.json()["data"]
        assert [(row["revision_count"], row["coverage"]) for row in rows] == [
            (0, "full"), (None, "gap"),
        ]
        assert [row["observed_revision_count"] for row in rows] == [0, 0]


def test_mixed_bucket_keeps_observed_count_without_hiding_gap(monkeypatch, settings, tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore

    path = tmp_path / "mixed.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("viwiki", "2026-10-30T00:00:00Z", "2026-10-30T12:00:00Z", [
            {"revision_id": 1, "event_time": "2026-10-30T01:00:00Z", "page_id": None},
        ])
    with client(monkeypatch, settings, json.dumps({"viwiki": str(path)})) as connection:
        response = get(connection, "continuous-revisions", wiki="viwiki",
                       start="2026-10-30T00:00:00Z", end="2026-10-31T00:00:00Z")
        assert response.status_code == 200, response.text
        body = response.json()
        assert [segment["status"] for segment in body["segments"]] == ["full", "gap"]
        assert body["data"][0]["coverage"] == "gap"
        assert body["data"][0]["revision_count"] is None
        assert body["data"][0]["observed_revision_count"] == body["revision_count"] == 1


@pytest.mark.parametrize("route", ROUTES)
def test_24_calendar_months_including_leap_boundary(monkeypatch, settings, tmp_path, route):
    from ingestion.collector.app.history_continuity import ContinuityStore

    path = tmp_path / "calendar.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", "2024-02-29T00:00:00Z", "2026-02-28T00:00:00Z", [])
    with client(monkeypatch, settings, json.dumps({"enwiki": str(path)})) as connection:
        response = get(connection, route, start="2024-02-29T00:00:00Z",
                       end="2026-02-28T00:00:00Z")
        assert response.status_code == 200, response.text
        assert_error(get(connection, route, start="2024-02-29T00:00:00Z",
                         end="2026-02-28T00:00:00.000001Z"), 422, "INVALID_QUERY")


def test_real_segment_capacity_fails_without_partial_success(monkeypatch, settings, tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore

    path = tmp_path / "segments.sqlite"
    origin = NOW - timedelta(days=75)
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", origin - timedelta(minutes=1), origin, [])
        store.observe("enwiki", [revision(index + 1, origin + timedelta(minutes=index * 2))
                                for index in range(50_001)], "sse")
    with client(monkeypatch, settings, json.dumps({"enwiki": str(path)})) as connection:
        response = get(connection, start=origin.isoformat(),
                       end=(origin + timedelta(minutes=100_003)).isoformat())
        assert_error(response, 422, "INVALID_QUERY")


def test_open_reader_can_coexist_with_writer_and_observe_rollback(monkeypatch, settings, database):
    from ingestion.collector.app.history_continuity import ContinuityStore

    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        with ContinuityStore(database) as store:
            response = get(connection)
            assert response.status_code == 200, response.text
            previous = response.json()
            store.observe("enwiki", [revision(3, "2026-10-31T23:45:20Z")], "sse")
            response = get(connection, "continuous-revisions")
            assert response.status_code == 200, response.text
            body = response.json()
            assert body["tx"] == "2026-10-31T23:45:00Z"
            assert body["generation"] > previous["generation"]
            assert body["revision_count"] == 3


def test_invalid_sqlite_schema_fails_closed(monkeypatch, settings, tmp_path):
    path = tmp_path / "wrong-schema.sqlite"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE unrelated (value TEXT)")
    with client(monkeypatch, settings, json.dumps({"enwiki": str(path)})) as connection:
        assert_error(get(connection), 503, "DEPENDENCY_UNAVAILABLE")


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("value", ["private-corrupt-timestamp", 1e99])
def test_corrupt_frontier_values_return_structured_503(monkeypatch, settings, database, route, value):
    with sqlite3.connect(database) as connection:
        connection.execute("UPDATE state SET tx=? WHERE wiki=?", (value, "enwiki"))
    with client(monkeypatch, settings, json.dumps({"enwiki": str(database)})) as connection:
        response = get(connection, route)
        assert_error(response, 503, "DEPENDENCY_UNAVAILABLE")
        assert "private-corrupt" not in response.text
