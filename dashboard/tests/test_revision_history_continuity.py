"""Synthetic HTTP and rendered-view checks for the separate LIVE continuity reader."""

import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.api_client import APIClient

START = datetime(2026, 11, 28, 9, tzinfo=timezone.utc)
END = START + timedelta(hours=1)


def continuity_payload(period=None, *, start=START, end=END, wiki="enwiki"):
    tx = start + (end - start) / 3
    observed_end = tx + timedelta(minutes=1)
    payload = {
        "wiki": wiki, "scope_start": "2026-11-01T00:00:00Z", "tx": tx.isoformat(),
        "as_of": (end + timedelta(seconds=10)).isoformat(),
        "lag_seconds": (end + timedelta(seconds=10) - tx).total_seconds(),
        "policy_version": 1, "generation": 7, "revision_count": 3, "conflict_count": 0,
        "segments": [
            {"start": start.isoformat(), "end": tx.isoformat(), "status": "full"},
            {"start": tx.isoformat(), "end": observed_end.isoformat(), "status": "data"},
            {"start": observed_end.isoformat(), "end": end.isoformat(), "status": "gap"},
        ],
    }
    subday_minutes = {"minute": 1, "5min": 5, "15min": 15, "hour": 60}
    if period in subday_minutes:
        minutes = subday_minutes[period]
        step = timedelta(minutes=minutes)
        stamp = start.replace(minute=start.minute // minutes * minutes, second=0, microsecond=0)
        data = []
        while stamp < end:
            lower, upper = max(stamp, start), min(stamp + step, end)
            coverage = "gap" if upper > observed_end else "data" if upper > tx else "full"
            count = 3 if lower <= tx < upper else 0
            data.append({"bucket_start": stamp.isoformat(), "bucket_end": (stamp + step).isoformat(),
                         "interval_start": lower.isoformat(), "interval_end": upper.isoformat(),
                         "revision_count": None if coverage == "gap" else count,
                         "observed_revision_count": count, "coverage": coverage})
            stamp += step
        payload.update(period=period, data=data)
    elif period:
        lower, upper = {"day": ("2026-11-28", "2026-11-29"),
                        "week": ("2026-11-23", "2026-11-30"),
                        "month": ("2026-11-01", "2026-12-01")}[period]
        payload.update(period=period, data=[{
            "bucket_start": lower + "T00:00:00Z", "bucket_end": upper + "T00:00:00Z",
            "interval_start": start.isoformat(), "interval_end": end.isoformat(),
            "revision_count": None, "observed_revision_count": 3, "coverage": "gap",
        }])
    return payload


def client_for(payload, status=200):
    return APIClient("http://continuity.test", transport=httpx.MockTransport(
        lambda request: httpx.Response(status, json=payload)))


@pytest.mark.parametrize("period", ["day", "week", "month"])
def test_continuous_series_preserves_scope_calendar_and_generation(period):
    payload = continuity_payload(period)
    result = client_for(payload).get_continuous_revisions("enwiki", start=START, end=END, period=period)
    assert result.state == "ok" and result.payload == payload


def test_continuity_query_uses_exact_route_and_utc_bounds():
    requests = []

    def serve(request):
        requests.append(request)
        return httpx.Response(200, json=continuity_payload())

    client = APIClient("http://continuity.test", transport=httpx.MockTransport(serve))
    result = client.get_history_continuity("enwiki", start=START.astimezone(
        timezone(timedelta(hours=7))), end=END)
    assert result.state == "ok"
    assert requests[0].url.path == "/api/v1/history/continuity"
    assert dict(requests[0].url.params) == {
        "wiki": "enwiki", "start": START.isoformat(), "end": END.isoformat()}


@pytest.mark.parametrize("mutate", [
    lambda payload: payload.update(wiki="viwiki"),
    lambda payload: payload.update(tx="2026-11-29T00:00:00Z"),
    lambda payload: payload.update(lag_seconds=-1),
    lambda payload: payload.update(lag_seconds=0),
    lambda payload: payload.update(policy_version=True),
    lambda payload: payload.update(generation=-1),
    lambda payload: payload.update(revision_count=True),
    lambda payload: payload.update(conflict_count=-1),
    lambda payload: payload.update(scope_start="2026-11-28T09:01:00Z"),
    lambda payload: payload.update(as_of="2026-11-28T09:59:00Z"),
    lambda payload: payload["segments"][0].update(status="verified"),
    lambda payload: payload["segments"][0].update(end=END.isoformat()),
    lambda payload: payload["segments"].pop(),
    lambda payload: payload.update(period="month"),
    lambda payload: payload["data"][0].update(observed_revision_count=None),
    lambda payload: payload["data"][0].update(revision_count=4),
    lambda payload: payload["data"][0].update(coverage="full"),
    lambda payload: payload["data"][0].update(interval_start="2026-11-28T09:01:00Z"),
    lambda payload: payload["data"][0].update(bucket_start="2026-11-27T00:00:00Z"),
    lambda payload: payload["data"][0].update(user_hash="synthetic-secret"),
])
def test_invalid_continuity_is_unknown_without_payload(mutate):
    payload = continuity_payload("day")
    mutate(payload)
    result = client_for(payload).get_continuous_revisions("enwiki", start=START, end=END)
    assert result.state == "error" and result.payload is None
    assert "synthetic-secret" not in repr(result)


@pytest.mark.parametrize("status,count", [("full", 0), ("gap", None)])
def test_full_zero_and_gap_unknown_remain_distinct(status, count):
    payload = continuity_payload("day")
    tx = END if status == "full" else START
    payload.update(tx=tx.isoformat(), lag_seconds=(END + timedelta(seconds=10) - tx).total_seconds(),
                   revision_count=0, segments=[{"start": START.isoformat(), "end": END.isoformat(),
                                                "status": status}])
    payload["data"][0].update(coverage=status, revision_count=count, observed_revision_count=0)
    result = client_for(payload).get_continuous_revisions("enwiki", start=START, end=END)
    assert result.state == "ok" and result.payload["data"][0]["revision_count"] is count


@pytest.fixture
def live_view(monkeypatch):
    from dashboard.views import revision_history

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return END.astimezone(tz)

    monkeypatch.setattr(revision_history, "datetime", Clock)
    state = {"status": 200, "requests": [], "gap": False}

    def serve(request):
        state["requests"].append(request)
        if request.url.path.endswith("/continuous-pages-scope") and state["status"] == 200:
            return httpx.Response(200, json={"wiki": request.url.params["wiki"],
                "scope_start": "2026-11-01T00:00:00Z", "tx": (START + timedelta(minutes=19)).isoformat(),
                "as_of": END.isoformat(), "policy_version": 2, "generation": 6})
        if request.url.path.endswith("/continuous-revisions") and state["status"] == 200:
            params = request.url.params
            payload = continuity_payload(params["period"], wiki=params["wiki"],
                                         start=datetime.fromisoformat(params["start"]),
                                         end=datetime.fromisoformat(params["end"]))
            if request.url.path.startswith('/api/v2/'):
                payload['policy_version'] = 2
            if state["gap"]:
                payload.update(tx=params["start"], revision_count=0,
                               lag_seconds=(datetime.fromisoformat(payload["as_of"])
                                            - datetime.fromisoformat(params["start"])).total_seconds(),
                               segments=[{"start": params["start"], "end": params["end"], "status": "gap"}])
                for row in payload["data"]:
                    row.update(coverage="gap", revision_count=None, observed_revision_count=0)
            return httpx.Response(200, json=payload)
        return httpx.Response(state["status"] if state["status"] != 200 else 503,
                              json={"detail": {"code": "DEPENDENCY_UNAVAILABLE",
                                               "message": "synthetic-secret"}})

    original = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: original(
        **{**kwargs, "transport": httpx.MockTransport(serve)}))
    state["app"] = AppTest.from_string('''
import streamlit as st
from dashboard.api_client import APIClient
from dashboard.views.revision_history import render
wiki = st.selectbox("Wiki", ["enwiki", "viwiki"], key="wiki")
render(APIClient("http://continuity.test"), wiki)
''').run()
    return state


def text(app):
    return "\n".join(str(element.value) for kind in ("caption", "warning", "info", "error", "markdown")
                     for element in app.get(kind))


def test_live_continuity_survives_missing_frozen_publication(live_view):
    app = live_view["app"]
    assert not app.exception
    assert any(metric.label == "T_x · LIVE (UTC)" and "09:20" in metric.value for metric in app.metric)
    assert "generation:" not in text(app) and "Khoảng LIVE đang xem:" not in text(app)
    assert "Coverage của kỳ là full/data/gap" not in text(app)
    segments = next(table.value for table in app.dataframe if "status" in table.value.columns)
    assert list(segments["status"]) == ["full", "data", "gap"]
    charts = app.get("arrow_vega_lite_chart")
    assert len(charts) == 2
    for chart, marker_type in zip(charts, ("bar", "rule"), strict=True):
        layers = json.loads(chart.proto.spec)["layer"]
        assert layers[-1]["mark"]["type"] == marker_type
        tooltip = layers[-1]["encoding"]["tooltip"]
        assert (tooltip[0] if isinstance(tooltip, list) else tooltip)["title"] == "T_x (UTC)"
        assert layers[0]["encoding"]["x"]["axis"]["offset"] == (12 if marker_type == "bar" else 8)
        assert layers[0]["encoding"]["x"]["scale"]["domain"] == [
            int(START.timestamp() * 1000), int(END.timestamp() * 1000)
        ]
    bands = json.loads(charts[1].proto.spec)["layer"][0]["data"]["values"]
    assert [band["status"] for band in bands] == ["full", "gap"]
    assert bands[0]["end"] == segments.iloc[0]["end"]
    paths = [request.url.path for request in live_view["requests"]]
    assert paths.count("/api/v2/history/continuous-revisions") == 1
    assert "/api/v1/history/continuity" not in paths


def test_live_outage_removes_prior_counts_chart_and_tx(live_view):
    app = live_view["app"]
    live_view["status"] = 503
    app.run()
    assert not app.exception and not app.get("arrow_vega_lite_chart")
    assert not any(metric.label == "T_x · LIVE (UTC)" for metric in app.metric)
    assert "Chưa thể tải dữ liệu continuity" in text(app)
    assert "API hiện trả về HTTP 503" in text(app)
    assert "synthetic-secret" not in text(app)


def test_gap_series_has_no_zero_bar(live_view):
    live_view["gap"] = True
    app = live_view["app"].run()
    charts = app.get("arrow_vega_lite_chart")
    assert not app.exception and len(charts) == 2
    layers = json.loads(charts[1].proto.spec)["layer"]
    assert layers[0]["mark"]["type"] == "rect"
    assert "(datum.observed_revision_count > 0)" in layers[1]["transform"][0]["filter"]
    assert any("status" in table.value.columns for table in app.dataframe)
    rows = next(table.value for table in app.dataframe if "revision_count" in table.value.columns)
    assert set(rows["revision_count"]) == {"Chưa biết"}


def test_period_and_wiki_query_current_live_source(live_view):
    app = live_view["app"]
    assert not app.tabs[0].selectbox
    assert [widget.key for widget in app.tabs[1].selectbox] == ["history_period"]
    app.selectbox(key="history_period").set_value("week").run()
    app.selectbox(key="wiki").set_value("viwiki").run()
    assert not app.exception
    request = next(request for request in reversed(live_view["requests"])
                   if request.url.path.endswith("/continuous-revisions"))
    assert request.url.params["period"] == "5min" and request.url.params["wiki"] == "viwiki"
    app.checkbox(key="continuity_custom").check().run()
    assert app.tabs[0].selectbox(key="history_live_period").value == "week"
    app.tabs[0].selectbox(key="history_live_period").set_value("month").run()
    assert app.tabs[1].selectbox(key="history_period").value == "month"
    request = next(request for request in reversed(live_view["requests"])
                   if request.url.path.endswith("/continuous-revisions"))
    assert request.url.params["period"] == "month"
    app.checkbox(key="continuity_custom").uncheck().run()
    assert not app.tabs[0].selectbox
    assert any(header.value == "Revision quan sát theo thời gian" for header in app.subheader)


@pytest.mark.parametrize("period", ["day", "week", "month", "minute", "5min", "15min", "hour"])
def test_client_accepts_actual_api_store_and_conflict_fails_closed(tmp_path, monkeypatch, period):
    import json
    import logging
    from types import SimpleNamespace

    from fastapi.testclient import TestClient

    from api.app import continuity
    from api.app.main import create_app
    from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore
    from ingestion.collector.app.history_monotonic_kafka import MonotonicKafkaWriter

    path = tmp_path / "continuity.sqlite"
    tx = START + timedelta(minutes=20)
    revision = {"revision_id": 1, "event_time": (START + timedelta(minutes=2)).isoformat(), "page_id": 7}
    recent_revision = {"revision_id": 2, "event_time": (tx + timedelta(seconds=30)).isoformat(), "page_id": 7}
    policy2 = period in {"minute", "5min", "15min", "hour"}
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", START, tx.isoformat(), [revision])
        store.observe("enwiki", [recent_revision], "sse")
        if policy2:
            store.initialize_kafka_offsets("raw", {0: (None, 0)})
            MonotonicKafkaWriter.install(store, "enwiki", topic="raw", partitions=(0,))
    monkeypatch.setenv("HISTORY_CONTINUITY_DATABASES", json.dumps({"enwiki": str(path)}))
    monkeypatch.delenv("HISTORY_PUBLICATIONS", raising=False)
    monkeypatch.delenv("HISTORY_RECOVERY_DB", raising=False)
    monkeypatch.setattr(continuity, "utc_now", lambda: END + timedelta(seconds=10))
    settings = SimpleNamespace(wiki_allowlist=("enwiki",), pipeline_mode="LIVE")
    activity = SimpleNamespace(health=lambda: True, close=lambda: None)
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    try:
        with TestClient(create_app(settings, store_factory=lambda _: activity)) as server:
            def serve(request):
                response = server.get(request.url.path, params=request.url.params)
                return httpx.Response(response.status_code, json=response.json())

            client = APIClient("http://continuity.test", transport=httpx.MockTransport(serve))
            read = client.get_policy2_revisions if policy2 else client.get_continuous_revisions
            result = read("enwiki", start=START, end=END, period=period)
            assert result.state == "ok", result.message
            assert result.payload["revision_count"] == 2
            assert {segment["status"] for segment in result.payload["segments"]} == {"full", "data", "gap"}
            with ContinuityStore(path) as store:
                with pytest.raises(ContinuityConflict):
                    store.observe("enwiki", [{**(recent_revision if policy2 else revision), "page_id": 8}], "rc")
            failed = read("enwiki", start=START, end=END, period=period)
            assert failed.state == "unavailable" and failed.status_code == 503
            assert failed.payload is None and "chưa biết" in failed.message
    finally:
        for handler in root.handlers:
            if handler not in handlers:
                handler.close()
        root.handlers, root.level = handlers, level
