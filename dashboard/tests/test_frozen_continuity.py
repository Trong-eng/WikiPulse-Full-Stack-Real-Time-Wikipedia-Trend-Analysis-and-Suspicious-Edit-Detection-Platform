"""Frozen v2 never masquerades as LIVE or queries after its selected cutoff."""

import json
from copy import deepcopy
from datetime import datetime, timezone

import httpx
import pytest

from dashboard.api_client import APIClient

START = datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc)
CUTOFF = datetime(2026, 11, 1, 0, 3, tzinfo=timezone.utc)
TX = "2026-11-01T00:00:20Z"
START_Z, END_Z = "2026-11-01T00:00:00Z", "2026-11-01T00:03:00Z"


def payload():
    return {"wiki": "enwiki", "scope_start": START_Z, "tx": TX, "policy_version": 1,
            "generation": 2, "revision_count": 2, "conflict_count": 0,
            "segments": [{"start": START_Z, "end": TX, "status": "full"},
                         {"start": TX, "end": END_Z, "status": "data"}],
            "period": "day", "data": [{"bucket_start": START_Z, "bucket_end": "2026-11-02T00:00:00Z",
                "interval_start": START_Z, "interval_end": END_Z, "revision_count": 2,
                "observed_revision_count": 2, "coverage": "data"}],
            "source_mode": "frozen", "is_live": False, "snapshot_cutoff": END_Z,
            "cutoff_semantics": "event_time_upper_bound", "capture_start": END_Z,
            "capture_end": "2026-11-01T00:03:01Z", "server_now": "2026-11-01T00:04:00Z",
            "snapshot_backfill_lag_seconds": 160.0,
            "snapshot_age_seconds_min": 59.0, "snapshot_age_seconds_max": 60.0}


def call(client, end=CUTOFF):
    return client.get_frozen_continuous_revisions("enwiki", start=START, end=end, period="day",
                                                   expected_scope=START, expected_cutoff=CUTOFF)


def test_frozen_client_uses_v2_and_120_seconds_without_changing_live_timeout():
    calls = []
    def serve(request):
        calls.append(request)
        return httpx.Response(200, json=payload())

    client = APIClient("http://unit.test", timeout=5, transport=httpx.MockTransport(serve))
    result = call(client)
    assert result.state == "ok"
    assert calls[0].url.path == "/api/v2/history/frozen-continuous-revisions"
    assert calls[0].extensions["timeout"]["read"] == 120
    assert client.timeout == 5


@pytest.mark.parametrize("change", ["mode", "cutoff", "clock", "lag", "count", "fence"])
def test_frozen_client_rejects_invalid_or_mislabelled_responses(change):
    body = deepcopy(payload())
    if change == "mode":
        body["is_live"] = True
    elif change == "cutoff":
        body["snapshot_cutoff"] = "2026-11-01T00:02:00Z"
    elif change == "clock":
        body["server_now"] = "2026-11-01T00:02:00Z"
    elif change == "lag":
        body["snapshot_backfill_lag_seconds"] = 0
    elif change == "count":
        body["revision_count"] = 999
    else:
        body["conflict_count"] = 1
    client = APIClient("http://unit.test", transport=httpx.MockTransport(lambda _: httpx.Response(200, json=body)))
    assert call(client).state == "error"


def test_frozen_client_never_queries_past_cutoff():
    def unexpected(_):
        pytest.fail("out-of-scope query reached API")

    client = APIClient("http://unit.test", transport=httpx.MockTransport(unexpected))
    assert call(client, end=datetime(2026, 11, 1, 0, 4, tzinfo=timezone.utc)).state == "error"


def test_frozen_error_never_echoes_untrusted_payload_or_code():
    client = APIClient("http://unit.test", transport=httpx.MockTransport(
        lambda _: httpx.Response(503, json={"detail": {"code": "synthetic-secret", "message": "private"}})))
    result = call(client)
    assert result.state == "unavailable" and result.payload is None
    assert "synthetic-secret" not in repr(result) and "private" not in repr(result)


@pytest.fixture
def frozen_view(monkeypatch):
    from streamlit.testing.v1 import AppTest

    config = {"enwiki": {"scope_start": START_Z, "cutoff": END_Z}}
    monkeypatch.setenv("DASHBOARD_FROZEN_WINDOWS", json.dumps(config))
    state = {"calls": []}

    def serve(request):
        state["calls"].append(request)
        if request.url.path == "/api/v2/history/frozen-continuous-revisions":
            return httpx.Response(200, json=payload())
        if request.url.path == "/api/v1/history/continuous-revisions":
            pytest.fail("frozen mode must not fall back to LIVE continuity")
        return httpx.Response(503, json={"detail": {"code": "DEPENDENCY_UNAVAILABLE"}})

    original = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: original(
        **{**kwargs, "transport": httpx.MockTransport(serve)}))
    state["app"] = AppTest.from_string('''
from dashboard.api_client import APIClient
from dashboard.views.revision_history import render
render(APIClient("http://unit.test"), "enwiki")
''').run()
    return state


def test_frozen_view_labels_cutoff_capture_and_frozen_tx(frozen_view):
    app = frozen_view["app"]
    assert not app.exception
    assert any(metric.label == "T_x · ảnh chụp (UTC)" for metric in app.metric)
    text = " ".join(str(item.value) for kind in ("caption", "warning", "info") for item in app.get(kind))
    assert "không realtime" in text.lower() and "biên" in text.lower() and "chụp" in text.lower()
    paths = [request.url.path for request in frozen_view["calls"]]
    assert "/api/v2/history/frozen-continuous-revisions" in paths
    assert "/api/v1/history/continuous-revisions" not in paths


def test_frozen_view_blocks_end_after_cutoff_without_request(frozen_view):
    app = frozen_view["app"]
    original = sum(request.url.path == "/api/v2/history/frozen-continuous-revisions"
                   for request in frozen_view["calls"])
    end_input = next(widget for widget in app.text_input if "end UTC" in widget.label)
    end_input.set_value("2026-11-01T00:04:00Z").run()
    assert not app.exception
    assert sum(request.url.path == "/api/v2/history/frozen-continuous-revisions"
               for request in frozen_view["calls"]) == original
    assert any("phạm vi ảnh chụp" in str(item.value).lower() for item in app.warning)


def test_invalid_frozen_config_does_not_fallback_to_v1(monkeypatch):
    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("DASHBOARD_FROZEN_WINDOWS", "bad-json")
    paths = []
    def serve(request):
        paths.append(request.url.path)
        return httpx.Response(503, json={"detail": {"code": "DEPENDENCY_UNAVAILABLE"}})

    original = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: original(
        **{**kwargs, "transport": httpx.MockTransport(serve)}))
    app = AppTest.from_string('''
from dashboard.api_client import APIClient
from dashboard.views.revision_history import render
render(APIClient("http://unit.test"), "enwiki")
''').run()
    assert not app.exception
    assert "/api/v1/history/continuous-revisions" not in paths
    assert "/api/v2/history/frozen-continuous-revisions" not in paths
    assert any("ảnh chụp" in str(item.value).lower() for item in app.warning)


def test_frozen_client_accepts_actual_v2_api_with_trusted_receipt(tmp_path, monkeypatch):
    import sqlite3
    from types import SimpleNamespace

    from fastapi.testclient import TestClient

    from api.app import continuity
    from api.app.main import create_app
    from api.tests.test_frozen_continuity import selection, set_selection
    from ingestion.collector.app.history_continuity import ContinuityStore

    path = tmp_path / "snapshot.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", START_Z, TX, [{"revision_id": 1, "event_time": START_Z}])
        store.observe("enwiki", [{"revision_id": 2, "event_time": "2026-11-01T00:01:00Z"}], "sse")
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA journal_mode=DELETE")
    set_selection(monkeypatch, selection(path))
    monkeypatch.delenv("HISTORY_CONTINUITY_POSTGRES_DSN", raising=False)
    monkeypatch.delenv("HISTORY_CONTINUITY_DATABASES", raising=False)
    monkeypatch.setattr(continuity, "utc_now", lambda: datetime(2026, 11, 1, 0, 4, tzinfo=timezone.utc))
    settings = SimpleNamespace(wiki_allowlist=("enwiki",), pipeline_mode="LIVE")
    activity = SimpleNamespace(health=lambda: True, close=lambda: None)
    with TestClient(create_app(settings, store_factory=lambda _: activity)) as server:
        def serve(request):
            response = server.get(request.url.path, params=request.url.params)
            return httpx.Response(response.status_code, json=response.json())

        result = call(APIClient("http://unit.test", transport=httpx.MockTransport(serve)))
    assert result.state == "ok", result.message
    assert result.payload["source_mode"] == "frozen" and result.payload["is_live"] is False


def test_frozen_history_auto_refresh_defaults_off_and_live_keeps_its_preference(monkeypatch):
    from pathlib import Path

    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("DASHBOARD_FROZEN_WINDOWS", json.dumps({"enwiki": {"scope_start": START_Z,
                                                                         "cutoff": END_Z}}))
    monkeypatch.setenv("WIKI_ALLOWLIST", "enwiki")
    original = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: original(**{**kwargs, "transport": httpx.MockTransport(
        lambda request: httpx.Response(200, json=payload()) if request.url.path.endswith(
            "/frozen-continuous-revisions") else httpx.Response(503, json={"detail": {"code": "DEPENDENCY_UNAVAILABLE"}})
    )}))
    app = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "app.py"), default_timeout=30).run()
    app.button(key="nav_Revision History").click().run()
    assert not app.exception
    assert app.toggle(key="sidebar_auto_draft_history_frozen").value is False
    monkeypatch.delenv("DASHBOARD_FROZEN_WINDOWS")
    app.run()
    assert not app.exception
    assert app.toggle(key="sidebar_auto_draft_history").value is True
