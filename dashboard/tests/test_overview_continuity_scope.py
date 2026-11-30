"""The scope selection is explicit, validated and never falls back to a snapshot."""

import copy
from datetime import date

import httpx
import pytest

from dashboard.api_client import APIClient


def scope():
    return {"wiki": "enwiki", "scope_start": "2025-11-26T09:28:16Z",
            "tx": "2026-11-29T10:41:57Z", "as_of": "2026-11-29T10:45:00Z",
            "generation": 7, "policy_version": 1}


def test_scope_route_and_exact_wiki():
    calls = []
    def serve(request):
        calls.append(request)
        return httpx.Response(200, json=scope())
    result = APIClient("http://test", transport=httpx.MockTransport(serve)).get_continuity_scope("enwiki")
    assert result.state == "ok" and result.payload == scope()
    assert calls[0].url.path == "/api/v2/history/continuity-scope"
    assert dict(calls[0].url.params) == {"wiki": "enwiki"}


@pytest.mark.parametrize("changes", [
    {"wiki": "viwiki"}, {"generation": True}, {"generation": 0},
    {"policy_version": True}, {"policy_version": 2},
    {"scope_start": "2026-11-29T10:42:00Z"},
    {"as_of": "2026-11-29T10:41:00Z"},
    {"tx": "2026-11-29T10:41:00"}, {"unexpected": "private-value"},
])
def test_invalid_scope_fails_closed(changes):
    payload = copy.deepcopy(scope())
    payload.update(changes)
    client = APIClient("http://test", transport=httpx.MockTransport(lambda _: httpx.Response(200, json=payload)))
    result = client.get_continuity_scope("enwiki")
    assert result.state == "error" and result.payload is None
    assert "private-value" not in repr(result)


def test_scope_unavailable_does_not_fallback():
    calls = []
    def serve(request):
        calls.append(request.url.path)
        return httpx.Response(503, json={"detail": {"code": "DEPENDENCY_UNAVAILABLE"}})
    result = APIClient("http://test", transport=httpx.MockTransport(serve)).get_continuity_scope("enwiki")
    assert result.state != "ok" and result.payload is None
    assert calls == ["/api/v2/history/continuity-scope"]


def test_overview_uses_continuity_and_clears_results_after_503(server, monkeypatch):
    from dashboard.api_client import APIResult
    from dashboard.tests.test_app import run_app

    state = {"available": True, "calls": []}
    monkeypatch.setattr(APIClient, "get_continuous_page_scope", lambda *_: APIResult("ok", payload=scope()))
    def series(self, wiki, *, start, end, period):
        state["calls"].append((wiki, start, end, period))
        if not state["available"]:
            return APIResult("unavailable", status_code=503, message="Chưa sẵn sàng")
        return APIResult("ok", payload={"wiki": wiki, "scope_start": scope()["scope_start"], "generation": 7,
            "revision_count": 4, "segments": [{"status": "full"}],
            "data": [{"interval_start": start.isoformat(), "interval_end": end.isoformat(),
                      "observed_revision_count": 4, "coverage": "full"}]})
    monkeypatch.setattr(APIClient, "get_policy2_revisions", series)
    app = run_app()
    app.selectbox(key="overview_granularity").set_value("Ngày").run()
    assert not app.exception and app.metric[0].value == "4"
    assert state["calls"][-1][3] == "day"
    assert len(app.get("arrow_vega_lite_chart")) == 1
    state["available"] = False
    app.run()
    assert not app.exception and not app.metric and not app.get("arrow_vega_lite_chart")
    assert app.error


def test_overview_scope_failure_cannot_show_publication(server, monkeypatch):
    from dashboard.api_client import APIResult
    from dashboard.tests.test_app import run_app

    monkeypatch.setattr(APIClient, "get_continuous_page_scope",
                        lambda *_: APIResult("unavailable", status_code=503, message="Không sẵn sàng"))
    def no_fallback(*_args, **_kwargs):
        raise AssertionError("must not use publication or query without scope")
    monkeypatch.setattr(APIClient, "get_history_revisions", no_fallback)
    monkeypatch.setattr(APIClient, "get_policy2_revisions", no_fallback)
    app = run_app()
    app.selectbox(key="overview_granularity").set_value("Tháng").run()
    assert not app.exception and not app.metric and app.error


def test_previous_period_503_clears_current_metric_and_chart(server, monkeypatch):
    from dashboard.api_client import APIResult
    from dashboard.tests.test_app import run_app

    calls = []
    monkeypatch.setattr(APIClient, "get_continuous_page_scope", lambda *_: APIResult("ok", payload=scope()))
    def series(self, wiki, *, start, end, period):
        calls.append((start, end))
        if start.month == 9:
            return APIResult("unavailable", status_code=503, message="Đang đối soát")
        return APIResult("ok", payload={"wiki": wiki, "scope_start": scope()["scope_start"],
            "generation": 7, "revision_count": 4, "segments": [{"status": "full"}],
            "data": [{"interval_start": start.isoformat(), "interval_end": end.isoformat(),
                      "observed_revision_count": 4, "coverage": "full"}]})
    monkeypatch.setattr(APIClient, "get_policy2_revisions", series)
    app = run_app()
    app.selectbox(key="overview_granularity").set_value("Ngày").run()
    app.date_input[0].set_value((date(2026, 10, 1), date(2026, 10, 30))).run()
    assert not app.exception and len(calls) >= 2
    assert not app.metric and not app.get("arrow_vega_lite_chart") and app.error


pytest_plugins = ("dashboard.tests.test_app",)
