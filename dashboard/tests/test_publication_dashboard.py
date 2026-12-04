"""Opt-in snapshot display must use the existing publication API only."""

import pytest

from dashboard.api_client import APIClient, APIResult
from dashboard.tests.test_app import run_app

pytest_plugins = ("dashboard.tests.test_app",)


def test_wiki_override_only_routes_selected_wiki_to_continuity(server, monkeypatch):
    monkeypatch.setenv("DASHBOARD_HISTORY_SOURCE", "publication")
    monkeypatch.setenv("DASHBOARD_HISTORY_CONTINUITY_WIKIS", "viwiki")
    calls = []

    def unavailable(kind):
        def load(self, wiki, *_args, **_kwargs):
            calls.append((kind, wiki))
            return APIResult("unavailable", status_code=503)
        return load

    monkeypatch.setattr(APIClient, "get_history_revisions", unavailable("publication"))
    def scope(self, wiki):
        calls.append(("continuity", wiki))
        return APIResult("ok", {"scope_start": "2026-11-01T00:00:00Z", "tx": "2026-11-29T09:55:00Z",
                                "as_of": "2026-11-29T10:00:00Z"})

    monkeypatch.setattr(APIClient, "get_continuous_page_scope", scope)
    monkeypatch.setattr(APIClient, "get_continuous_pages", unavailable("live-pages"))
    monkeypatch.setattr(APIClient, "get_policy2_revisions", unavailable("live-revisions"))
    app = run_app()
    assert "Giờ" not in app.selectbox(key="overview_granularity").options
    app.selectbox(key="overview_granularity").set_value("Ngày").run()
    assert ("publication", "enwiki") in calls
    assert ("continuity", "enwiki") not in calls

    app.selectbox(key="wiki").set_value("viwiki").run()
    app.button(key="refresh").click().run()
    assert "Giờ" in app.selectbox(key="overview_granularity").options
    assert ("continuity", "viwiki") in calls
    assert ("publication", "viwiki") not in calls
    monkeypatch.setattr(APIClient, "get_hourly_overview", unavailable("hourly"))
    app.selectbox(key="overview_granularity").set_value("Giờ").run()
    app.selectbox(key="wiki").set_value("enwiki").run()
    app.button(key="refresh").click().run()
    overview = app.selectbox(key="overview_granularity")
    assert not app.exception and "Giờ" not in overview.options and overview.value in overview.options
    app.selectbox(key="wiki").set_value("viwiki").run()
    app.button(key="refresh").click().run()
    calls.clear()
    app.button(key="nav_Trending").click().run()
    app.selectbox(key="trends_period").set_value("Tháng").run()
    assert ("continuity", "viwiki") in calls
    assert ("live-pages", "viwiki") in calls
    assert ("publication", "viwiki") not in calls
    calls.clear()
    app.button(key="nav_Revision History").click().run()
    assert ("live-revisions", "viwiki") in calls
    assert ("publication", "viwiki") in calls
    assert not app.exception


@pytest.mark.parametrize("page,period", [("Overview", "Ngày"), ("Overview", "Tháng"),
                                        ("Trending", "Ngày"), ("Trending", "Tháng")])
@pytest.mark.parametrize("wiki", ["enwiki", "viwiki"])
def test_publication_snapshot_is_explicit_and_never_calls_continuity(server, monkeypatch, page, period, wiki):
    monkeypatch.setenv("DASHBOARD_HISTORY_SOURCE", "publication")
    calls = []
    def forbid(*_args, **_kwargs):
        raise AssertionError("snapshot view must not call continuity")
    monkeypatch.setattr(APIClient, "get_continuous_page_scope", forbid)
    monkeypatch.setattr(APIClient, "get_policy2_revisions", forbid)
    monkeypatch.setattr(APIClient, "get_continuous_pages", forbid)
    def revisions(self, wiki, *, start=None, end=None, period="day", expected_version=None):
        calls.append(("revision", wiki, expected_version))
        return APIResult("ok", {"wiki": wiki, "publication_start": "2025-11-26T09:28:16Z",
            "publication_end": "2026-11-26T09:28:16Z", "dataset_version": "v1",
            "dataset_kind": "observed", "t0": "2026-11-26T09:28:16Z", "policy_version": 1,
            "source": "revision_batch", "provenance": {}, "coverage": "unverified",
            "data": [{"interval_start": "2026-10-01T00:00:00Z", "interval_end": "2026-11-01T00:00:00Z",
                      "revision_count": 12, "coverage": "unverified"}]})
    def pages(self, wiki, *, start, end, limit, expected_version):
        calls.append(("pages", wiki, expected_version))
        return APIResult("ok", {"total_revision_count": 12, "indexed_revision_count": 9,
             "missing_page_id_count": 3, "coverage": "unverified", "data": [{"page_id": 1, "revision_count": 9}]})
    monkeypatch.setattr(APIClient, "get_history_revisions", revisions)
    monkeypatch.setattr(APIClient, "get_history_pages", pages)
    monkeypatch.setattr("dashboard.views.trending_history.resolve_titles", lambda *_: {})
    app = run_app()
    app.selectbox(key="wiki").set_value(wiki).run()
    app.button(key="refresh").click().run()
    if page == "Trending":
        app.button(key=f"nav_{page}").click().run()
        app.selectbox(key="trends_period").set_value(period).run()
    else:
        app.selectbox(key="overview_granularity").set_value(period).run()
    assert not app.exception
    assert any("snapshot" in x.value.lower() or "đóng băng" in x.value.lower() for x in app.caption)
    assert any(call[2] == "v1" for call in calls)
    assert all(call[1] == wiki for call in calls)
    assert app.metric and app.get("arrow_vega_lite_chart")
    if page == "Trending":
        assert app.metric[0].value == "9 / 12"


def test_snapshot_error_does_not_fallback(server, monkeypatch):
    monkeypatch.setenv("DASHBOARD_HISTORY_SOURCE", "publication")
    monkeypatch.setattr(APIClient, "get_history_revisions", lambda *_a, **_kw:
                        APIResult("unavailable", status_code=503, message="Không sẵn sàng"))
    monkeypatch.setattr(APIClient, "get_continuous_page_scope", lambda *_a, **_kw:
                        pytest.fail("must not fall back to continuity"))
    app = run_app()
    app.selectbox(key="overview_granularity").set_value("Ngày").run()
    assert not app.exception and app.error and not app.metric


def test_snapshot_gap_does_not_plot_unknown_zero(server, monkeypatch):
    monkeypatch.setenv("DASHBOARD_HISTORY_SOURCE", "publication")
    def revisions(self, wiki, *, start=None, end=None, period="day", expected_version=None):
        return APIResult("ok", {"wiki": wiki, "publication_start": "2025-11-26T09:28:16Z",
            "publication_end": "2026-11-26T09:28:16Z", "dataset_version": "v1",
            "dataset_kind": "observed", "t0": "2026-11-26T09:28:16Z", "policy_version": 1,
            "source": "revision_batch", "provenance": {}, "coverage": "gap", "data": [{
                "interval_start": "2026-10-01T00:00:00Z", "interval_end": "2026-11-01T00:00:00Z",
                "revision_count": 0, "coverage": "gap"}]})
    monkeypatch.setattr(APIClient, "get_history_revisions", revisions)
    app = run_app()
    app.selectbox(key="overview_granularity").set_value("Ngày").run()
    assert not app.exception and app.warning
    assert not app.get("arrow_vega_lite_chart")
    assert app.metric[0].value == "Chưa biết"


def test_snapshot_rejects_changed_scope_even_with_same_version(server, monkeypatch):
    monkeypatch.setenv("DASHBOARD_HISTORY_SOURCE", "publication")
    def revisions(self, wiki, *, start=None, end=None, period="day", expected_version=None):
        return APIResult("ok", {"wiki": wiki, "publication_start": "2025-11-26T09:28:16Z",
            "publication_end": "2026-11-26T09:28:16Z", "dataset_version": "v1",
            "dataset_kind": "observed", "t0": "2026-11-26T09:28:16Z", "policy_version": 1,
            "source": "revision_batch", "provenance": {"changed": expected_version is not None},
            "coverage": "unverified", "data": []})
    monkeypatch.setattr(APIClient, "get_history_revisions", revisions)
    app = run_app()
    app.selectbox(key="overview_granularity").set_value("Tháng").run()
    assert not app.exception and app.error and not app.metric
