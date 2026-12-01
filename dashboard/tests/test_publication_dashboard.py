"""Opt-in snapshot display must use the existing publication API only."""

import pytest

from dashboard.api_client import APIClient, APIResult
from dashboard.tests.test_app import run_app

pytest_plugins = ("dashboard.tests.test_app",)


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
