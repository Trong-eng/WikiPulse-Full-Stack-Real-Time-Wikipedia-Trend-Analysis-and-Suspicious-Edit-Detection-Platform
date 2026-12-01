"""User-facing range, freshness and comparison behavior with synthetic API responses."""

from datetime import datetime, timedelta, timezone

import httpx

from dashboard.api_client import APIClient
from dashboard.tests.test_api_client import activity_payload
from dashboard.tests.test_app import ROW, run_app

pytest_plugins = ("dashboard.tests.test_app",)


def test_replay_uses_latest_data_anchor_and_sums_only_observed_rows(server):
    end = datetime(2026, 9, 28, 10, 1, tzinfo=timezone.utc)
    server["rows"] = [
        {**ROW, "window_start": (end - timedelta(minutes=i)).isoformat(),
         "window_end": (end - timedelta(minutes=i-1)).isoformat()}
        for i in (1, 2)
    ]
    app = run_app()
    assert not app.exception
    assert app.selectbox(key="overview_minutes").value == 30
    assert [m.value for m in app.metric] == ["14", "10", "4", "5.00"]
    captions = " ".join(c.value for c in app.caption)
    assert "Có dòng dữ liệu:" not in captions
    assert "Sửa/phút là trung bình" not in captions
    assert "Cửa sổ REPLAY mới nhất" not in captions
    request = server["requests"][-1]
    assert request.url.path == "/api/v1/activity/range"
    assert datetime.fromisoformat(request.url.params["end"]) == end
    assert datetime.fromisoformat(request.url.params["start"]) == end - timedelta(minutes=60)
    assert all(not m.delta for m in app.metric)


def test_replay_empty_has_no_fake_rows_and_switch_is_default_on(server):
    server["rows"] = []
    app = run_app()
    assert not app.exception
    assert not app.metric
    assert app.toggle(key="sidebar_auto_draft_overview").value is True
    assert app.info


def test_live_range_is_anchored_to_clock_and_comparison_requires_all_rows(server, monkeypatch):
    import dashboard.views.overview as overview

    now = datetime(2026, 9, 28, 10, 1, 45, tzinfo=timezone.utc)
    monkeypatch.setattr(overview, "utc_now", lambda: now)
    server["activity_mode"] = "LIVE"
    end = now.replace(second=0)
    server["rows"] = [
        {**ROW, "window_start": (end - timedelta(minutes=i)).isoformat(),
         "window_end": (end - timedelta(minutes=i - 1)).isoformat(),
         "event_count": 14 if i <= 5 else 7, "edit_count": 10 if i <= 5 else 5}
        for i in range(1, 11)
    ]
    app = run_app()
    app.selectbox(key="overview_minutes").set_value(5).run()
    assert not app.exception
    assert [m.value for m in app.metric] == ["70", "50", "10", "10.00"]
    assert app.metric[0].delta == "+100.0%"
    assert datetime.fromisoformat(server["requests"][-1].url.params["end"]) == end

    server["rows"].pop()
    app.run()
    assert not app.metric[0].delta
    assert app.selectbox(key="overview_minutes").value == 5
    app.toggle(key="sidebar_auto_draft_overview").set_value(False).run()
    app.button(key="refresh").click().run()
    assert app.toggle(key="sidebar_auto_draft_overview").value is False
    app.selectbox(key="wiki").set_value("viwiki").run()
    app.button(key="refresh").click().run()
    assert app.selectbox(key="overview_minutes").value == 5
    assert app.toggle(key="sidebar_auto_draft_overview").value is False
    app.button(key="nav_Trending").click().run()
    app.button(key="nav_Overview").click().run()
    assert app.toggle(key="sidebar_auto_draft_overview").value is False


def test_range_client_rejects_duplicate_wrong_wiki_and_outside_window():
    start = datetime(2026, 9, 28, 10, tzinfo=timezone.utc)
    end = start + timedelta(minutes=1)
    for rows in ([ROW, ROW], [{**ROW, "wiki": "viwiki"}], [
        {**ROW, "window_start": end.isoformat(),
         "window_end": (end + timedelta(minutes=1)).isoformat()}
    ]):
        client = APIClient("http://fixture-api", transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=activity_payload(rows))
        ))
        result = client.get_activity_range("enwiki", start=start, end=end)
        assert result.state == "error"


def test_live_empty_range_shows_no_fake_metrics(server, monkeypatch):
    import dashboard.views.overview as overview

    monkeypatch.setattr(overview, "utc_now", lambda: datetime(2026, 9, 28, 12, 0, tzinfo=timezone.utc))
    server["activity_mode"] = "LIVE"
    app = run_app()
    assert not app.exception
    assert not app.metric
    assert any("chưa có dữ liệu" in i.value.lower() for i in app.info)


def test_live_overview_shows_actual_stale_window_end(server, monkeypatch):
    import dashboard.views.overview as overview

    monkeypatch.setattr(overview, "utc_now", lambda: datetime(2026, 9, 28, 10, 5, tzinfo=timezone.utc))
    server["activity_mode"] = "LIVE"
    server["rows"] = [{**ROW, "window_start": "2026-09-28T10:00:00Z",
                       "window_end": "2026-09-28T10:01:00Z"}]
    app = run_app()
    assert not app.exception
    assert any("Dữ liệu chậm" in c.value and "10:01 UTC" in c.value for c in app.caption)


def test_live_overview_hides_normal_freshness_caption(server, monkeypatch):
    import dashboard.views.overview as overview

    monkeypatch.setattr(overview, "utc_now", lambda: datetime(2026, 9, 28, 10, 2, tzinfo=timezone.utc))
    server["activity_mode"] = "LIVE"
    server["rows"] = [{**ROW, "window_start": "2026-09-28T10:00:00Z",
                       "window_end": "2026-09-28T10:01:00Z"}]
    app = run_app()
    assert not any("LIVE · Cửa sổ kết thúc" in c.value for c in app.caption)


def test_live_overview_reports_incomplete_observed_minutes(server, monkeypatch):
    import dashboard.views.overview as overview

    now = datetime(2026, 9, 28, 10, 5, tzinfo=timezone.utc)
    monkeypatch.setattr(overview, "utc_now", lambda: now)
    server["activity_mode"] = "LIVE"
    server["rows"] = [{**ROW, "window_start": "2026-09-28T10:04:00Z",
                       "window_end": "2026-09-28T10:05:00Z"}]
    app = run_app()
    assert not app.exception
    assert any("1/30 phút" in caption.value for caption in app.caption)
    assert [metric.value for metric in app.metric][:3] == ["7", "5", "2"]


def test_replay_displays_metrics_without_metadata_caption(server):
    app = run_app()
    assert not app.exception
    assert app.metric
