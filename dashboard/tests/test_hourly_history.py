"""Exercise the same chart suite with hourly analytics for both wikis."""
from datetime import datetime, timedelta, timezone

import pytest
from streamlit.testing.v1 import AppTest

from dashboard.api_client import APIClient, APIResult

END = datetime(2026, 12, 4, 10, tzinfo=timezone.utc)


@pytest.mark.parametrize("wiki", ["enwiki", "viwiki"])
@pytest.mark.parametrize("view,selector", [("overview", "overview_granularity"), ("trending", "trends_period")])
def test_hourly_reuses_chart_suite_without_manual_date_inputs(monkeypatch, wiki, view, selector):
    calls = []
    monkeypatch.delenv("DASHBOARD_HISTORY_SOURCE", raising=False)

    def envelope(hours):
        return {"pipeline_mode": "LIVE", "window_start": (END - timedelta(hours=hours)).isoformat(),
                "window_end": END.isoformat()}

    def activity(self, wiki, *, hours):
        calls.append((wiki, hours))
        return APIResult("ok", {**envelope(hours), "data": [{
            "window_start": (END - timedelta(hours=1)).isoformat(), "window_end": END.isoformat(),
            "edit_count": 3, "event_count": 5, "new_page_count": 1, "anonymous_edit_count": 2, "bot_edit_count": 1,
        }]})

    def trends(self, wiki, *, hours, namespace, limit):
        calls.append((wiki, hours))
        return APIResult("ok", {**envelope(hours), "data": [{
            "page_key": "9", "page_title": "Fixture", "namespace": 0, "edit_count": 4,
            "unique_editors": 3, "trend_score": 0.3, "abs_byte_delta": 103,
        }], "page_activity": {"9": [{
            "page_key": "9", "window_start": (END - timedelta(hours=1)).isoformat(), "edit_count": 4,
        }]}})

    monkeypatch.setattr(APIClient, "get_hourly_overview", activity)
    monkeypatch.setattr(APIClient, "get_hourly_trending", trends)
    app = AppTest.from_string(f"""
import streamlit as st
from dashboard.api_client import APIClient
from dashboard.views.{view} import render
st.session_state.setdefault({selector!r}, {ascii("Giờ")})
render(APIClient("http://unused.test"), {wiki!r})
""").run()
    control = app.selectbox(key=f"{'overview' if view == 'overview' else 'trends'}_hours")
    assert control.options == [f"{hours} giờ" for hours in (2, 4, 8, 16, 24)]
    assert calls[-1] == (wiki, 2)
    assert not app.checkbox and not app.date_input and not app.time_input
    for hours in (4, 8, 16, 24):
        app.selectbox(key=control.key).set_value(hours).run()
        assert not app.exception
        assert calls[-1] == (wiki, hours)
        assert len(app.get("arrow_vega_lite_chart")) == 4


@pytest.mark.parametrize("missing_hour", [False, True])
def test_hourly_overview_compares_adjacent_periods(monkeypatch, missing_hour):
    hour = timedelta(hours=1)
    end = END.replace(hour=1)

    def row(hours_ago, events, edits, new):
        stamp = end - hours_ago * hour
        return {"window_start": stamp.isoformat(), "window_end": (stamp + hour).isoformat(),
                "event_count": events, "edit_count": edits, "new_page_count": new,
                "bot_edit_count": 0, "anonymous_edit_count": 0}

    def activity(*args, **kwargs):
        previous = [row(4, 12, 6, 0), row(3, 8, 4, 0)]
        return APIResult("ok", {
            "window_start": (end - 2 * hour).isoformat(), "window_end": end.isoformat(),
            "data": [row(2, 11, 3, 1), row(1, 9, 2, 1)],
            "previous_data": previous[:1] if missing_hour else previous,
        })

    monkeypatch.setattr(APIClient, "get_hourly_overview", activity)
    app = AppTest.from_string("""
from dashboard.api_client import APIClient
from dashboard.views.overview import _render_hourly
_render_hourly(APIClient("http://unused.test"), "enwiki")
""").run()
    assert not app.exception
    expected = ["", "", "", ""] if missing_hour else ["0.0%", "-50.0%", "", "-50.0%"]
    assert [metric.delta for metric in app.metric] == expected
    assert [metric.value for metric in app.metric] == ["20", "5", "2", "2.50"]
