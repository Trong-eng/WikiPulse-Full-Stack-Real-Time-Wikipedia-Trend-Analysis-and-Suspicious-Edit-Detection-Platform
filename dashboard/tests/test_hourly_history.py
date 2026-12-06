"""Exercise the same chart suite with hourly analytics for both wikis."""
from datetime import datetime, timedelta, timezone

import pyarrow.ipc as ipc
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.api_client import APIClient, APIResult

END = datetime(2026, 12, 4, 10, tzinfo=timezone.utc)


@pytest.mark.parametrize("wiki", ["enwiki", "viwiki"])
@pytest.mark.parametrize("view,selector", [("overview", "overview_granularity"), ("trending", "trends_period")])
def test_hourly_reuses_chart_suite_without_manual_date_inputs(monkeypatch, wiki, view, selector):
    calls = []
    monkeypatch.delenv("DASHBOARD_HISTORY_SOURCE", raising=False)
    monkeypatch.setattr("dashboard.views.overview.utc_now", lambda: END)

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


@pytest.mark.parametrize("wiki", ["enwiki", "viwiki"])
def test_live_overview_accumulates_the_current_hour(monkeypatch, wiki):
    now = [END + timedelta(minutes=3, seconds=20)]
    snapshot_end = [END]
    mode = ["LIVE"]
    calls = []
    stored = []

    def row(start, end, edits):
        return {
            "window_start": start.isoformat(), "window_end": end.isoformat(),
            "event_count": edits + 2, "edit_count": edits, "new_page_count": 1,
            "bot_edit_count": 1, "anonymous_edit_count": 1,
        }

    def hourly(self, selected, *, hours):
        assert selected == wiki
        end = snapshot_end[0]
        start = end - timedelta(hours=hours)
        finished = [row(start + timedelta(hours=i), start + timedelta(hours=i + 1), 6)
                    for i in range(hours)]
        earlier = [row(start - timedelta(hours=i + 1), start - timedelta(hours=i), 3)
                   for i in range(hours)]
        return APIResult("ok", {
            "pipeline_mode": mode[0], "window_start": start.isoformat(), "window_end": end.isoformat(),
            "data": finished, "previous_data": earlier,
        })

    def minutes(self, selected, *, start, end):
        calls.append((selected, start, end))
        if stored == [None]:
            return APIResult("error", status_code=503)
        rows = [row(start + timedelta(minutes=i), start + timedelta(minutes=i + 1), 4) for i in stored]
        return APIResult("ok", {"pipeline_mode": "LIVE", "data": rows})

    def plotted_values(app):
        proto = app.get("arrow_vega_lite_chart")[0].proto
        return ipc.open_stream(proto.data.data).read_all().to_pylist()

    monkeypatch.setattr(APIClient, "get_hourly_overview", hourly)
    monkeypatch.setattr(APIClient, "get_activity_range", minutes)
    monkeypatch.setattr("dashboard.views.overview.utc_now", lambda: now[0])
    stored[:] = [0, 2]
    app = AppTest.from_string(f"""
from dashboard.api_client import APIClient
from dashboard.views.overview import _render_hourly
_render_hourly(APIClient("http://unused.test"), {wiki!r})
""").run()
    assert not app.exception
    assert calls == [(wiki, END, END + timedelta(minutes=3))]
    assert [item["value"] for item in plotted_values(app)] == [6, 6, 8]
    assert plotted_values(app)[-1]["time"] == END.isoformat()
    assert plotted_values(app)[-1]["accumulating"] is True
    assert not app.caption
    assert app.metric[1].value == "12"
    assert app.metric[1].delta == "+100.0%"

    now[0] += timedelta(minutes=1)
    stored.append(3)
    app.run()
    assert [item["value"] for item in plotted_values(app)] == [6, 6, 12]
    proto = app.get("arrow_vega_lite_chart")[1].proto
    categories = ipc.open_stream(proto.data.data).read_all().to_pylist()
    assert next(row["count"] for row in categories if row["category"] == "Chỉnh sửa") == 24
    assert app.metric[1].value == "12"

    now[0] = END + timedelta(hours=1)
    app.run()
    assert len(calls) == 2
    assert [item["value"] for item in plotted_values(app)] == [6, None, None]

    now[0] += timedelta(minutes=2)
    stored[:] = [None]
    app.run()
    assert [item["value"] for item in plotted_values(app)] == [6, None, None]
    assert any("giờ hiện tại" in caption.value for caption in app.caption)

    stored.clear()
    app.run()
    assert [item["value"] for item in plotted_values(app)] == [6, None, None]

    snapshot_end[0] += timedelta(hours=1)
    stored[:] = [0]
    app.run()
    assert [item["value"] for item in plotted_values(app)] == [6, 6, 4]

    mode[0] = "REPLAY"
    call_count = len(calls)
    app.run()
    assert len(calls) == call_count
    assert [item["value"] for item in plotted_values(app)] == [6, 6]
