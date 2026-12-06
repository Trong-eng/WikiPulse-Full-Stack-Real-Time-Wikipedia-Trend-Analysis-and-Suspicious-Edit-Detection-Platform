"""Overview visualizations keep unknown minutes and observed zero distinct."""

from datetime import datetime, timedelta, timezone

import pyarrow.ipc as ipc
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.overview_aggregation import aggregate_activity, with_accumulating_hour
from dashboard.views.overview_charts import (
    build_activity_breakdown_chart,
    build_activity_chart,
    build_edit_breakdown_chart,
    build_group_trend_chart,
)

START = datetime(2026, 11, 26, 23, 58, tzinfo=timezone.utc)


def row(index, *, events=10, edits=6, new=2, bot=2, anonymous=3):
    start = START + timedelta(minutes=index)
    return {
        "window_start": start.isoformat(),
        "window_end": (start + timedelta(minutes=1)).isoformat(),
        "event_count": events,
        "edit_count": edits,
        "new_page_count": new,
        "bot_edit_count": bot,
        "anonymous_edit_count": anonymous,
    }


def test_activity_line_keeps_gaps_as_null_and_segments_lines():
    summary = aggregate_activity([row(0), row(2, events=0, edits=0, new=0, bot=0, anonymous=0)],
                                 START, START + timedelta(minutes=3))
    spec = build_activity_chart(summary, "edit_count").to_dict()
    values = spec["data"]["values"]
    assert [item["value"] for item in values] == [6, None, 0]
    assert values[0]["segment"] != values[2]["segment"]
    assert spec["encoding"]["detail"]["field"] == "segment"
    assert spec["encoding"]["x"]["scale"]["type"] == "utc"
    assert values[2]["utc"] == "2026-11-27 00:00 UTC"
    assert "transform" not in spec


def test_activity_breakdown_calculates_disjoint_groups_and_handles_zero():
    summary = aggregate_activity([row(0)], START, START + timedelta(minutes=1))
    values = build_activity_breakdown_chart(summary).to_dict()["data"]["values"]
    assert {item["category"]: item["count"] for item in values} == {
        "Chỉnh sửa": 6, "Trang mới": 2, "Sự kiện khác": 2
    }
    zero = aggregate_activity([row(0, events=0, edits=0, new=0, bot=0, anonymous=0)],
                              START, START + timedelta(minutes=1))
    assert build_activity_breakdown_chart(zero) is None


def test_edit_breakdown_uses_edit_denominator_and_has_no_divide_by_zero():
    summary = aggregate_activity([row(0)], START, START + timedelta(minutes=1))
    values = build_edit_breakdown_chart(summary).to_dict()["data"]["values"]
    by_label = {item["category"]: item for item in values}
    assert by_label["Bot"]["count"] == 2
    assert by_label["Bot"]["percentage"] == pytest.approx(100 / 3)
    assert by_label["Ẩn danh"]["percentage"] == 50
    zero = aggregate_activity([row(0, events=0, edits=0, new=0, bot=0, anonymous=0)],
                              START, START + timedelta(minutes=1))
    assert build_edit_breakdown_chart(zero) is None


def test_group_chart_has_two_independent_segmented_series():
    summary = aggregate_activity([row(0), row(2)], START, START + timedelta(minutes=3))
    spec = build_group_trend_chart(summary).to_dict()
    values = spec["data"]["values"]
    for group, count in [("Bot", 2), ("Ẩn danh", 3)]:
        series = [item for item in values if item["group"] == group]
        assert [item["value"] for item in series] == [count, None, count]
        assert series[0]["segment"] != series[2]["segment"]
    assert spec["encoding"]["x"]["scale"]["type"] == "utc"
    assert "transform" not in spec


def test_four_charts_render_in_streamlit():
    app = AppTest.from_string(
        '''
from datetime import datetime, timedelta, timezone
from dashboard.overview_aggregation import aggregate_activity
from dashboard.views.overview_charts import render_charts
start = datetime(2026, 11, 27, tzinfo=timezone.utc)
rows = [{"window_start": start.isoformat(),
         "window_end": (start + timedelta(minutes=1)).isoformat(),
         "event_count": 10, "edit_count": 6, "new_page_count": 2,
         "bot_edit_count": 2, "anonymous_edit_count": 3}]
render_charts(aggregate_activity(rows, start, start + timedelta(minutes=2)))
'''
    ).run()
    assert not app.exception
    assert len(app.get("arrow_vega_lite_chart")) == 4
    assert app.selectbox(key="overview_activity_metric").value == "Chỉnh sửa"
    chart = app.get("arrow_vega_lite_chart")[0].proto
    assert ipc.open_stream(chart.data.data).read_all().to_pylist()[0]["value"] == 6
    app.selectbox(key="overview_activity_metric").set_value("Sự kiện").run()
    chart = app.get("arrow_vega_lite_chart")[0].proto
    assert ipc.open_stream(chart.data.data).read_all().to_pylist()[0]["value"] == 10
    app.selectbox(key="overview_activity_metric").set_value("Trang mới").run()
    chart = app.get("arrow_vega_lite_chart")[0].proto
    assert ipc.open_stream(chart.data.data).read_all().to_pylist()[0]["value"] == 2


@pytest.mark.parametrize(("hours", "step"), [(2, 1), (8, 1), (16, 2), (24, 3)])
def test_hourly_trend_ticks_use_utc_hour_boundaries(hours, step):
    hour_start = datetime(2026, 11, 27, tzinfo=timezone.utc)
    snapshot = aggregate_activity([], hour_start - timedelta(hours=hours), hour_start, step_minutes=60)
    minute_end = hour_start + timedelta(minutes=1)
    current = aggregate_activity([row(2)], hour_start, minute_end)
    trend = with_accumulating_hour(snapshot, current, hour_start, hours)
    expected = [
        {"year": stamp.year, "month": stamp.month, "date": stamp.day, "hours": stamp.hour, "utc": True}
        for stamp in (point["window_start"] for point in trend.points[::step])
    ]
    for chart in [build_activity_chart(trend, "edit_count", hourly=True), build_group_trend_chart(trend, hourly=True)]:
        spec = chart.to_dict()
        assert all(layer["encoding"]["x"]["axis"]["values"] == expected for layer in spec["layer"])
        assert spec["layer"][-1]["mark"]["filled"] is False
        assert spec["layer"][-1]["transform"] == [{"filter": "datum.accumulating"}]
