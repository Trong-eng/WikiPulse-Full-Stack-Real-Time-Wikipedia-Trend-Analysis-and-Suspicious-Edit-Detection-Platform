"""Charts for observed one-minute activity, with explicit gaps in each line."""

import altair as alt
import streamlit as st

from dashboard.overview_aggregation import ActivitySummary

ACTIVITY_OPTIONS = {
    "Chỉnh sửa": "edit_count",
    "Sự kiện": "event_count",
    "Trang mới": "new_page_count",
}


def _time_axis(summary, hourly):
    axis = alt.Axis(format="%H:%M")
    scale = alt.Scale(type="utc")
    if hourly:
        hours = [point["window_start"] for point in summary.points]
        dates = [alt.DateTime(year=stamp.year, month=stamp.month, date=stamp.day,
                             hours=stamp.hour, utc=True) for stamp in hours]
        step = 3 if len(hours) >= 24 else 2 if len(hours) >= 16 else 1
        axis = alt.Axis(format="%d/%m %H:%M", values=dates[::step], labelOverlap=True)
        scale = alt.Scale(type="utc", domain=[dates[0], dates[-1]], nice=False, padding=8)
    return alt.X("time:T", title="Thời gian (UTC)", scale=scale, axis=axis)


def _trend_marks(chart, *, hourly, **style):
    if not hourly:
        return chart.mark_line(point=True, **style)
    return (chart.mark_line(**style)
            + chart.transform_filter("!datum.accumulating").mark_point(filled=True, opacity=1, **style)
            + chart.transform_filter("datum.accumulating").mark_point(filled=False, opacity=1, **style))


def _series(summary: ActivitySummary, field: str, group: str) -> list[dict]:
    """Assign a new segment after each gap, so filtered nulls cannot bridge it."""
    result = []
    segment = 0
    for point in summary.points:
        timestamp = point["window_start"]
        value = point[field]
        accumulating = point.get("accumulating", False)
        label = timestamp.strftime("%Y-%m-%d %H:%M UTC")
        if accumulating:
            label += (f" · Đang tích lũy đến {point['observed_until']:%H:%M}"
                      f" · {point['observed_minutes']}/{point['expected_minutes']} phút")
        result.append({
            "time": timestamp.isoformat(),
            "utc": label,
            "accumulating": accumulating,
            "group": group,
            "value": value,
            "segment": f"{group}-{segment}",
        })
        if value is None:
            segment += 1
    return result


def build_activity_chart(summary: ActivitySummary, field: str, *, hourly=False) -> alt.Chart | alt.LayerChart:
    """Display one selected count series and preserve gaps between observed minutes."""
    if field not in ACTIVITY_OPTIONS.values():
        raise ValueError("Unknown activity metric")
    metric_label = next(label.lower() for label, key in ACTIVITY_OPTIONS.items() if key == field)
    axis_label = f"Số {metric_label}"
    chart = (
        alt.Chart(alt.Data(values=_series(summary, field, "Hoạt động")))
        .encode(
            x=_time_axis(summary, hourly),
            y=alt.Y("value:Q", title=axis_label, scale=alt.Scale(zero=True)),
            detail=alt.Detail("segment:N"),
            order=alt.Order("time:T"),
            tooltip=[alt.Tooltip("utc:N", title="Thời gian"),
                     alt.Tooltip("value:Q", title=axis_label)],
        )
    )
    return _trend_marks(chart, hourly=hourly, color="#1688ee").properties(height=300)


def build_activity_breakdown_chart(summary: ActivitySummary) -> alt.Chart | None:
    """Display the disjoint event types only when their sum has a nonzero denominator."""
    total = summary.totals["event_count"]
    if not total:
        return None
    values = [
        {"category": label, "count": count, "percentage": count / total * 100}
        for label, count in (
            ("Chỉnh sửa", summary.totals["edit_count"]),
            ("Trang mới", summary.totals["new_page_count"]),
            ("Sự kiện khác", summary.other_event_count),
        )
    ]
    return (
        alt.Chart(alt.Data(values=values))
        .mark_arc(innerRadius=55, outerRadius=100)
        .encode(
            theta=alt.Theta("count:Q"),
            color=alt.Color("category:N", title=None, legend=alt.Legend(orient="bottom", direction="horizontal"),
                            scale=alt.Scale(domain=["Chỉnh sửa", "Trang mới", "Sự kiện khác"],
                                            range=["#1688ee", "#1c49a0", "#a1b1c5"])),
            tooltip=[alt.Tooltip("category:N", title="Loại"),
                     alt.Tooltip("count:Q", title="Số sự kiện"),
                     alt.Tooltip("percentage:Q", title="Tỷ lệ (%)", format=".1f")],
        )
        .properties(height=320)
    )


def build_edit_breakdown_chart(summary: ActivitySummary) -> alt.Chart | None:
    """Bot and anonymous are independent attributes, not a partition of edits."""
    if not summary.totals["edit_count"]:
        return None
    values = [
        {"category": "Bot", "count": summary.totals["bot_edit_count"],
         "percentage": summary.bot_percentage},
        {"category": "Ẩn danh", "count": summary.totals["anonymous_edit_count"],
         "percentage": summary.anonymous_percentage},
    ]
    return (
        alt.Chart(alt.Data(values=values))
        .mark_bar(color="#1688ee", cornerRadiusEnd=3)
        .encode(
            x=alt.X("percentage:Q", title="Tỷ lệ chỉnh sửa (%)", scale=alt.Scale(domain=[0, 100])),
            y=alt.Y("category:N", title=None, sort=["Bot", "Ẩn danh"]),
            tooltip=[alt.Tooltip("category:N", title="Nhóm"),
                     alt.Tooltip("count:Q", title="Số chỉnh sửa"),
                     alt.Tooltip("percentage:Q", title="Tỷ lệ (%)", format=".1f")],
        )
        .properties(height=180)
    )


def build_group_trend_chart(summary: ActivitySummary, *, hourly=False) -> alt.Chart | alt.LayerChart:
    """Display both edit characteristics, splitting each line at missing minutes."""
    values = _series(summary, "bot_edit_count", "Bot")
    values += _series(summary, "anonymous_edit_count", "Ẩn danh")
    chart = (
        alt.Chart(alt.Data(values=values))
        .encode(
            x=_time_axis(summary, hourly),
            y=alt.Y("value:Q", title="Số chỉnh sửa", scale=alt.Scale(zero=True)),
            color=alt.Color("group:N", title=None,
                            scale=alt.Scale(domain=["Bot", "Ẩn danh"],
                                            range=["#1688ee", "#1c49a0"])),
            detail=alt.Detail("segment:N"),
            order=alt.Order("time:T"),
            tooltip=[alt.Tooltip("utc:N", title="Thời gian"),
                     alt.Tooltip("group:N", title="Nhóm"),
                     alt.Tooltip("value:Q", title="Số chỉnh sửa")],
        )
    )
    return _trend_marks(chart, hourly=hourly).properties(height=270)


def render_charts(summary: ActivitySummary, *, hourly=False) -> None:
    """Render four charts from exactly the selected observed activity windows."""
    st.subheader("Xu hướng hoạt động")
    metric = st.selectbox(
        "Chỉ số", list(ACTIVITY_OPTIONS), key="overview_activity_metric",
        label_visibility="collapsed",
    )
    st.altair_chart(build_activity_chart(summary, ACTIVITY_OPTIONS[metric], hourly=hourly), use_container_width=True)

    with st.container(key="overview_secondary"):
        left, right = st.columns(2)
        with left:
            st.subheader("Cơ cấu hoạt động")
            breakdown = build_activity_breakdown_chart(summary)
            if breakdown is None:
                st.info("Không có sự kiện để tính cơ cấu trong dữ liệu đã nhận.")
            else:
                st.altair_chart(breakdown, use_container_width=True)

        with right:
            st.subheader("Đặc điểm chỉnh sửa")
            edits = build_edit_breakdown_chart(summary)
            if edits is None:
                st.info("Không có chỉnh sửa để tính tỷ lệ trong dữ liệu đã nhận.")
            else:
                st.altair_chart(edits, use_container_width=True)

    st.subheader("Xu hướng chỉnh sửa theo nhóm")
    st.altair_chart(build_group_trend_chart(summary, hourly=hourly), use_container_width=True)
