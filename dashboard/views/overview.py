from calendar import monthrange
from datetime import datetime, time, timedelta, timezone

import altair as alt
import streamlit as st

from dashboard.api_client import APIClient
from dashboard.history_contract import same_publication
from dashboard.overview_aggregation import aggregate_activity, compare_summaries, with_accumulating_hour
from dashboard.views.history_controls import date_range, history_uses_publication, hour_window, time_unit_selector
from dashboard.views.live_freshness import render_freshness
from dashboard.views.overview_charts import render_charts
from dashboard.views.revision_history import _continuous_chart


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _history_window(first, last, period, publication_start, publication_end):
    """Map inclusive UTC dates to allowed day or publication boundaries."""
    start = datetime.combine(first, time.min, tzinfo=timezone.utc)
    end = datetime.combine(last, time.min, tzinfo=timezone.utc)
    if period == "month":
        start = start.replace(day=1)
        end = end.replace(day=1, year=end.year + (end.month == 12), month=end.month % 12 + 1)
    else:
        end += timedelta(days=1)
    return max(start, publication_start), min(end, publication_end)


def _previous_history_window(start, end, period):
    if period == "day":
        return start - (end - start), start
    months = (end.year - start.year) * 12 + end.month - start.month
    previous = start.year * 12 + start.month - 1 - months
    year, month = previous // 12, previous % 12 + 1
    return start.replace(year=year, month=month, day=min(start.day, monthrange(year, month)[1])), start


def _whole_history_period(start, end, period):
    if start >= end or any((value.hour, value.minute, value.second, value.microsecond)
                           != (0, 0, 0, 0) for value in (start, end)):
        return False
    return period == 'day' or (period == 'month' and start.day == end.day == 1)


def _same_continuity_generation(current, previous):
    return (current['wiki'] == previous['wiki']
            and current['generation'] == previous['generation']
            and _utc(current['scope_start']) == _utc(previous['scope_start']))


def _continuity_summary(payload):
    """Keep unobserved gaps unknown and allow comparison only for Full ranges."""
    statuses = {segment['status'] for segment in payload['segments']}
    observed = payload['revision_count']
    return (None if observed == 0 and 'gap' in statuses else observed,
            statuses == {'full'})


def _coverage_counts(rows):
    return {status: sum(row['coverage'] == status for row in rows) for status in ('full', 'data', 'gap')}


def _period_details(rows):
    return [{"Bắt đầu UTC": row['interval_start'], "Kết thúc UTC": row['interval_end'],
             "Coverage": row['coverage'].capitalize(),
             "Kỳ chưa trọn": (_utc(row['interval_start']) != _utc(row['bucket_start'])
                                or _utc(row['interval_end']) != _utc(row['bucket_end']))
             if 'bucket_start' in row and 'bucket_end' in row else None,
             "Revision quan sát": (None if row['coverage'] == 'gap' and not row['observed_revision_count']
                                    else row['observed_revision_count'])} for row in rows]


def _render_history(client, wiki, period):
    if history_uses_publication(wiki):
        _render_publication(client, wiki, period)
        return
    result = client.get_continuous_page_scope(wiki)
    if result.state != "ok":
        st.error(result.message or "Chưa đọc được phạm vi dữ liệu lịch sử.")
        return
    scope = result.payload
    start, end = _utc(scope["scope_start"]), _utc(scope["as_of"])
    if start >= end:
        st.info("Chưa có khoảng lịch sử để hiển thị.")
        return
    scope_key = f"{wiki}_{start.isoformat()}_{period}"
    last_date = (end - timedelta(microseconds=1)).date()
    default_first = max(start.date(), last_date - timedelta(days=29)) if period == "day" else start.date()
    dates = date_range("Khoảng ngày (UTC)", default=(default_first, last_date),
                       minimum=start.date(), maximum=last_date, key=f"overview_history_range_{scope_key}")
    if not isinstance(dates, (list, tuple)) or len(dates) != 2:
        st.info("Chọn ngày bắt đầu và ngày kết thúc.")
        return
    lower, upper = _history_window(dates[0], dates[1], period, start, end)
    if lower >= upper:
        st.warning("Khoảng thời gian không hợp lệ.")
        return
    result = client.get_policy2_revisions(wiki, start=lower, end=upper, period=period)
    if result.state != "ok":
        st.error(result.message or "Chưa đọc được dữ liệu trong khoảng đã chọn.")
        if scope.get("tx") and upper > _utc(scope["tx"]) and result.status_code == 503:
            st.info("Có thể thử chọn khoảng kết thúc trước T_x; dữ liệu sau T_x cần nguồn continuity sẵn sàng.")
        return
    payload = result.payload
    total, complete = _continuity_summary(payload)
    delta = None
    if complete and _whole_history_period(lower, upper, period):
        previous_start, previous_end = _previous_history_window(lower, upper, period)
        if previous_start >= start:
            previous = client.get_policy2_revisions(wiki, start=previous_start, end=previous_end, period=period)
            if previous.state != 'ok' and previous.status_code != 422:
                st.error(previous.message or 'Kho continuity chưa sẵn sàng; hãy thử lại.')
                return
            if previous.state == 'ok' and _same_continuity_generation(payload, previous.payload):
                baseline, previous_complete = _continuity_summary(previous.payload)
                if previous_complete and baseline:
                    delta = f"{(total - baseline) * 100 / baseline:+.1f}% so với kỳ trước"
    st.metric("Revision quan sát", "Chưa biết" if total is None else f"{total:,}", delta=delta)
    counts = _coverage_counts(payload['data'])
    unit = "ngày" if period == "day" else "tháng"
    for col, status in zip(st.columns(3), ('full', 'data', 'gap'), strict=True):
        col.metric(status.capitalize(), f"{counts[status]} kỳ {unit}")
    if any(segment['status'] == 'gap' for segment in payload['segments']):
        st.warning("Khoảng chọn có Gap; số revision quan sát có thể chưa đầy đủ.")
    known = [row for row in payload['data'] if row['coverage'] == 'full' or row['observed_revision_count'] > 0]
    if known:
        st.altair_chart(_continuous_chart(known, axis_title="Thời gian (UTC)"), use_container_width=True)
    else:
        st.info("Chưa biết số revision trong khoảng Gap.")
    st.subheader("Chi tiết kỳ")
    st.dataframe(_period_details(payload['data']),
                 hide_index=True, use_container_width=True)


def _render_publication(client, wiki, period):
    scope = client.get_history_revisions(wiki, period=period)
    if scope.state not in {"ok", "empty"}:
        st.error(scope.message or "Chưa đọc được dữ liệu lịch sử.")
        return
    publication = scope.payload
    start, end = _utc(publication["publication_start"]), _utc(publication["publication_end"])
    last = (end - timedelta(microseconds=1)).date()
    default = max(start.date(), last - timedelta(days=29)) if period == "day" else start.date()
    st.caption(f"Dữ liệu snapshot cố định đến {end:%Y-%m-%d %H:%M} UTC; không tự cập nhật theo LIVE.")
    dates = date_range("Khoảng ngày (UTC)", default=(default, last), minimum=start.date(), maximum=last,
                       key=f"overview_publication_{wiki}_{period}_{publication['dataset_version']}")
    if not isinstance(dates, (list, tuple)) or len(dates) != 2:
        st.info("Chọn ngày bắt đầu và ngày kết thúc.")
        return
    lower, upper = _history_window(dates[0], dates[1], period, start, end)
    if lower >= upper:
        st.warning("Khoảng thời gian không hợp lệ.")
        return
    result = client.get_history_revisions(wiki, start=lower, end=upper, period=period,
                                          expected_version=publication["dataset_version"])
    if result.state not in {"ok", "empty"}:
        st.error(result.message or "Chưa đọc được dữ liệu lịch sử.")
        return
    if not same_publication(publication, result.payload):
        st.error("Publication vừa thay đổi; hãy tải lại.")
        return
    rows = result.payload["data"]
    total = sum(row['revision_count'] for row in rows)
    unknown = total == 0 and any(row['coverage'] == 'gap' for row in rows)
    st.metric("Revision quan sát", "Chưa biết" if unknown else f"{total:,}")
    if result.payload["coverage"] == "gap":
        st.warning("Khoảng chọn có Gap; số revision quan sát có thể chưa đầy đủ.")
    rows = [row for row in rows if row["coverage"] != "gap" or row["revision_count"] > 0]
    if rows:
        chart = (alt.Chart(alt.Data(values=rows)).mark_bar(color="#1688ee")
                 .encode(x=alt.X("interval_start:T", title="Thời gian (UTC)", scale=alt.Scale(type="utc")),
                         x2="interval_end:T", y=alt.Y("revision_count:Q", title="Revision quan sát"),
                         tooltip=["interval_start:T", "interval_end:T", "revision_count:Q"])
                 .properties(height=300))
        st.altair_chart(chart, use_container_width=True)
    else:
        st.info("Không có dữ liệu đã biết để vẽ trong khoảng đã chọn.")


def _render_hourly(client, wiki):
    hours = hour_window(key="overview_hours")
    result = client.get_hourly_overview(wiki, hours=hours)
    if result.state not in {"ok", "empty"}:
        st.warning(result.message)
        return
    payload = result.payload
    try:
        start, end = _utc(payload["window_start"]), _utc(payload["window_end"])
        summary = aggregate_activity(payload["data"], start, end, step_minutes=60)
    except (KeyError, ValueError, TypeError):
        st.error("Phản hồi hoạt động theo giờ không đúng định dạng.")
        return
    try:
        previous = aggregate_activity(payload.get("previous_data", []),
                                      start - (end - start), start, step_minutes=60)
    except (KeyError, ValueError, TypeError):
        changes = {}
    else:
        changes = compare_summaries(summary, previous)
    charts = summary
    if payload.get("pipeline_mode") == "LIVE":
        minute_end = utc_now().replace(second=0, microsecond=0)
        hour_start = minute_end.replace(minute=0)
        live = _read_accumulating_hour(client, wiki, hour_start, minute_end)
        charts = with_accumulating_hour(summary, live, hour_start, hours)

    if not (summary.observed_minutes or charts.observed_minutes):
        st.info("Chưa có dữ liệu hoạt động theo giờ trong khoảng đã chọn.")
        return
    _render_activity(summary, changes, hourly=True, chart_summary=charts)


def _read_accumulating_hour(client, wiki, start, end):
    if start == end:
        return None
    result = client.get_activity_range(wiki, start=start, end=end)
    if result.state in {"ok", "empty"} and result.payload.get("pipeline_mode") == "LIVE":
        live = aggregate_activity(result.payload["data"], start, end)
        if live.observed_minutes:
            return live
    st.caption("Chưa có dữ liệu cho giờ hiện tại.")
    return None


def _render_activity(current, changes, *, hourly=False, chart_summary=None):
    observed_edits = current.edits_per_observed_minute
    hourly_rate = observed_edits * 60 if hourly and observed_edits is not None else observed_edits
    metrics = (
        ("Tổng sự kiện", "event_count", current.totals["event_count"]),
        ("Tổng chỉnh sửa", "edit_count", current.totals["edit_count"]),
        ("Trang mới", "new_page_count", current.totals["new_page_count"]),
        ("Sửa/giờ" if hourly else "Sửa/phút", "edits_per_observed_minute",
         hourly_rate),
    )
    for column, (label, key, value) in zip(st.columns(4), metrics, strict=True):
        delta = changes.get(key)
        formatted = "—" if value is None else (f"{value:.2f}" if key == "edits_per_observed_minute" else str(value))
        zero_change = hourly and delta == 0
        delta_label = f"{delta:+.1f}%" if delta is not None else None
        if zero_change:
            delta_label = "0.0%"
        column.metric(label, formatted, delta=delta_label,
                      delta_color="off" if zero_change else "normal", border=True)
    render_charts(chart_summary if chart_summary is not None else current, hourly=hourly)


def render(client: APIClient, wiki: str):
    st.title("Overview")
    st.write("Theo dõi tổng quan hoạt động trên Wikipedia theo thời gian thực.")
    granularity = time_unit_selector(wiki, key="overview_granularity")
    if granularity == "Giờ":
        _render_hourly(client, wiki)
        return
    if granularity != "Phút":
        _render_history(client, wiki, {"Ngày": "day", "Tháng": "month"}[granularity])
        return
    minutes = st.selectbox(
        "Khoảng thời gian", [5, 15, 30, 60], index=2,
        format_func=lambda value: f"{value} phút", key="overview_minutes",
        label_visibility="collapsed",
    )

    latest = client.get_activity(wiki, limit=1)
    if latest.state not in {"ok", "empty"}:
        st.error(latest.message)
        return
    mode = latest.payload["pipeline_mode"]
    clock_now = utc_now()
    latest_rows = latest.payload["data"]
    latest_end = None
    if latest_rows:
        try:
            latest_end = _utc(latest_rows[0]["window_end"])
            latest_start = _utc(latest_rows[0]["window_start"])
            if (latest_end.second or latest_end.microsecond
                    or latest_end - latest_start != timedelta(minutes=1)):
                raise ValueError("invalid latest window")
        except (KeyError, TypeError, ValueError):
            st.error("Cửa sổ hoạt động mới nhất không hợp lệ.")
            return
    render_freshness(mode, latest_end, clock_now, show_live=False)
    if mode == "REPLAY":
        if latest_end is None:
            st.info(f"Chưa có dữ liệu hoạt động REPLAY cho {wiki}.")
            return
        end = latest_end
    else:
        end = clock_now.replace(second=0, microsecond=0)
    start = end - timedelta(minutes=minutes)
    previous_start = start - timedelta(minutes=minutes)
    result = client.get_activity_range(wiki, start=previous_start, end=end)
    if result.state not in {"ok", "empty"}:
        st.error(result.message)
        return
    if result.payload["pipeline_mode"] != mode:
        st.error("Chế độ dữ liệu vừa thay đổi. Hãy thử lại.")
        return

    rows = result.payload["data"]
    try:
        current_rows = [row for row in rows if _utc(row["window_start"]) >= start]
        previous_rows = [row for row in rows if _utc(row["window_start"]) < start]
        current = aggregate_activity(current_rows, start, end)
        previous = aggregate_activity(previous_rows, previous_start, start)
    except (KeyError, TypeError, ValueError):
        st.error("Phản hồi activity không đúng contract; chưa thể hiển thị chỉ số.")
        return

    if not current.observed_minutes:
        st.info(f"Chưa có dữ liệu hoạt động cho {wiki} trong khoảng đã chọn.")
        return

    if mode == "LIVE" and current.observed_minutes < minutes:
        st.caption(f"Đã ghi nhận {current.observed_minutes}/{minutes} phút; dữ liệu có thể đang tích lũy hoặc còn thiếu.")

    changes = compare_summaries(current, previous)
    _render_activity(current, changes)
