"""Trending comparisons and observed, per-page one-minute edit history."""

from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import altair as alt
import streamlit as st

from dashboard.api_client import APIClient, APIResult
from dashboard.views.history_controls import hour_window, time_unit_selector
from dashboard.views.live_freshness import render_freshness

NAMESPACES = {"Tất cả": None, "Bài viết": 0, "Thảo luận": 1,
              "Thành viên": 2, "Thảo luận thành viên": 3}


def _utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _wikipedia_url(wiki: str, title: str | None) -> str | None:
    if not title:
        return None
    lang = wiki[:-4] if wiki.endswith("wiki") and len(wiki) > 4 else "en"
    return f"https://{lang}.wikipedia.org/wiki/{quote(title.replace(' ', '_'), safe=':/_')}"


def rank_changes(current: list[dict], previous: list[dict] | None) -> dict[str, str]:
    """Compare returned rankings only; an absent prior response is never a new entry."""
    if previous is None:
        return {row["page_key"]: "N/A" for row in current}
    before = {row["page_key"]: index for index, row in enumerate(previous, 1)}
    result = {}
    for index, row in enumerate(current, 1):
        old = before.get(row["page_key"])
        if old is None:
            result[row["page_key"]] = "Vào Top-N"
        elif old == index:
            result[row["page_key"]] = "—"
        else:
            difference = old - index
            result[row["page_key"]] = f"{'↑' if difference > 0 else '↓'} {abs(difference)}"
    return result


def _size(value: int) -> str:
    if value >= 1024 ** 2:
        return f"{value / 1024 ** 2:.1f} MiB"
    if value >= 1024:
        return f"{value / 1024:.1f} KiB"
    return f"{value} B"


def _matching_history_mode(result: APIResult, mode: str) -> APIResult:
    if result.state in {"ok", "empty"} and result.payload.get("pipeline_mode") != mode:
        return APIResult("error", message="Chế độ dữ liệu vừa thay đổi. Hãy thử lại.")
    return result


def _chart_data(rows: list[dict]) -> list[dict]:
    return [{"page_key": row["page_key"], "title": row.get("page_title") or row["page_key"],
             "rank": index, "label": f"{index}. {row.get('page_title') or row['page_key']}",
             "score": row["trend_score"], "edits": row["edit_count"],
             "editors": row["unique_editors"], "bytes": row["abs_byte_delta"]}
            for index, row in enumerate(rows, 1)]


def _table_rows(wiki: str, rows: list[dict], titles: dict[str, str],
                changes: dict[str, str]) -> list[dict]:
    namespace_labels = {value: name for name, value in NAMESPACES.items() if value is not None}
    return [{"Hạng": i, "Biến động": changes[row["page_key"]],
             "Trang": titles[row["page_key"]], "Liên kết": _wikipedia_url(wiki, row.get("page_title")),
             "Điểm": round(float(row["trend_score"]), 4), "Chỉnh sửa": row["edit_count"],
             "Biên tập viên ước tính": row["unique_editors"],
             "Thay đổi nội dung": row["abs_byte_delta"],
             "Namespace": namespace_labels.get(row.get("namespace"), str(row.get("namespace") or "—"))}
            for i, row in enumerate(rows, 1)]


def _tooltip():
    return [alt.Tooltip("title:N", title="Trang"), alt.Tooltip("score:Q", title="Điểm", format=".4f"),
            alt.Tooltip("edits:Q", title="Chỉnh sửa"),
            alt.Tooltip("editors:Q", title="Biên tập viên ước tính"),
            alt.Tooltip("bytes:Q", title="Tổng độ lớn thay đổi (B)")]


def _select_chart_page(chart_key: str, detail_key: str, valid_keys: set[str]) -> None:
    state = st.session_state.get(chart_key, {})
    points = state.get("selection", {}).get("page", [])
    if isinstance(points, list) and points and isinstance(points[0], dict):
        page = points[0].get("page_key")
        if page in valid_keys:
            st.session_state[detail_key] = page


def _select_table_page(table_key: str, detail_key: str, keys: list[str]) -> None:
    state = st.session_state.get(table_key, {})
    selected = state.get("selection", {}).get("rows", [])
    if selected and isinstance(selected[0], int) and 0 <= selected[0] < len(keys):
        st.session_state[detail_key] = keys[selected[0]]


def _timeline(rows: list[dict], keys: list[str], titles: dict[str, str],
              start: datetime, end: datetime, *, step_minutes=1) -> list[dict]:
    by_key_time = {(r["page_key"], _utc(r["window_start"])): r["edit_count"] for r in rows}
    points = []
    for key in keys:
        segment = 0
        step = timedelta(minutes=step_minutes)
        for index in range((end - start) // step):
            when = start + index * step
            count = by_key_time.get((key, when))
            points.append({"time": when.isoformat(), "utc": when.strftime("%Y-%m-%d %H:%M UTC"),
                           "page_key": key, "title": titles[key], "count": count,
                           "segment": f"{key}-{segment}"})
            if count is None:
                segment += 1
    return points


def _timeline_chart(points: list[dict], *, hourly=False) -> alt.Chart:
    return (alt.Chart(alt.Data(values=points)).mark_line(point=True).encode(
        x=alt.X("time:T", title="Thời gian (UTC)", scale=alt.Scale(type="utc"),
                axis=alt.Axis(format="%d/%m %H:%M" if hourly else "%H:%M")),
        y=alt.Y("count:Q", title="Chỉnh sửa mỗi giờ" if hourly else "Chỉnh sửa mỗi phút",
                scale=alt.Scale(zero=True)),
        color=alt.Color("title:N", title="Trang", legend=alt.Legend(orient="bottom", columns=2, labelLimit=220)),
        detail="segment:N", order="time:T",
        tooltip=[alt.Tooltip("utc:N", title="Thời gian"),
                 alt.Tooltip("title:N", title="Trang"), alt.Tooltip("count:Q", title="Chỉnh sửa")],
    ).properties(height=290))


def render(client: APIClient, wiki: str):
    st.title("Trending")
    st.write("Khám phá những trang Wikipedia đang có hoạt động chỉnh sửa nổi bật.")
    period = time_unit_selector(wiki, key="trends_period")
    if period in ("Ngày", "Tháng"):
        from dashboard.views.trending_history import render_history

        render_history(client, wiki, period)
        return
    hourly = period == "Giờ"
    durations = [5, 15, 30, 60]
    limits = [10, 20, 50, 100]
    namespaces = list(NAMESPACES)
    duration_saved = st.session_state.get("trends_duration_saved", 5)
    limit_saved = st.session_state.get(f"trends_limit_saved_{wiki}", 10)
    namespace_saved = st.session_state.get("trends_namespace_saved", "Tất cả")
    c1, c2, c3 = st.columns(3)
    with c1:
        if hourly:
            duration = hour_window(key="trends_hours")
        else:
            duration = st.selectbox("Khoảng tính xu hướng", durations,
                                    index=durations.index(duration_saved),
                                    format_func=lambda n: f"{n} phút", key="trends_duration")
    with c2:
        limit = st.selectbox("Số trang hiển thị (Top-N)", limits, index=limits.index(limit_saved),
                             key=f"trends_limit_{wiki}")
    with c3:
        namespace_name = st.selectbox("Namespace", namespaces,
                                      index=namespaces.index(namespace_saved), key="trends_namespace")
    if not hourly:
        st.session_state["trends_duration_saved"] = duration
    st.session_state[f"trends_limit_saved_{wiki}"] = limit
    st.session_state["trends_namespace_saved"] = namespace_name
    namespace = NAMESPACES[namespace_name]

    if hourly:
        result = client.get_hourly_trending(wiki, hours=duration, namespace=namespace, limit=limit)
    else:
        result = client.get_trends_v2(wiki, duration_minutes=duration, namespace=namespace, limit=limit)
    if result.state not in {"ok", "empty"}:
        st.warning(result.message) if hourly else st.error(result.message)
        return
    payload = result.payload
    rows = payload["data"]
    window_end = _utc(payload["window_end"]) if payload.get("window_end") else None
    render_freshness(payload["pipeline_mode"], window_end, datetime.now(timezone.utc), show_live=False)
    if not rows:
        st.info(f"Chưa có dữ liệu xu hướng phù hợp cho {wiki}.")
        return
    current_start, current_end = _utc(payload["window_start"]), window_end
    previous = None
    if not hourly:
        previous_result = client.get_trends_v2(
            wiki, duration_minutes=duration, namespace=namespace, limit=limit,
            window_start=current_start - timedelta(minutes=1),
        )
        if (previous_result.state in {"ok", "empty"} and previous_result.payload
                and previous_result.payload.get("window_start") is not None
                and previous_result.payload.get("pipeline_mode") == payload["pipeline_mode"]):
            previous = previous_result.payload["data"]
    changes = rank_changes(rows, previous)
    unit = "giờ" if hourly else "phút"
    step_minutes = 60 if hourly else 1
    history_start = current_start if hourly else current_end - timedelta(minutes=30)

    def load_history(page_keys):
        if hourly:
            per_page = payload["page_activity"]
            return APIResult("ok", {"data": [row for key in page_keys for row in per_page.get(key, [])]})
        return _matching_history_mode(
            client.get_page_activity(wiki, page_keys, start=history_start, end=current_end),
            payload["pipeline_mode"],
        )

    top = rows[0]
    most = max(rows, key=lambda row: row["unique_editors"])
    left, right = st.columns(2)
    left.metric("Trang nổi bật nhất", top.get("page_title") or top["page_key"],
                help=f"Điểm xu hướng {top['trend_score']:.4f}")
    right.metric("Nhiều biên tập viên nhất trong Top-N", most.get("page_title") or most["page_key"],
                 help=f"{most['unique_editors']} biên tập viên ước tính")

    scope = f"{wiki}_{duration}_{namespace_name}" if not hourly else f"{wiki}_{duration}h_{namespace_name}"
    keys = [r["page_key"] for r in rows]
    by_key = {r["page_key"]: r for r in rows}
    titles = {key: by_key[key].get("page_title") or key for key in keys}
    detail_key = f"trends_detail_{scope}"
    saved_detail_key = f"trends_detail_saved_{scope}"
    if st.session_state.get(detail_key) not in by_key:
        saved_detail = st.session_state.get(saved_detail_key)
        st.session_state[detail_key] = saved_detail if saved_detail in by_key else keys[0]
    chart_data = _chart_data(rows)
    selection = alt.selection_point(name="page", fields=["page_key"], on="click")
    st.subheader("Các trang nổi bật")
    bar = (alt.Chart(alt.Data(values=chart_data[:10])).mark_bar(color="#1688ee", cornerRadiusEnd=3)
           .encode(x=alt.X("score:Q", title="Điểm xu hướng", scale=alt.Scale(domain=[0, 1])),
                   y=alt.Y("label:N", title=None, sort=[d["label"] for d in chart_data[:10]],
                           axis=alt.Axis(labelLimit=250)),
                   tooltip=_tooltip()).add_params(selection).properties(height=max(240, len(chart_data[:10]) * 40)))
    bar_key = f"trends_bar_{scope}"
    st.altair_chart(bar, use_container_width=True, key=bar_key,
                    on_select=lambda: _select_chart_page(bar_key, detail_key, set(keys)))

    st.subheader("Mức độ tham gia chỉnh sửa")
    st.caption("Trong các trang Top-N; số biên tập viên là ước tính.")
    scatter = (alt.Chart(alt.Data(values=chart_data)).mark_circle(size=100, color="#1688ee")
               .encode(x=alt.X("edits:Q", title="Số chỉnh sửa", scale=alt.Scale(zero=True)),
                       y=alt.Y("editors:Q", title="Biên tập viên ước tính", scale=alt.Scale(zero=True)),
                       tooltip=_tooltip()).add_params(selection).properties(height=300))
    scatter_key = f"trends_scatter_{scope}"
    st.altair_chart(scatter, use_container_width=True, key=scatter_key,
                    on_select=lambda: _select_chart_page(scatter_key, detail_key, set(keys)))

    st.subheader(f"Diễn biến chỉnh sửa theo {unit}")
    pages_key = f"trends_pages_{scope}"
    saved_pages_key = f"trends_pages_saved_{scope}"
    if pages_key not in st.session_state:
        st.session_state[pages_key] = st.session_state.get(saved_pages_key, keys[:3])
    st.session_state[pages_key] = [key for key in st.session_state[pages_key] if key in by_key][:5]
    selected_pages = st.multiselect("Trang so sánh", keys,
                                    format_func=lambda key: titles[key], max_selections=5,
                                    key=pages_key)
    st.session_state[saved_pages_key] = selected_pages
    history = None
    if selected_pages:
        history = load_history(selected_pages)
        if history.state in {"ok", "empty"}:
            points = _timeline(history.payload["data"], selected_pages, titles, history_start, current_end,
                               step_minutes=step_minutes)
            if any(point["count"] is not None for point in points):
                st.altair_chart(_timeline_chart(points, hourly=hourly), use_container_width=True, key=f"trends_history_{scope}")
            else:
                st.info(f"Chưa có dữ liệu chỉnh sửa theo {unit} cho các trang đã chọn.")
        else:
            st.error(history.message)
    else:
        st.info("Chọn tối đa 5 trang để xem diễn biến.")

    st.subheader("Chi tiết xếp hạng")
    table_rows = _table_rows(wiki, rows, titles, changes)
    table_key = f"trends_table_{scope}"
    st.dataframe(table_rows, hide_index=True, use_container_width=True,
                 column_config={"Liên kết": st.column_config.LinkColumn("Liên kết", display_text="Mở Wikipedia"),
                                "Biên tập viên ước tính": st.column_config.NumberColumn(
                                    "Biên tập viên ước tính", help="Số biên tập viên riêng biệt ước tính."),
                                "Thay đổi nội dung": st.column_config.NumberColumn(
                                    "Thay đổi nội dung (B)", format="%d B",
                                    help="Tổng độ lớn nội dung thêm và xóa, không phải thay đổi ròng.")},
                 key=table_key, on_select=lambda: _select_table_page(table_key, detail_key, keys),
                 selection_mode="single-row")

    st.subheader("Chi tiết trang")
    chosen = st.selectbox("Chọn trang", keys, format_func=lambda key: titles[key], key=detail_key)
    st.session_state[saved_detail_key] = chosen
    page = by_key[chosen]
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Điểm xu hướng", f"{page['trend_score']:.4f}")
    m2.metric("Chỉnh sửa", page["edit_count"])
    m3.metric("Biên tập viên ước tính", page["unique_editors"])
    m4.metric("Thay đổi nội dung", _size(page["abs_byte_delta"]))
    st.write(f"Hoạt động chỉnh sửa theo {unit}")
    detail_result = history if history is not None and chosen in selected_pages else load_history([chosen])
    if detail_result.state in {"ok", "empty"}:
        detail_rows = [row for row in detail_result.payload["data"] if row["page_key"] == chosen]
        detail_points = _timeline(detail_rows, [chosen], titles, history_start, current_end,
                                  step_minutes=step_minutes)
        if any(point["count"] is not None for point in detail_points):
            st.altair_chart(_timeline_chart(detail_points, hourly=hourly), use_container_width=True,
                            key=f"trends_detail_history_{scope}")
        else:
            st.info(f"Chưa có dữ liệu chỉnh sửa theo {unit} cho trang này.")
    else:
        st.error(detail_result.message)
