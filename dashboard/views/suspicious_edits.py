"""Risk signals in the returned list; a score is not a vandalism verdict."""

import re
from collections import Counter
from datetime import datetime

import altair as alt
import streamlit as st

from dashboard.api_client import APIClient

REASON_LABELS = {
    "LARGE_DELETION": "Xóa nhiều nội dung",
    "REVERT_PATTERN": "Dấu hiệu hoàn tác",
    "ANONYMOUS_EDIT": "Chỉnh sửa ẩn danh",
}


def _utc_label(timestamp: str) -> str:
    return datetime.fromisoformat(timestamp.replace("Z", "+00:00")).strftime("%Y-%m-%d %H:%M:%S UTC")


def _format_reasons(reasons: list[str]) -> str:
    return ", ".join(REASON_LABELS.get(reason, reason) for reason in reasons) or "Không có"


def _risk_distribution(rows: list[dict]) -> list[dict]:
    counts = Counter(row["risk_score"] for row in rows)
    return [{"Điểm": score, "Số chỉnh sửa": count} for score, count in sorted(counts.items())]


def _result_counts(limit: int, returned: int, visible: int) -> str:
    result = f"Yêu cầu tối đa {limit} · API trả {returned} · Hiển thị {visible}"
    return result + (" · Đã đạt giới hạn kết quả" if returned >= limit else "")


def _wikipedia_diff_url(wiki: str, old: int | None, new: int | None) -> str | None:
    match = re.fullmatch(r"([a-z][a-z0-9-]*)wiki", wiki)
    if (not match or type(old) is not int or type(new) is not int or old <= 0 or new <= 0):
        return None
    return f"https://{match.group(1)}.wikipedia.org/w/index.php?diff={new}&oldid={old}"


def _select_row(table_key: str, wiki: str, event_ids: list[str]) -> None:
    state = st.session_state.get(table_key, {})
    indices = state.get("selection", {}).get("rows", [])
    if indices and isinstance(indices[0], int) and 0 <= indices[0] < len(event_ids):
        st.session_state[f"suspicious_selected_event_{wiki}"] = event_ids[indices[0]]
        st.session_state[f"suspicious_paused_{wiki}"] = True
        st.session_state["suspicious_needs_app_rerun"] = True


def _clear_selected(wiki: str) -> None:
    selected = st.session_state.pop(f"suspicious_selected_event_{wiki}", None)
    paused = st.session_state.pop(f"suspicious_paused_{wiki}", False)
    if selected:
        st.session_state[f"suspicious_missing_notice_{wiki}"] = True
    if paused:
        st.rerun()


def render(client: APIClient, wiki: str):
    if st.session_state.pop("suspicious_needs_app_rerun", False):
        st.rerun()
    st.title("Suspicious Edits")
    st.write("Phát hiện và theo dõi các chỉnh sửa có dấu hiệu bất thường trên Wikipedia.")
    if st.session_state.pop(f"suspicious_missing_notice_{wiki}", False):
        st.info("Sự kiện đã chọn không còn trong danh sách.")
    cols = st.columns(4)
    with cols[0]:
        minutes = st.selectbox("Khoảng thời gian (phút)", [1, 5, 10, 15], index=3,
                               key=f"suspicious_minutes_{wiki}")
    with cols[1]:
        min_score = st.slider("Điểm rủi ro tối thiểu", 0, 100, 0,
                              key=f"suspicious_min_score_{wiki}")
    with cols[2]:
        signal = st.selectbox("Loại tín hiệu", ["Tất cả", *REASON_LABELS.values()],
                              key=f"suspicious_signal_{wiki}")
    with cols[3]:
        limit = st.selectbox("Số dòng tối đa", [10, 20, 50, 100], index=2,
                             key=f"suspicious_limit_{wiki}")
    include_bots = st.checkbox("Hiển thị chỉnh sửa từ bot", value=False,
                               key=f"suspicious_include_bots_{wiki}")
    reason = next((key for key, label in REASON_LABELS.items() if label == signal), None)
    result = client.get_suspicious_edits(wiki, minutes=minutes, min_score=min_score,
                                         limit=limit, include_bots=include_bots, risk_reason=reason)
    if result.state not in {"ok", "empty"}:
        st.error(result.message)
        return
    rows = result.payload["data"]
    if not rows:
        _clear_selected(wiki)
        c1, c2, c3 = st.columns(3)
        c1.metric("Kết quả hiển thị", 0)
        c2.metric("Điểm cao nhất", "—")
        c3.metric("Nhiều tín hiệu", 0)
        st.info(f"Không có chỉnh sửa đáng ngờ phù hợp bộ lọc cho {wiki}.")
        return
    search = st.text_input("Tìm trang", key=f"suspicious_search_{wiki}").strip().casefold()
    visible = [row for row in rows if search in (row.get("page_title") or row["page_key"]).casefold()]
    c1, c2, c3 = st.columns(3)
    c1.metric("Kết quả hiển thị", len(visible))
    c2.metric("Điểm cao nhất", max((row["risk_score"] for row in visible), default="—"))
    c3.metric("Nhiều tín hiệu", sum(len(set(row["risk_reasons"])) >= 2 for row in visible))
    if not visible:
        _clear_selected(wiki)
        st.info("Không tìm thấy trang phù hợp trong danh sách đã tải.")
        return

    reason_counts = Counter(reason for row in visible for reason in set(row["risk_reasons"]))
    reason_data = [{"Tín hiệu": REASON_LABELS.get(reason, reason), "Số chỉnh sửa": count,
                    "Tỷ lệ": count / len(visible)} for reason, count in reason_counts.items()]
    with st.container(key="suspicious_charts"):
        left, right = st.columns(2)
        with left:
            st.subheader("Tín hiệu trong danh sách")
            chart = (alt.Chart(alt.Data(values=reason_data)).mark_bar(color="#1688ee", cornerRadiusEnd=3)
                     .encode(x=alt.X("Số chỉnh sửa:Q", axis=alt.Axis(format="d")),
                             y=alt.Y("Tín hiệu:N", sort="-x", title=None),
                             tooltip=["Tín hiệu:N", "Số chỉnh sửa:Q", alt.Tooltip("Tỷ lệ:Q", format=".1%")])
                     .properties(height=230))
            st.altair_chart(chart, use_container_width=True)
        with right:
            st.subheader("Phân bố điểm rủi ro")
            chart = (alt.Chart(alt.Data(values=_risk_distribution(visible))).mark_bar(color="#1688ee")
                     .encode(x=alt.X("Điểm:O", title="Điểm rủi ro"),
                             y=alt.Y("Số chỉnh sửa:Q", axis=alt.Axis(format="d")),
                             tooltip=["Điểm:O", "Số chỉnh sửa:Q"]).properties(height=230))
            st.altair_chart(chart, use_container_width=True)

    st.subheader("Danh sách chỉnh sửa")
    table = [{"Thời điểm (UTC)": _utc_label(row["event_time"]),
              "Trang": row.get("page_title") or row["page_key"], "Điểm": row["risk_score"],
              "Tín hiệu": _format_reasons(row["risk_reasons"]),
              "Thay đổi nội dung (B)": row.get("byte_delta")} for row in visible]
    table_key = f"suspicious_table_{wiki}"
    event_ids = [row["event_id"] for row in visible]
    st.dataframe(table, hide_index=True, use_container_width=True, key=table_key,
                 on_select=lambda: _select_row(table_key, wiki, event_ids),
                 selection_mode="single-row")
    selected_key = f"suspicious_selected_event_{wiki}"
    selected = st.session_state.get(selected_key)
    current = next((row for row in visible if row["event_id"] == selected), None)
    if not current:
        if selected:
            _clear_selected(wiki)
            st.info("Sự kiện đã chọn không còn trong danh sách.")
        return

    st.subheader("Chi tiết chỉnh sửa")
    st.write(current.get("page_title") or current["page_key"])
    st.caption(f"{_utc_label(current['event_time'])} · {wiki}")
    st.metric("Điểm rủi ro", current["risk_score"])
    st.write(_format_reasons(current["risk_reasons"]))
    detail = client.get_event(selected)
    if detail.state != "ok":
        st.info("Không tìm thấy chi tiết chỉnh sửa hoặc dịch vụ chưa sẵn sàng.")
        return
    event = detail.payload["data"]
    if event.get("wiki") != wiki:
        st.error("Chi tiết chỉnh sửa không khớp Wikipedia đang chọn.")
        return
    before, after, delta = st.columns(3)
    before.metric("Trước chỉnh sửa (B)", event.get("length_old") if event.get("length_old") is not None else "—")
    after.metric("Sau chỉnh sửa (B)", event.get("length_new") if event.get("length_new") is not None else "—")
    delta.metric("Chênh lệch (B)", event.get("byte_delta") if event.get("byte_delta") is not None else "—")
    st.write(f"Revision cũ: {event.get('revision_old') or '—'} · Revision mới: {event.get('revision_new') or '—'}")
    st.write(f"Chỉnh sửa nhỏ: {'Có' if event.get('is_minor') else 'Không' if event.get('is_minor') is False else 'Chưa rõ'} · Bot: {'Có' if event.get('is_bot') else 'Không'}")
    diff = _wikipedia_diff_url(wiki, event.get("revision_old"), event.get("revision_new"))
    if diff:
        st.link_button("Xem sự khác biệt trên Wikipedia", diff)
