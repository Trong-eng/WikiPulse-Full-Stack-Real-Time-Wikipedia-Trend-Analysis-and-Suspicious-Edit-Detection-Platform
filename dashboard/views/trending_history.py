"""Historical rankings from current continuity revisions with known page IDs."""

import os
from calendar import monthrange
from datetime import datetime, time, timedelta, timezone
from urllib.parse import quote

import altair as alt
import httpx
import streamlit as st

from dashboard.history_contract import utc
from dashboard.views.history_controls import date_range


def _next_month(day):
    return day.replace(year=day.year + (day.month == 12), month=day.month % 12 + 1, day=1)


def _previous_month(day, count):
    absolute = day.year * 12 + day.month - 1 - count
    return day.replace(year=absolute // 12, month=absolute % 12 + 1,
                       day=min(day.day, monthrange(absolute // 12, absolute % 12 + 1)[1]))


def history_bounds(first, last, period, publication_start, publication_end):
    """Map inclusive calendar choices to a publication-clipped UTC interval."""
    if first > last:
        raise ValueError("invalid interval")
    if period == "Tháng":
        first = first.replace(day=1)
        exclusive = _next_month(last)
    else:
        exclusive = last + timedelta(days=1)
    lower = max(datetime.combine(first, time.min, timezone.utc), publication_start)
    upper = min(datetime.combine(exclusive, time.min, timezone.utc), publication_end)
    if lower >= upper:
        raise ValueError("empty interval")
    return lower, upper


@st.cache_data(ttl=3600, show_spinner=False)
def _fetch_titles(wiki: str, page_ids: tuple[int, ...]) -> dict[int, str]:
    """Resolve current titles only, never infer historical page names."""
    domains = {"enwiki": "en.wikipedia.org", "viwiki": "vi.wikipedia.org"}
    if wiki not in domains:
        return {}
    titles = {}
    with httpx.Client(timeout=5, headers={"User-Agent": "WikiPulse-Dashboard/1.0 (internal demo)"}) as client:
        for index in range(0, len(page_ids), 50):
            response = client.get(f"https://{domains[wiki]}/w/api.php", params={
                "action": "query", "format": "json", "formatversion": "2",
                "pageids": "|".join(str(value) for value in page_ids[index:index + 50]),
            })
            response.raise_for_status()
            for page in response.json().get("query", {}).get("pages", []):
                if (isinstance(page, dict) and type(page.get("pageid")) is int
                        and page["pageid"] in page_ids and isinstance(page.get("title"), str)):
                    titles[page["pageid"]] = page["title"]
    return titles


def resolve_titles(wiki, page_ids):
    try:
        return _fetch_titles(wiki, tuple(page_ids))
    except (httpx.HTTPError, ValueError, TypeError, KeyError):
        return {}


def render_history(client, wiki, period):
    publication_mode = os.environ.get("DASHBOARD_HISTORY_SOURCE") == "publication"
    scope = (client.get_history_revisions(wiki, period="day") if publication_mode
             else client.get_continuous_page_scope(wiki))
    if scope.state not in ({"ok", "empty"} if publication_mode else {"ok"}):
        st.warning(scope.message or "Chưa có dữ liệu lịch sử cho wiki này.")
        return
    continuity = scope.payload
    start, end = ((utc(continuity["publication_start"]), utc(continuity["publication_end"]))
                  if publication_mode else (utc(continuity["scope_start"]), utc(continuity["as_of"])))
    if publication_mode:
        st.caption(f"Dữ liệu snapshot cố định đến {end:%Y-%m-%d %H:%M} UTC; không tự cập nhật theo LIVE.")
    first_day = start.date()
    last_day = (end - timedelta(microseconds=1)).date()
    default_start = (last_day - timedelta(days=29) if period == "Ngày"
                     else _previous_month(last_day.replace(day=1), 2))
    default_start = max(first_day, default_start)
    left, right = st.columns([3, 1])
    with left:
        selected = date_range("Khoảng ngày (UTC)" if period == "Ngày" else "Khoảng tháng (UTC)",
                              default=(default_start, last_day), minimum=first_day, maximum=last_day,
                              key=f"trends_history_dates_{wiki}_{period}_{start.isoformat()}")
    with right:
        limit = st.selectbox("Số trang hiển thị (Top-N)", [10, 20, 50, 100], index=1,
                             key=f"trends_history_limit_{wiki}")
    if not isinstance(selected, (tuple, list)) or len(selected) != 2:
        st.info("Chọn ngày bắt đầu và ngày kết thúc.")
        return
    try:
        lower, upper = history_bounds(*selected, period, start, end)
    except (TypeError, ValueError, OverflowError):
        st.warning("Khoảng thời gian không hợp lệ.")
        return
    result = (client.get_history_pages(wiki, start=lower, end=upper, limit=limit,
                                       expected_version=continuity["dataset_version"])
              if publication_mode else client.get_continuous_pages(wiki, start=lower, end=upper, limit=limit))
    if result.state not in {"ok", "empty"}:
        st.warning(result.message or "Chưa có chỉ mục xếp hạng lịch sử cho wiki này.")
        return
    payload = result.payload
    if publication_mode and payload["coverage"] == "gap":
        st.warning("Khoảng chọn có Gap; xếp hạng chỉ dựa trên revision quan sát được.")
    st.metric("Revision có thông tin trang",
              f"{payload['indexed_revision_count']:,} / "
              f"{payload['total_revision_count' if publication_mode else 'observed_revision_count']:,}")
    if publication_mode and payload['missing_page_id_count']:
        st.caption(f"{payload['missing_page_id_count']:,} revision thiếu page ID không có trong xếp hạng.")
    if result.state == "empty":
        st.info("Không có revision đủ thông tin trang trong khoảng đã chọn.")
        return
    rows = payload["data"]
    titles = resolve_titles(wiki, [row["page_id"] for row in rows])
    domains = {"enwiki": "en.wikipedia.org", "viwiki": "vi.wikipedia.org"}
    data = []
    for row in rows:
        page_id = row["page_id"]
        title = titles.get(page_id)
        url = None
        if wiki in domains:
            url = (f"https://{domains[wiki]}/wiki/{quote(title.replace(' ', '_'), safe=':/_')}"
                   if title else f"https://{domains[wiki]}/w/index.php?curid={page_id}")
        data.append({"Trang": title or f"Page ID {page_id}", "Page ID": page_id,
                     "Revision": row["revision_count"], "Liên kết": url})
    st.subheader("Trang có nhiều chỉnh sửa")
    chart = (alt.Chart(alt.Data(values=data[:10])).mark_bar(color="#1688ee", cornerRadiusEnd=3)
             .encode(x=alt.X("Revision:Q", title="Revision quan sát"),
                     y=alt.Y("Trang:N", sort=[row["Trang"] for row in data[:10]], title=None,
                             axis=alt.Axis(labelLimit=250)),
                     tooltip=["Trang:N", "Page ID:Q", "Revision:Q"])
             .properties(height=max(240, len(data[:10]) * 40)))
    st.altair_chart(chart, use_container_width=True)
    table_data = [{"Hạng": index, **row} for index, row in enumerate(data, 1)]
    st.dataframe(table_data, hide_index=True, use_container_width=True,
                 column_config={"Liên kết": st.column_config.LinkColumn("Liên kết", display_text="Mở Wikipedia")})
