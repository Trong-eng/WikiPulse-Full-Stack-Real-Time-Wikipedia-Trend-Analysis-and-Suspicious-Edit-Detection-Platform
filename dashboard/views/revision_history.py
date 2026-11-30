"""LIVE continuity, immutable publication coverage, and separate recovery status."""

import json
import os
from datetime import datetime, timedelta, timezone

import altair as alt
import streamlit as st

from dashboard.api_client import APIClient, APIResult
from dashboard.history_contract import matching_coverage, publication_window, same_publication, utc


def _unavailable(result):
    st.metric("Revision quan sát đủ điều kiện", "Chưa biết")
    st.warning(result.message or "Chưa đọc được publication lịch sử.")


def _display_publication_status(value):
    return "Không xác định" if value == "unverified" else value


def _chart(rows, *, friendly_status=False):
    if friendly_status:
        rows = [{**row, "coverage": _display_publication_status(row["coverage"])} for row in rows]
    statuses = ["Không xác định", "gap"] if friendly_status else ["unverified", "gap"]
    maximum = max(row["revision_count"] for row in rows)
    return alt.Chart(alt.Data(values=rows)).mark_bar(orient="vertical").encode(
        x=alt.X("interval_start:T", title="Khoảng quan sát (UTC)", scale=alt.Scale(type="utc")),
        x2="interval_end:T",
        y=alt.Y("revision_count:Q", title="Revision quan sát đủ điều kiện",
                scale=alt.Scale(zero=True), axis=alt.Axis(format="d", tickMinStep=1,
                values=list(range(maximum + 1)) if maximum < 5 else alt.Undefined)),
        y2=alt.Y2(datum=0),
        color=alt.Color("coverage:N", title="Coverage",
                        scale=alt.Scale(domain=statuses, range=["#3478b5", "#bf5b42"])),
        tooltip=[alt.Tooltip("bucket_start:N", title="Đầu kỳ UTC"),
                 alt.Tooltip("bucket_end:N", title="Cuối kỳ UTC"),
                 alt.Tooltip("interval_start:N", title="Đầu phần giao UTC"),
                 alt.Tooltip("interval_end:N", title="Cuối phần giao UTC"),
                 alt.Tooltip("revision_count:Q", title="Revision", format="d"),
                 alt.Tooltip("partial:N", title="Kỳ chưa trọn"),
                 alt.Tooltip("coverage:N", title="Coverage")],
    ).properties(height=300)


def _coverage(client, wiki, payload, start, end):
    st.subheader("Coverage của publication")
    result = client.get_history_coverage(wiki, start=start, end=end,
                                         expected_version=payload["dataset_version"])
    if result.state != "ok":
        st.warning(f"Coverage chưa đọc được cùng version/scope. {result.message}")
        return
    if not matching_coverage(payload, result.payload):
        st.warning("Coverage khác version/provenance/scope của biểu đồ; chưa thể kết hợp. Hãy tải lại.")
        return
    st.dataframe([{**row, "status": _display_publication_status(row["status"]),
                   "evidence": json.dumps([{**item, "status": _display_publication_status(item["status"])}
                                           for item in row["evidence"]], ensure_ascii=False)}
                  for row in result.payload["data"]], hide_index=True, use_container_width=True)


def _recovery(client, wiki, start, end):
    st.subheader("Recovery registry — trạng thái riêng")
    st.caption("Job hiện tại không thay coverage/counts của publication. completed không chứng minh "
               "đầy đủ; checked_at có thể cũ dù API vừa phản hồi. Số dòng quan sát của job không phải "
               "revision_count sau hợp nhất.")
    result = client.get_history_recovery_jobs(wiki, start=start, end=end)
    if result.state not in {"ok", "empty"}:
        st.warning(f"Recovery registry chưa sẵn sàng; trạng thái job chưa biết. {result.message}")
        return
    if result.state == "empty":
        st.info("Không có recovery job giao khoảng yêu cầu; không suy ra coverage đầy đủ.")
        return
    columns = {"id": "ID", "wiki": "Wiki", "start": "Đầu UTC", "end": "Cuối UTC",
               "kind": "Loại", "coverage": "Coverage", "route": "Route", "status": "Trạng thái",
               "failures": "Số lỗi", "next_attempt": "Lần tiếp UTC", "checked_at": "checked_at UTC",
               "error_code": "Mã lỗi", "observed_revision_rows": "Số dòng quan sát (chưa hợp nhất)",
               "snapshot_id": "Snapshot"}
    st.dataframe([{label: _display_publication_status(row[key]) if key == "coverage" else row[key]
                   for key, label in columns.items()} for row in result.payload["data"]],
                 hide_index=True, use_container_width=True)
    st.caption(f"Phản hồi registry: {result.payload['generated_at']} · source: recovery_registry")
    if result.payload["has_more"]:
        st.info("Còn job khác ngoài 20 dòng hiển thị; đây không phải toàn bộ registry.")


def _continuous_chart(rows, *, axis_title="Khoảng LIVE (UTC)"):
    return alt.Chart(alt.Data(values=rows)).mark_bar(orient="vertical").encode(
        x=alt.X("interval_start:T", title=axis_title, scale=alt.Scale(type="utc")),
        x2="interval_end:T",
        y=alt.Y("observed_revision_count:Q", title="Revision quan sát", scale=alt.Scale(zero=True),
                axis=alt.Axis(format="d", tickMinStep=1)),
        y2=alt.Y2(datum=0),
        color=alt.Color("coverage:N", title="Continuity của kỳ",
                        scale=alt.Scale(domain=["full", "data", "gap"],
                                        range=["#22815a", "#3478b5", "#bf5b42"])),
        tooltip=[alt.Tooltip(field, type="nominal") for field in (
            "bucket_start", "bucket_end", "interval_start", "interval_end", "coverage")]
        + [alt.Tooltip("observed_revision_count:Q", title="Revision quan sát", format="d")],
    ).properties(height=240)


def _continuity(client, wiki, period):
    st.subheader("LIVE continuity — T_x hiện tại")
    st.caption("Kho canonical LIVE riêng theo wiki. full là liên tục theo policy của project, "
               "không bảo đảm đầy đủ tuyệt đối. Sau T_x: data = có revision quan sát trong phút; "
               "gap = chưa có quan sát, không chứng minh mất sự kiện. Không đổi coverage publication.")
    follow = st.checkbox("Theo dõi 60 phút LIVE gần nhất", value=True, key="continuity_follow")
    end = datetime.now(timezone.utc)
    start = end - timedelta(hours=1)
    if not follow:
        left, right = st.columns(2)
        start_key, end_key = f"continuity_start_{wiki}", f"continuity_end_{wiki}"
        start_saved, end_saved = f"{start_key}_saved", f"{end_key}_saved"
        st.session_state.setdefault(start_key, st.session_state.get(start_saved, start.isoformat()))
        st.session_state.setdefault(end_key, st.session_state.get(end_saved, end.isoformat()))
        first = left.text_input("LIVE start UTC (bao gồm)", key=start_key)
        last = right.text_input("LIVE end UTC (exclusive)", key=end_key)
        st.session_state[start_saved], st.session_state[end_saved] = first, last
        try:
            start = datetime.fromisoformat(first.replace("Z", "+00:00"))
            end = datetime.fromisoformat(last.replace("Z", "+00:00"))
        except (ValueError, TypeError, OverflowError):
            st.warning("LIVE · Chưa biết T_x và số revision: nhập start/end ISO có timezone.")
            return
    result = client.get_policy2_revisions(wiki, start=start, end=end, period=period)
    if result.state != "ok":
        http_status = f"HTTP {result.status_code} · " if result.status_code else ""
        st.warning(f"LIVE · {http_status}Chưa biết T_x, continuity và số revision. {result.message}")
        st.caption("Nguồn LIVE dùng DASHBOARD_API_URL. API cần HISTORY_CONTINUITY_DATABASES và "
                   "state của wiki; khi chưa sẵn sàng, không suy ra 0 hoặc dùng publication thay thế. "
                   "Khoảng cần nằm trong [scope_start, as_of); có thể bỏ theo dõi để chọn biên UTC.")
        return
    payload = result.payload
    st.metric("T_x · LIVE (UTC)", utc(payload["tx"]).strftime("%Y-%m-%d %H:%M:%S"))
    lag, observed = st.columns(2)
    lag.metric("Độ trễ T_x (giây)", f"{payload['lag_seconds']:,.1f}")
    observed.metric("Revision quan sát · LIVE", f"{payload['revision_count']:,}")
    st.caption(f"Wiki: {payload['wiki']} · scope_start: {payload['scope_start']} · "
               f"as_of: {payload['as_of']} · generation: {payload['generation']} · "
               f"policy_version: {payload['policy_version']} · conflicts toàn wiki: {payload['conflict_count']}")
    st.caption(f"Khoảng LIVE đang xem: [{start.isoformat()}, {end.isoformat()}) · period: {period}. "
               "Số revision là số khóa canonical quan sát trong khoảng, không phải số còn thiếu. "
               "Theo dõi cập nhật biên khi trang làm mới; as_of là thời điểm server đọc state.")
    if payload["conflict_count"]:
        st.warning("Kho LIVE có conflict; xem các segment thực tế, không suy ra toàn scope full.")
    st.dataframe(payload["segments"][:2000], hide_index=True, use_container_width=True)
    if len(payload["segments"]) > 2000:
        st.info(f"Hiển thị 2.000/{len(payload['segments']):,} segments; thu hẹp khoảng để xem đủ.")
    rows = payload["data"]
    known = [row for row in rows if row["coverage"] == "full" or row["observed_revision_count"] > 0]
    if known:
        st.altair_chart(_continuous_chart(known), use_container_width=True)
    else:
        st.info("Chưa biết số revision của các kỳ gap; không vẽ cột 0.")
    st.dataframe([{**row, "revision_count": "Chưa biết" if row["revision_count"] is None
                   else str(row["revision_count"])} for row in rows],
                 hide_index=True, use_container_width=True)
    st.caption("Coverage của kỳ là full/data/gap; kỳ có gap được đánh dấu gap, xem segments "
               "để biết biên chính xác. Revision quan sát có thể chưa đầy đủ; gap không đồng nghĩa 0. "
               "T_x, segments và số đếm lấy từ cùng một response/generation.")


def _frozen_window(wiki, raw):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate configuration")
            result[key] = value
        return result

    values = json.loads(raw, object_pairs_hook=unique)
    if not isinstance(values, dict) or wiki not in values or not isinstance(values[wiki], dict):
        raise ValueError("snapshot selection missing")
    selected = values[wiki]
    if set(selected) != {"scope_start", "cutoff"}:
        raise ValueError("invalid snapshot selection")
    scope, cutoff = utc(selected["scope_start"]), utc(selected["cutoff"])
    if not scope < cutoff:
        raise ValueError("invalid snapshot interval")
    return scope, cutoff


def _frozen_continuity(client, wiki, period, raw):
    st.subheader("Continuity trong ảnh chụp")
    st.warning("Đây là ảnh chụp cố định, không realtime. T_x và trạng thái Full/Data/Gap "
               "chỉ phản ánh ảnh chụp; không kết luận trạng thái hiện tại.")
    try:
        scope, cutoff = _frozen_window(wiki, raw)
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError, RecursionError):
        st.warning("Cấu hình ảnh chụp chưa hợp lệ hoặc thiếu wiki; không thể truy vấn.")
        return
    first = max(scope, cutoff - timedelta(days=30))
    left, right = st.columns(2)
    scope_key = f"{wiki}_{scope.isoformat()}_{cutoff.isoformat()}"
    start_text = left.text_input("Ảnh chụp start UTC (bao gồm)", value=first.isoformat(),
                                 key=f"frozen_start_{scope_key}")
    end_text = right.text_input("Ảnh chụp end UTC (exclusive)", value=cutoff.isoformat(),
                                key=f"frozen_end_{scope_key}")
    try:
        start, end = utc(start_text), utc(end_text)
    except (ValueError, TypeError, AttributeError, OverflowError):
        st.warning("Khoảng ảnh chụp cần thời gian UTC hợp lệ.")
        return
    result = client.get_frozen_continuous_revisions(wiki, start=start, end=end, period=period,
                                                     expected_scope=scope, expected_cutoff=cutoff)
    if result.state != "ok":
        st.warning(result.message or "Ảnh chụp chưa sẵn sàng; không thể suy ra số liệu.")
        return
    payload = result.payload
    st.metric("T_x · ảnh chụp (UTC)", utc(payload["tx"]).strftime("%Y-%m-%d %H:%M:%S"))
    st.caption(f"Thời điểm chụp nằm trong khoảng {payload['capture_start']} → {payload['capture_end']}. "
               f"Biên event-time để truy vấn: {payload['snapshot_cutoff']}; đây không phải thời điểm chụp chính xác. "
               "Dữ liệu sau biên này không có trong phạm vi ảnh chụp.")
    st.caption(f"Revision quan sát trong khoảng: {payload['revision_count']:,} · "
               f"generation: {payload['generation']} · "
               f"Độ trễ trong ảnh chụp: {payload['snapshot_backfill_lag_seconds']:,.1f} giây, "
               "không phải độ trễ realtime.")
    st.dataframe(payload["segments"][:2000], hide_index=True, use_container_width=True)
    rows = payload["data"]
    known = [row for row in rows if row["coverage"] == "full" or row["observed_revision_count"] > 0]
    if known:
        st.altair_chart(_continuous_chart(known, axis_title="Khoảng trong ảnh chụp (UTC)"),
                        use_container_width=True)
    else:
        st.info("Chưa biết số revision của các kỳ gap; không vẽ cột 0.")
    st.dataframe([{**row, "revision_count": "Chưa biết" if row["revision_count"] is None
                   else str(row["revision_count"])} for row in rows], hide_index=True, use_container_width=True)


def render(client: APIClient, wiki: str) -> None:
    st.title("Revision History")
    period = st.selectbox("Kỳ UTC", ["day", "week", "month"], key="history_period",
                          format_func=lambda value: {"day": "Ngày", "week": "Tuần", "month": "Tháng"}[value])
    frozen = os.environ.get("DASHBOARD_FROZEN_WINDOWS")
    if frozen is None:
        _continuity(client, wiki, period)
    else:
        _frozen_continuity(client, wiki, period, frozen)
    st.subheader("Publication lịch sử — đóng băng")
    st.write("Số revision đủ điều kiện quan sát trong nguồn đóng băng; không phải toàn bộ event SSE "
             "và không khẳng định revision vẫn công khai hiện tại. Mốc publication không tự tiến theo LIVE.")
    result = client.get_history_revisions(wiki, period=period)
    if result.state != "ok":
        _unavailable(result)
        return
    publication = result.payload
    scope = (wiki, publication["dataset_version"], publication["publication_start"], publication["publication_end"])
    if st.session_state.get("history_scope") != scope:
        st.session_state["history_scope"] = scope
        st.session_state["history_start"] = publication["publication_start"]
        st.session_state["history_end"] = publication["publication_end"]
    else:
        # Streamlit removes widget keys when the user visits another page.
        st.session_state.setdefault("history_start", publication["publication_start"])
        st.session_state.setdefault("history_end", publication["publication_end"])
    st.caption(f"Publication UTC: [{publication['publication_start']}, {publication['publication_end']})")
    st.caption("Khoảng [start, end): end exclusive (không gồm thời điểm kết thúc). Nhập ISO có timezone; "
               "chuẩn hóa UTC trước khi kiểm biên. Mỗi biên phải là 00:00 UTC hoặc đúng biên tương ứng "
               "của publication, kể cả biên partial trong ngày; tối đa 24 tháng lịch. Tuần bắt đầu "
               "thứ Hai UTC; tháng theo lịch. Đổi wiki/version sẽ đặt lại toàn scope publication.")
    left, right = st.columns(2)
    first = left.text_input("start UTC (bao gồm)", key="history_start")
    last = right.text_input("end UTC (exclusive)", key="history_end")
    try:
        start, end = publication_window(datetime.fromisoformat(first.replace("Z", "+00:00")),
                                        datetime.fromisoformat(last.replace("Z", "+00:00")),
                                        utc(publication["publication_start"]), utc(publication["publication_end"]))
    except (ValueError, TypeError, OverflowError):
        _unavailable(APIResult("error", message="Khoảng UTC không hợp lệ: dùng timezone, biên ngày "
                               "hoặc đúng biên publication, nằm trong scope và tối đa 24 tháng lịch."))
        return
    if (start, end) != (utc(publication["start"]), utc(publication["end"])):
        result = client.get_history_revisions(wiki, start=start, end=end, period=period,
                                             expected_version=publication["dataset_version"])
        if result.state != "ok":
            _unavailable(result)
            return
        if not same_publication(publication, result.payload):
            _unavailable(APIResult("error", message="Publication vừa đổi; hãy tải lại scope/version."))
            return
    payload = result.payload
    if payload["dataset_kind"] == "replay_fixture":
        st.warning("REPLAY · replay_fixture — dữ liệu fixture tổng hợp, không phải quan sát thật.")
    else:
        st.caption("observed — revision quan sát từ nguồn đóng băng.")
    st.caption(f"Version: `{payload['dataset_version']}` · source: revision_batch · "
               f"policy_version: {payload['policy_version']} · T0: {payload['t0']}")
    st.caption(f"Phản hồi API: {payload['generated_at']} — không phải mốc chứng minh dữ liệu đầy đủ.")
    st.metric("Revision quan sát đủ điều kiện", f"{sum(row['revision_count'] for row in payload['data']):,}")
    st.caption(f"Khoảng đang xem UTC: [{payload['start']}, {payload['end']}) · period: {period}. "
               "0 là không có khóa đủ điều kiện quan sát trong bucket đã tính; chưa biết khác với 0. "
               "Không cộng các period hoặc version với nhau.")
    if payload["coverage"] == "gap":
        st.warning("gap — publication có evidence khoảng thiếu; số đếm vẫn chỉ là quan sát.")
    else:
        st.info("Chưa có kết luận về độ đầy đủ của publication; số đếm không chứng minh coverage đầy đủ.")
    partials = sum(row["partial"] for row in payload["data"])
    st.caption(f"partial: {partials} kỳ chưa trọn; chỉ đếm phần giao với khoảng yêu cầu.")
    st.altair_chart(_chart(payload["data"], friendly_status=True), use_container_width=True)
    with st.expander("Provenance của publication"):
        st.caption(f"Corrections toàn publication: {payload['provenance']['correction_count']}. "
                   "Nguồn/snapshot/bounds thiếu giữ null; bounds nguồn không chứng minh coverage.")
        st.dataframe(payload["provenance"]["sources"], hide_index=True, use_container_width=True)
    _coverage(client, wiki, payload, start, end)
    _recovery(client, wiki, start, end)
