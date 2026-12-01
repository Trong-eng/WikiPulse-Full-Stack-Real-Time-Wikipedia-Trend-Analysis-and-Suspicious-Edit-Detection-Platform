"""Show readiness observations collected in the current Streamlit session."""

from datetime import datetime, timedelta, timezone
from time import perf_counter

import altair as alt
import streamlit as st

from dashboard.api_client import APIClient, APIResult

_HISTORY_KEY = "system_status_history"
_LABELS = {"ready": "Sẵn sàng", "unavailable": "Chưa sẵn sàng",
           "unreachable": "Không kết nối được", "unknown": "Chưa xác minh", "error": "Lỗi"}


def controls() -> int | None:
    """Render controls outside the polling fragment; return its refresh period."""
    st.markdown("""<style>
        [class*="st-key-status_check_controls"] [data-testid="stToggle"] label {
            display: flex; justify-content: center; width: 100%;
        }
    </style>""", unsafe_allow_html=True)
    auto_col, interval_col, history_col = st.columns([1.1, 1, 1], vertical_alignment="top")
    with auto_col:
        with st.container(key="status_check_controls"):
            auto = st.toggle("Tự động kiểm tra", value=True, key="status_auto_refresh")
            st.button("Kiểm tra ngay", key="status_check_now", use_container_width=True)
    with interval_col:
        seconds = st.selectbox("Chu kỳ kiểm tra", [10, 30, 60], index=1,
                               format_func=lambda value: f"{value} giây", key="status_interval")
    with history_col:
        st.selectbox("Lịch sử giám sát", [15, 30, 60], index=1,
                     format_func=lambda value: f"{value} phút", key="status_history_minutes")
    return seconds if auto else None


def _snapshot(result: APIResult, stamp: datetime, elapsed_ms: float) -> dict:
    """Keep only known fields; missing responses and untrusted data remain unknown."""
    payload = result.payload if isinstance(result.payload, dict) else {}
    dependencies = payload.get("dependencies")
    cassandra = dependencies.get("cassandra") if isinstance(dependencies, dict) else None
    valid_health = ((result.status_code == 200 and payload.get("status") == "ok" and cassandra == "ready")
                    or (result.status_code == 503 and payload.get("status") == "unavailable"
                        and cassandra == "unavailable"))
    if not valid_health:
        cassandra = "unknown"
    if result.status_code is None:
        api, cassandra = "unreachable", "unknown"
    elif result.status_code == 200:
        api = "ready" if result.state == "ok" and payload.get("status") == "ok" and cassandra == "ready" else "unknown"
    elif result.status_code == 503:
        api = "unavailable"
    else:
        api = "error"
    return {"checked_at": stamp, "http_status": result.status_code,
            "api_state": api, "cassandra_state": cassandra,
            "latency_ms": round(elapsed_ms, 1) if result.status_code is not None else None}


def _keep_recent(history: list[dict], now: datetime) -> list[dict]:
    return [item for item in history if now - timedelta(hours=1) <= item["checked_at"] <= now]


def _status_chart(history: list[dict]):
    rows = [{"time": item["checked_at"].isoformat(),
             "service": name, "state": _LABELS[item[field]],
             "status": str(item["http_status"]) if item["http_status"] is not None else "—"}
            for item in history for name, field in (("API", "api_state"),
                                                    ("Cassandra", "cassandra_state"))]
    return (alt.Chart(alt.Data(values=rows)).mark_point(filled=True, size=100)
            .encode(x=alt.X("time:T", title="Thời gian (UTC)", scale=alt.Scale(type="utc")),
                    y=alt.Y("service:N", title=None),
                    color=alt.Color("state:N", title="Trạng thái",
                                    legend=alt.Legend(orient="bottom", columns=2),
                                    scale=alt.Scale(domain=list(_LABELS.values()),
                                                    range=["#1b9e77", "#e68532", "#c54444",
                                                           "#8e9aab", "#c54444"])),
                    tooltip=[alt.Tooltip("time:T", title="UTC"),
                             alt.Tooltip("service:N", title="Dịch vụ"),
                             alt.Tooltip("state:N", title="Trạng thái"),
                             alt.Tooltip("status:N", title="HTTP")])
            .properties(height=150))


def _latency_chart(history: list[dict]):
    rows = []
    for item in history:
        if item["latency_ms"] is None:
            continue
        rows.append({"time": item["checked_at"].isoformat(), "latency": item["latency_ms"],
                     "status": str(item["http_status"])})
    return (alt.Chart(alt.Data(values=rows)).mark_point(filled=True, color="#1688ee", size=60)
            .encode(x=alt.X("time:T", title="Thời gian (UTC)", scale=alt.Scale(type="utc")),
                    y=alt.Y("latency:Q", title="Thời gian (ms)", scale=alt.Scale(zero=True)),
                    tooltip=[alt.Tooltip("time:T", title="UTC"),
                             alt.Tooltip("latency:Q", title="Thời gian (ms)"),
                             alt.Tooltip("status:N", title="HTTP")])
            .properties(height=220))


def render(client: APIClient, wiki: str):
    started = perf_counter()
    result = client.get_health()
    elapsed = max(0.0, (perf_counter() - started) * 1000)
    now = datetime.now(timezone.utc)
    current = _snapshot(result, now, elapsed)
    history = _keep_recent(st.session_state.get(_HISTORY_KEY, []), now)
    history.append(current)
    st.session_state[_HISTORY_KEY] = history

    st.subheader("Trạng thái dịch vụ")
    api_column, cassandra_column, kafka_column = st.columns(3)
    status = f"HTTP {result.status_code}" if result.status_code is not None else "Chưa kết nối"
    api_column.metric("API · readiness", status, border=True)
    cassandra = current["cassandra_state"]
    cassandra_column.metric("Cassandra", cassandra if cassandra != "unknown" else "Chưa xác minh", border=True)
    kafka_column.metric("Kafka", "Chưa xác minh", border=True)
    if current["api_state"] == "ready":
        st.success("API và Cassandra đã báo sẵn sàng.")
    elif current["api_state"] == "unreachable":
        st.error("Không thể kiểm tra trạng thái API. Hãy thử làm mới.")
    else:
        st.error("API chưa báo readiness hợp lệ. Hãy thử làm mới.")
    st.info("Kafka: dashboard chưa kiểm tra kết nối Kafka.")

    minutes = st.session_state.get("status_history_minutes", 30)
    displayed = [item for item in history if item["checked_at"] >= now - timedelta(minutes=minutes)]
    st.subheader("Lịch sử trạng thái")
    st.altair_chart(_status_chart(displayed), use_container_width=True)
    st.subheader("Thời gian phản hồi API")
    if any(item["latency_ms"] is not None for item in displayed):
        st.altair_chart(_latency_chart(displayed), use_container_width=True)
    else:
        st.info("Chưa có phản hồi API để đo thời gian.")
