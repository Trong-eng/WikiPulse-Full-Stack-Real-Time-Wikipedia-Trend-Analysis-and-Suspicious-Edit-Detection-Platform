"""Exercise the actual Streamlit UI with only the network boundary replaced."""

from datetime import datetime, timedelta
from pathlib import Path

import httpx
import pyarrow as pa
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.api_client import DISCLAIMER_TEXT

APP_PATH = Path(__file__).resolve().parents[1] / "app.py"
ROW = {
    "wiki": "enwiki",
    "window_start": "2026-09-28T10:00:00Z",
    "window_end": "2026-09-28T10:01:00Z",
    "event_count": 7,
    "edit_count": 5,
    "new_page_count": 2,
    "anonymous_edit_count": 3,
    "bot_edit_count": 1,
    "updated_at": "2026-09-28T10:01:08Z",
}

TREND_ROW = {
    "wiki": "enwiki",
    "page_key": "42",
    "page_title": "Python (programming language)",
    "namespace": 0,
    "window_start": "2026-09-28T10:00:00Z",
    "window_end": "2026-09-28T10:05:00Z",
    "edit_count": 12,
    "unique_editors": 5,
    "abs_byte_delta": 1400,
    "trend_score": 0.85,
}

SUSPICIOUS_HUMAN_ROW = {
    "wiki": "enwiki",
    "event_id": "evt-human-1",
    "bucket_start": "2026-09-28T10:00:00Z",
    "event_time": "2026-09-28T10:00:15Z",
    "page_key": "42",
    "page_title": "Python (programming language)",
    "revision_new": 999002,
    "byte_delta": -1500,
    "is_anonymous": True,
    "is_bot": False,
    "risk_score": 60,
    "risk_reasons": ["LARGE_DELETION", "ANONYMOUS_EDIT"],
    "updated_at": "2026-09-28T10:00:25Z",
}

SUSPICIOUS_BOT_ROW = {
    "wiki": "enwiki",
    "event_id": "evt-bot-2",
    "bucket_start": "2026-09-28T10:00:00Z",
    "event_time": "2026-09-28T10:00:10Z",
    "page_key": "99",
    "page_title": "Bot_maintained_page",
    "revision_new": 999003,
    "byte_delta": -1200,
    "is_anonymous": False,
    "is_bot": True,
    "risk_score": 30,
    "risk_reasons": ["LARGE_DELETION"],
    "updated_at": "2026-09-28T10:00:25Z",
}

EVENT_DETAIL = {
    "event_id": "evt-human-1",
    "wiki": "enwiki",
    "event_time": "2026-09-28T10:00:15Z",
    "page_key": "42",
    "page_title": "Python (programming language)",
    "namespace": 0,
    "event_type": "edit",
    "revision_old": 999001,
    "revision_new": 999002,
    "length_old": 5000,
    "length_new": 3500,
    "byte_delta": -1500,
    "is_anonymous": True,
    "is_bot": False,
    "is_minor": False,
    "risk_score": 60,
    "risk_reasons": ["LARGE_DELETION", "ANONYMOUS_EDIT"],
    "pipeline_version": "0.1.0",
    "processed_at": "2026-09-28T10:00:20Z",
}


@pytest.fixture
def server(monkeypatch):
    state = {
        "rows": [dict(ROW)],
        "activity_mode": "REPLAY",
        "activity_status": 200,
        "trends_rows": [dict(TREND_ROW)],
        "trends_status": 200,
        "trends_error_detail": None,
        "suspicious_rows": [dict(SUSPICIOUS_HUMAN_ROW), dict(SUSPICIOUS_BOT_ROW)],
        "suspicious_status": 200,
        "event_detail": dict(EVENT_DETAIL),
        "event_status": 200,
        "health_status": 200,
        "health": {
            "status": "ok",
            "source": "cassandra",
            "pipeline_mode": "REPLAY",
            "implementation_status": "activity_trends_suspicious_events",
            "dependencies": {"cassandra": "ready"},
        },
        "requests": [],
        "timeout": False,
    }

    def serve(request):
        state["requests"].append(request)
        if state["timeout"]:
            raise httpx.ReadTimeout("API timed out", request=request)
        if request.url.path in ("/api/v1/activity", "/api/v1/activity/range"):
            if state["activity_status"] != 200:
                return httpx.Response(state["activity_status"], json={"detail": "unavailable"})
            wiki = request.url.params["wiki"]
            rows = [{**row, "wiki": wiki} for row in state["rows"]]
            rows.sort(key=lambda row: row["window_start"], reverse=True)
            if request.url.path.endswith("/range"):
                start = datetime.fromisoformat(request.url.params["start"].replace("Z", "+00:00"))
                end = datetime.fromisoformat(request.url.params["end"].replace("Z", "+00:00"))
                rows = [row for row in rows if start <= datetime.fromisoformat(
                    row["window_start"].replace("Z", "+00:00")
                ) < end]
            else:
                rows = rows[:int(request.url.params.get("limit", "20"))]
            return httpx.Response(
                200,
                json={
                    "data": rows,
                    "generated_at": "2026-09-28T10:02:00Z",
                    "source": "cassandra",
                    "pipeline_mode": state["activity_mode"],
                    "provisional": True,
                },
            )
        if request.url.path == "/health":
            return httpx.Response(state["health_status"], json=state["health"])
        if request.url.path in ("/api/v1/trends", "/api/v2/trends"):
            if state["trends_status"] != 200:
                detail = state["trends_error_detail"] or {
                    "code": "DEPENDENCY_UNAVAILABLE",
                    "message": "Cassandra unavailable",
                }
                return httpx.Response(state["trends_status"], json={"detail": detail})
            wiki = request.url.params["wiki"]
            duration = int(request.url.params.get("duration_minutes", "5"))
            requested_window = request.url.params.get("window_start")
            rows = [{**row, "wiki": wiki,
                     "window_end": (datetime.fromisoformat(row["window_start"].replace("Z", "+00:00"))
                                    + timedelta(minutes=duration)).isoformat()}
                    for row in state["trends_rows"]]
            namespace = request.url.params.get("namespace")
            if namespace is not None:
                rows = [row for row in rows if row.get("namespace") == int(namespace)]
            if requested_window:
                rows = []
            rows = rows[:int(request.url.params.get("limit", "20"))]
            window_start = rows[0]["window_start"] if rows else None
            window_end = rows[0]["window_end"] if rows else None
            return httpx.Response(
                200,
                json={
                    "data": rows,
                    "window_start": window_start,
                    "window_end": window_end,
                    "duration_minutes": duration,
                    "namespace": int(namespace) if namespace is not None else None,
                    "generated_at": "2026-09-28T10:02:00Z",
                    "source": "cassandra",
                    "pipeline_mode": "REPLAY",
                    "provisional": True,
                },
            )
        if request.url.path == "/api/v2/trends/page-activity":
            return httpx.Response(200, json={
                "data": [], "start": request.url.params["start"], "end": request.url.params["end"],
                "generated_at": "2026-09-28T10:02:00Z", "source": "cassandra",
                "pipeline_mode": "REPLAY", "provisional": True,
            })
        if request.url.path == "/api/v1/suspicious-edits":
            if state["suspicious_status"] != 200:
                return httpx.Response(
                    state["suspicious_status"],
                    json={"detail": {"code": "DEPENDENCY_UNAVAILABLE", "message": "Unavailable"}},
                )
            wiki = request.url.params["wiki"]
            rows = [{**row, "wiki": wiki} for row in state["suspicious_rows"]]
            rows = [row for row in rows if row["risk_score"] >= int(request.url.params.get("min_score", "0"))]
            if request.url.params.get("include_bots") == "false":
                rows = [row for row in rows if not row["is_bot"]]
            if reason := request.url.params.get("risk_reason"):
                rows = [row for row in rows if reason in row["risk_reasons"]]
            rows = sorted(rows, key=lambda row: row["risk_score"], reverse=True)
            rows = rows[:int(request.url.params.get("limit", "20"))]
            return httpx.Response(
                200,
                json={
                    "data": rows,
                    "generated_at": "2026-09-28T10:02:00Z",
                    "source": "cassandra",
                    "pipeline_mode": "REPLAY",
                    "provisional": True,
                    "disclaimer": DISCLAIMER_TEXT,
                },
            )
        if request.url.path.startswith("/api/v1/events/"):
            if state["event_status"] != 200:
                return httpx.Response(
                    state["event_status"],
                    json={"detail": {"code": "EVENT_NOT_FOUND", "message": "Not found"}},
                )
            return httpx.Response(
                200,
                json={
                    "data": state["event_detail"],
                    "generated_at": "2026-09-28T10:02:00Z",
                    "source": "cassandra",
                    "pipeline_mode": "REPLAY",
                },
            )
        pytest.fail(f"Unexpected dashboard HTTP endpoint: {request.url}")

    original_client = httpx.Client
    transport = httpx.MockTransport(serve)

    def network_boundary(**kwargs):
        return original_client(**{**kwargs, "transport": transport})

    monkeypatch.setattr(httpx, "Client", network_boundary)
    monkeypatch.setenv("DASHBOARD_API_URL", "http://fixture-api:8000")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "fixture-kafka:9092")
    monkeypatch.setenv("WIKI_ALLOWLIST", "enwiki,viwiki")
    return state


def run_app():
    assert APP_PATH.is_file(), "Streamlit dashboard entrypoint has not been implemented"
    # First chart imports can be slow on a cold environment; API timeout remains 5s.
    return AppTest.from_file(str(APP_PATH), default_timeout=30).run()


def all_text(elements):
    return "\n".join(element.value for element in elements)


@pytest.mark.parametrize("page", ["Overview", "Trending", "Suspicious Edits", "System Status"])
def test_dashboard_omits_requested_metadata_and_uses_confirm_button(server, page):
    app = run_app()
    if page != "Overview":
        app.radio(key="page").set_value(page).run()
    captions = all_text(app.caption)
    for removed in (
        "Mode:", "Phản hồi API lúc:", "tổng toàn cầu", "updated_at:",
        "Tối đa 5 cửa sổ", "Cửa sổ 5 phút:", "Biểu đồ hiển thị tối đa 10",
        "Đếm trên", "Kiểm tra lúc:", "Trạng thái hệ thống áp dụng", "Đã cấu hình",
        "Quan sát hoạt động Wikipedia", "Tự làm mới mỗi 15 giây",
        "Dữ liệu hiển thị theo wiki được chọn",
    ):
        assert removed not in captions
    assert app.button(key="refresh").label == "Xác nhận"
    assert app.radio(key="page").proto.label_visibility.value == 2


def test_overview_renders_api_counts_and_selected_window_metadata(server):
    app = run_app()

    assert not app.exception
    assert [metric.value for metric in app.metric] == ["7", "5", "2", "5.00"]
    assert [metric.label for metric in app.metric] == [
        "Tổng sự kiện", "Tổng chỉnh sửa", "Trang mới", "Sửa/phút"
    ]
    assert app.selectbox(key="overview_minutes").value == 30
    charts = app.get("arrow_vega_lite_chart")
    assert len(charts) == 4
    assert app.selectbox(key="overview_activity_metric").value == "Chỉnh sửa"
    request = server["requests"][0]
    assert request.url.host == "fixture-api"
    assert dict(request.url.params) == {"wiki": "enwiki", "limit": "1"}


def test_wiki_selector_fetches_the_chosen_wiki(server):
    app = run_app()
    app.selectbox(key="wiki").set_value("viwiki").run()

    assert not app.exception
    assert server["requests"][-1].url.params["wiki"] == "viwiki"
    assert app.selectbox(key="overview_minutes").value == 30


def test_wiki_selector_and_api_request_use_configured_allowlist(server, monkeypatch):
    monkeypatch.setenv("WIKI_ALLOWLIST", "dewiki")
    app = run_app()

    assert not app.exception
    assert app.selectbox(key="wiki").options == ["dewiki"]
    assert app.selectbox(key="wiki").value == "dewiki"
    assert server["requests"][-1].url.params["wiki"] == "dewiki"
    assert app.selectbox(key="overview_minutes").value == 30


def test_local_api_default_uses_compose_published_port(server, monkeypatch):
    monkeypatch.delenv("DASHBOARD_API_URL")
    app = run_app()

    assert not app.exception
    request = server["requests"][0]
    assert request.url.host == "localhost"
    assert request.url.port == 18000


def test_range_selector_uses_selected_duration(server):
    server["rows"].append(
        {
            **ROW,
            "window_start": "2026-09-28T09:59:00Z",
            "window_end": "2026-09-28T10:00:00Z",
            "event_count": 4,
            "edit_count": 3,
            "new_page_count": 1,
            "anonymous_edit_count": 1,
            "bot_edit_count": 0,
        }
    )
    app = run_app()
    app.selectbox(key="overview_minutes").set_value(5).run()

    assert not app.exception
    assert [metric.value for metric in app.metric] == ["11", "8", "3", "4.00"]


def test_activity_chart_counts_and_order_match_the_api_windows(server):
    server["rows"].append(
        {
            **ROW,
            "window_start": "2026-09-28T09:59:00Z",
            "window_end": "2026-09-28T10:00:00Z",
            "event_count": 5,
            "edit_count": 3,
        }
    )
    app = run_app()
    chart = app.get("arrow_vega_lite_chart")[0].proto
    records = pa.ipc.open_stream(chart.data.data).read_all().to_pylist()
    assert len(records) == 30
    assert all(row["value"] is None for row in records[:-2])
    assert [(row["utc"], row["value"]) for row in records[-2:]] == [
        ("2026-09-28 09:59 UTC", 3), ("2026-09-28 10:00 UTC", 5)
    ]


def test_activity_metric_selection_updates_chart_inside_overview_fragment(server):
    app = run_app()
    for label, expected in (("Chỉnh sửa", 5), ("Sự kiện", 7), ("Trang mới", 2)):
        app.selectbox(key="overview_activity_metric").set_value(label).run()
        assert not app.exception
        chart = app.get("arrow_vega_lite_chart")[0].proto
        records = pa.ipc.open_stream(chart.data.data).read_all().to_pylist()
        assert records[-1]["value"] == expected


def test_selected_range_survives_refresh(server):
    old = {
        **ROW,
        "window_start": "2026-09-28T09:59:00Z",
        "window_end": "2026-09-28T10:00:00Z",
        "event_count": 4,
        "edit_count": 3,
        "new_page_count": 1,
    }
    server["rows"].append(old)
    app = run_app()
    app.selectbox(key="overview_minutes").set_value(5).run()
    server["rows"].append(
        {**ROW, "window_start": "2026-09-28T10:01:00Z", "window_end": "2026-09-28T10:02:00Z"}
    )
    app.button(key="refresh").click().run()
    assert app.selectbox(key="overview_minutes").value == 5

    server["rows"].remove(old)
    app.button(key="refresh").click().run()
    assert not app.exception
    assert app.metric[0].value == "14"


def test_manual_refresh_fetches_new_api_values(server):
    app = run_app()
    server["rows"][0]["event_count"] = 11
    app.button(key="refresh").click().run()

    assert not app.exception
    assert app.metric[0].value == "11"
    assert len(server["requests"]) == 4


def test_empty_dataset_shows_no_fabricated_metrics(server):
    server["rows"] = []
    app = run_app()

    assert not app.exception
    assert not app.metric
    assert "chưa có dữ liệu" in all_text(app.info).lower()
    assert not app.get("arrow_vega_lite_chart")


@pytest.mark.parametrize("failure", ["http503", "timeout"])
def test_api_outage_shows_an_error_without_counts(server, failure):
    if failure == "timeout":
        server["timeout"] = True
    else:
        server["activity_status"] = 503
    app = run_app()

    assert not app.exception
    assert not app.metric
    assert app.error


def test_trending_renders_table_links_and_provisional_metadata(server):
    app = run_app()
    app.radio(key="page").set_value("Trending").run()

    assert not app.exception
    assert len(app.dataframe) == 1
    df = app.dataframe[0].value
    assert df.iloc[0]["Trang"] == "Python (programming language)"
    assert df.iloc[0]["Liên kết"] == "https://en.wikipedia.org/wiki/Python_%28programming_language%29"
    assert df.iloc[0]["Chỉnh sửa"] == 12
    assert any(r.url.path == "/api/v2/trends" for r in server["requests"])
    captions = all_text(app.caption)
    assert "Đang cập nhật" not in captions
    assert "Xếp hạng tạm tính theo dữ liệu serving" not in captions


def test_trending_filters_and_refresh_state(server):
    app = run_app()
    app.radio(key="page").set_value("Trending").run()
    assert app.toggle(key="trending_auto_refresh").value is True
    app.toggle(key="trending_auto_refresh").set_value(False).run()
    app.selectbox(key="trends_duration").set_value(15).run()
    app.selectbox(key="trends_namespace").set_value("Bài viết").run()
    assert not app.exception
    calls = [r for r in server["requests"] if r.url.path == "/api/v2/trends"]
    assert calls[-1].url.params["duration_minutes"] == "15"
    assert calls[-1].url.params["namespace"] == "0"
    assert calls[-1].url.params["limit"] == "10"
    app.radio(key="page").set_value("Overview").run()
    app.radio(key="page").set_value("Trending").run()
    assert app.toggle(key="trending_auto_refresh").value is False
    assert app.selectbox(key="trends_duration").value == 15
    assert not app.warning


def test_trending_handles_empty_and_capacity_exceeded(server):
    server["trends_rows"] = []
    app = run_app()
    app.radio(key="page").set_value("Trending").run()
    assert not app.exception
    assert not app.dataframe
    assert "chưa có dữ liệu xu hướng" in all_text(app.info).lower()

    server["trends_status"] = 503
    server["trends_error_detail"] = {"code": "CAPACITY_EXCEEDED", "message": "Over 5000 rows"}
    app.button(key="refresh").click().run()
    assert not app.exception
    assert app.error
    assert "5.000" in all_text(app.error)


def test_suspicious_edits_renders_disclaimer_bot_filter_and_event_detail(server):
    app = run_app()
    app.radio(key="page").set_value("Suspicious Edits").run()

    assert not app.exception
    assert not app.warning
    assert len(app.dataframe) == 1
    assert len(app.dataframe[0].value) == 1

    app.checkbox(key="suspicious_include_bots_enwiki").set_value(True).run()
    assert not app.exception
    assert len(app.dataframe[0].value) == 2
    assert app.dataframe[0].value.iloc[0]["Trang"] == "Python (programming language)"

    app.session_state["suspicious_selected_event_enwiki"] = "evt-human-1"
    app.run()
    assert not app.exception
    assert server["requests"][-1].url.path == "/api/v1/events/evt-human-1"
    metrics = {m.label: m.value for m in app.metric}
    assert metrics["Điểm rủi ro"] == "60"
    assert metrics["Chênh lệch (B)"] == "-1500"


def test_suspicious_edits_handles_empty_and_outage(server):
    server["suspicious_rows"] = []
    app = run_app()
    app.radio(key="page").set_value("Suspicious Edits").run()

    assert not app.exception
    assert not app.dataframe
    assert "không có chỉnh sửa đáng ngờ" in all_text(app.info).lower()

    server["suspicious_status"] = 503
    app.button(key="refresh").click().run()
    assert not app.exception
    assert app.error


def test_suspicious_filters_and_scores_above_previous_maximum(server):
    server["suspicious_rows"] = [
        {**SUSPICIOUS_HUMAN_ROW, "risk_score": 85, "risk_reasons": ["REVERT_PATTERN"]},
        SUSPICIOUS_BOT_ROW,
    ]
    app = run_app()
    app.radio(key="page").set_value("Suspicious Edits").run()
    app.selectbox(key="suspicious_signal_enwiki").set_value("Dấu hiệu hoàn tác").run()
    assert not app.exception
    assert app.dataframe[0].value.iloc[0]["Điểm"] == 85
    request = [r for r in server["requests"] if r.url.path == "/api/v1/suspicious-edits"][-1]
    assert request.url.params["risk_reason"] == "REVERT_PATTERN"
    assert request.url.params["include_bots"] == "false"


def test_suspicious_missing_selection_clears_pause(server):
    app = run_app()
    app.radio(key="page").set_value("Suspicious Edits").run()
    app.session_state["suspicious_selected_event_enwiki"] = "evt-human-1"
    app.session_state["suspicious_paused_enwiki"] = True
    server["suspicious_rows"] = []
    app.run()
    state = app.session_state.filtered_state
    assert not state.get("suspicious_paused_enwiki", False)
    assert "suspicious_selected_event_enwiki" not in state
    assert any("không còn trong danh sách" in item.value.lower() for item in app.info)


def test_suspicious_detail_rejects_wrong_wiki(server):
    server["event_detail"] = {**EVENT_DETAIL, "wiki": "viwiki"}
    app = run_app()
    app.radio(key="page").set_value("Suspicious Edits").run()
    app.session_state["suspicious_selected_event_enwiki"] = "evt-human-1"
    app.run()
    assert any("không khớp Wikipedia" in item.value for item in app.error)
    assert not app.get("link_button")


def test_system_status_uses_actual_cassandra_readiness_and_only_kafka_configuration(server):
    server["health_status"] = 503
    server["health"] = {
        **server["health"],
        "status": "unavailable",
        "dependencies": {"cassandra": "unavailable"},
    }
    app = run_app()
    app.radio(key="page").set_value("System Status").run()

    assert not app.exception
    assert server["requests"][-1].url.path == "/health"
    metrics = {metric.label: metric.value for metric in app.metric}
    assert metrics["API · readiness"] == "HTTP 503"
    assert metrics["Cassandra"] == "unavailable"
    assert "Đã cấu hình" not in all_text(app.caption)
    assert "fixture-kafka:9092" not in all_text(app.code)
    assert "chưa kiểm tra kết nối" in all_text(app.info).lower()
    assert app.error
