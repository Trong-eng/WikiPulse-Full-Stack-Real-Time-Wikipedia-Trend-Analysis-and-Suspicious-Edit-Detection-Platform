"""Check chart contents against synthetic serving responses."""

import json

import pyarrow.ipc as ipc

from dashboard.tests.test_app import (
    SUSPICIOUS_BOT_ROW,
    SUSPICIOUS_HUMAN_ROW,
    TREND_ROW,
    run_app,
)

pytest_plugins = ("dashboard.tests.test_app",)


def test_trend_chart_shows_first_ten_in_api_order_without_truncating_table(server):
    server["trends_rows"] = [
        {**TREND_ROW, "page_key": str(i), "page_title": f"Page {i}", "trend_score": 1 - i / 100}
        for i in range(12)
    ]
    app = run_app()
    app.radio(key="page").set_value("Trending").run()
    app.selectbox(key="trends_limit_enwiki").set_value(20).run()

    assert not app.exception
    charts = app.get("arrow_vega_lite_chart")
    assert len(charts) == 2
    chart = charts[0].proto
    assert len(app.dataframe[0].value) == 12
    rows = ipc.open_stream(chart.data.data).read_all().to_pylist()
    assert len(rows) == 10
    assert [row["rank"] for row in rows] == list(range(1, 11))
    assert [row["title"] for row in rows] == [f"Page {i}" for i in range(10)]
    assert rows[0]["score"] == 1.0
    assert rows[-1]["score"] == 0.91


def test_risk_chart_counts_only_displayed_rows_and_bot_filter(server):
    server["suspicious_rows"] = [SUSPICIOUS_HUMAN_ROW, SUSPICIOUS_BOT_ROW]
    app = run_app()
    app.radio(key="page").set_value("Suspicious Edits").run()
    app.checkbox(key="suspicious_include_bots_enwiki").uncheck().run()

    assert not app.exception
    charts = app.get("arrow_vega_lite_chart")
    assert len(charts) == 2
    spec = json.loads(charts[0].proto.spec)
    assert spec["encoding"]["x"]["axis"]["format"] == "d"
    assert spec["height"] >= 200
    rows = ipc.open_stream(charts[0].proto.data.data).read_all().to_pylist()
    assert {row["Tín hiệu"]: row["Số chỉnh sửa"] for row in rows} == {
        "Xóa nhiều nội dung": 1,
        "Chỉnh sửa ẩn danh": 1,
    }
    assert len(app.dataframe[0].value) == 1
    assert not app.warning


def test_all_bots_filtered_before_api_limit_gives_empty_results(server):
    server["suspicious_rows"] = [SUSPICIOUS_BOT_ROW]
    app = run_app()
    app.radio(key="page").set_value("Suspicious Edits").run()
    app.checkbox(key="suspicious_include_bots_enwiki").uncheck().run()

    message = " ".join(item.value for item in app.info).lower()
    assert "không có chỉnh sửa đáng ngờ" in message
    request = [r for r in server["requests"] if r.url.path == "/api/v1/suspicious-edits"][-1]
    assert request.url.params["include_bots"] == "false"


def test_selected_event_survives_refresh_until_it_disappears(server):
    app = run_app()
    app.radio(key="page").set_value("Suspicious Edits").run()
    app.session_state["suspicious_selected_event_enwiki"] = "evt-human-1"
    server["suspicious_rows"].insert(
        0, {**SUSPICIOUS_HUMAN_ROW, "event_id": "evt-new"}
    )
    app.button(key="refresh").click().run()
    assert app.session_state["suspicious_selected_event_enwiki"] == "evt-human-1"

    server["suspicious_rows"] = [SUSPICIOUS_BOT_ROW]
    app.checkbox(key="suspicious_include_bots_enwiki").check().run()
    assert not app.exception
    assert "suspicious_selected_event_enwiki" not in app.session_state.filtered_state
    assert any("sự kiện đã chọn không còn" in info.value.lower() for info in app.info)
