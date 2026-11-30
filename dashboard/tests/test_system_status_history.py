"""System health history represents only checks observed during the session."""

from datetime import datetime, timedelta, timezone

import pytest
from streamlit.testing.v1 import AppTest

from dashboard.api_client import APIResult


@pytest.mark.parametrize(
    "result,api,cassandra,latency",
    [
        (APIResult("ok", {"status": "ok", "dependencies": {"cassandra": "ready"}}, 200),
         "ready", "ready", 42.0),
        (APIResult("unavailable", {"status": "unavailable", "dependencies": {
            "cassandra": "unavailable"}}, 503), "unavailable", "unavailable", 42.0),
        (APIResult("unavailable", status_code=None), "unreachable", "unknown", None),
        (APIResult("unavailable", {"detail": "error"}, 500), "error", "unknown", 42.0),
        (APIResult("ok", {"status": "ok", "dependencies": {}}, 200),
         "unknown", "unknown", 42.0),
        (APIResult("unavailable", {"dependencies": {"cassandra": "ready"}}, 500),
         "error", "unknown", 42.0),
        (APIResult("ok", {"status": "ok", "dependencies": {"cassandra": []}}, 200),
         "unknown", "unknown", 42.0),
        (APIResult("unavailable", {"status": "ok", "dependencies": {"cassandra": "ready"}}, 503),
         "unavailable", "unknown", 42.0),
        (APIResult("ok", {"status": "unavailable", "dependencies": {"cassandra": "unavailable"}}, 200),
         "unknown", "unknown", 42.0),
        (APIResult("unavailable", {"status": "unavailable", "dependencies": {"cassandra": "ready"}}, 503),
         "unavailable", "unknown", 42.0),
    ],
)
def test_snapshot_separates_http_and_cassandra_status(result, api, cassandra, latency):
    from dashboard.views.system_status import _snapshot

    stamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    observation = _snapshot(result, stamp, 42.0)
    assert observation["api_state"] == api
    assert observation["cassandra_state"] == cassandra
    assert observation["latency_ms"] == latency
    assert observation["checked_at"] == stamp


def test_history_prunes_one_hour_and_never_synthesizes_missing_checks():
    from dashboard.views.system_status import _keep_recent

    now = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    snapshots = [{"checked_at": now - timedelta(minutes=61)},
                 {"checked_at": now - timedelta(minutes=60)},
                 {"checked_at": now - timedelta(minutes=5)}]
    assert _keep_recent(snapshots, now) == snapshots[1:]


def test_response_time_chart_only_shows_observed_points():
    from dashboard.views.system_status import _latency_chart

    now = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    rows = [{"checked_at": now, "latency_ms": 10, "http_status": 200},
            {"checked_at": now + timedelta(seconds=30), "latency_ms": None, "http_status": None},
            {"checked_at": now + timedelta(seconds=60), "latency_ms": 20, "http_status": 503}]
    spec = _latency_chart(rows).to_dict()
    assert [item["latency"] for item in spec["data"]["values"]] == [10, 20]
    assert spec["mark"]["type"] == "point"


def test_controls_default_and_session_history_follow_user_choices():
    app = AppTest.from_string('''
from dashboard.api_client import APIResult
from dashboard.views.system_status import controls, render
class Client:
    def get_health(self):
        return APIResult("ok", {"status": "ok", "dependencies": {"cassandra": "ready"}}, 200)
interval = controls()
render(Client(), "enwiki")
''').run()
    assert not app.exception
    assert app.toggle(key="status_auto_refresh").value is True
    assert app.selectbox(key="status_interval").value == 30
    assert app.selectbox(key="status_history_minutes").value == 30
    app.selectbox(key="status_interval").set_value(10).run()
    app.toggle(key="status_auto_refresh").set_value(False).run()
    assert not app.exception
    assert app.toggle(key="status_auto_refresh").value is False
    assert len(app.session_state["system_status_history"]) == 3
    app.button(key="status_check_now").click().run()
    assert len(app.session_state["system_status_history"]) == 4
