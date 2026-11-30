"""System status must not expose endpoint addresses or arbitrary health payloads."""

from streamlit.testing.v1 import AppTest


def test_status_redacts_endpoint_configuration_and_untrusted_health(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "192.0.2.21:9092")
    app = AppTest.from_string(
        '''
from dashboard.api_client import APIResult
from dashboard.views.system_status import render

class FakeClient:
    base_url = "http://user:secret@192.0.2.22:8000"
    def get_health(self):
        return APIResult("ok", {
            "status": "ok", "pipeline_mode": "LIVE",
            "implementation_status": "activity_trends_suspicious_events",
            "dependencies": {"cassandra": "ready"},
            "unexpected_private": "192.0.2.23"
        }, 200)

render(FakeClient(), "enwiki")
'''
    ).run()
    assert not app.exception
    visible = " ".join(
        str(element.value)
        for kind in ("caption", "markdown", "code", "json", "info", "success", "error")
        for element in app.get(kind)
    )
    for secret in ("192.0.2.21", "192.0.2.22", "192.0.2.23", "user", "secret"):
        assert secret not in visible
    assert "chưa kiểm tra kết nối kafka" in visible.lower()
    assert "chưa kiểm tra kết nối" in visible.lower()


def test_status_does_not_render_untrusted_http_error_message():
    app = AppTest.from_string(
        '''
import httpx
from dashboard.api_client import APIClient
from dashboard.views.system_status import render

transport = httpx.MockTransport(lambda request: httpx.Response(422, json={
    "detail": {"code": "INVALID_QUERY", "message": "private 192.0.2.99"}
}))
render(APIClient("http://fixture-api", transport=transport), "enwiki")
'''
    ).run()
    assert not app.exception
    errors = " ".join(element.value for element in app.error)
    assert "192.0.2.99" not in errors
    assert errors
