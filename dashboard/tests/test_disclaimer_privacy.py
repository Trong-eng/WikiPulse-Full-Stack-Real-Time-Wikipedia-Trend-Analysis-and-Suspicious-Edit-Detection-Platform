"""Do not show API-provided disclaimer content on the dashboard."""

from streamlit.testing.v1 import AppTest


def test_suspicious_view_does_not_show_api_disclaimer():
    app = AppTest.from_string(
        '''
from dashboard.api_client import APIResult
from dashboard.views.suspicious_edits import render

class FakeClient:
    def get_suspicious_edits(self, wiki, **kwargs):
        return APIResult("empty", {
            "data": [], "pipeline_mode": "REPLAY", "provisional": True,
            "source": "cassandra", "generated_at": "2026-09-28T10:02:00Z",
            "disclaimer": "192.0.2.99"
        }, 200)

render(FakeClient(), "enwiki")
'''
    ).run()
    assert not app.exception
    assert not app.warning
