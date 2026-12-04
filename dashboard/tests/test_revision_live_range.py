from datetime import datetime, timedelta, timezone

import pytest
from streamlit.testing.v1 import AppTest

from dashboard.api_client import APIClient, APIResult
from dashboard.views import revision_history


@pytest.mark.parametrize("lag,available,expected,period", [
    (15, 60, 60, "minute"),
    (48, 120, 60, "minute"),
    (60, 120, 75, "minute"),
    (96, 180, 120, "minute"),
    (120, 180, 150, "hour"),
    (240, 600, 300, "hour"),
    (240, 250, 250, "hour"),
    (16_128, 30_000, 20_160, "hour"),
    (16_132, 30_000, 20_165, "day"),
    (10, 30, 30, "minute"),
])
def test_follow_window_covers_tx_with_minimum_hour(lag, available, expected, period):
    end = datetime(2026, 12, 4, 10, tzinfo=timezone.utc)
    scope = {"as_of": end.isoformat(), "tx": (end - timedelta(minutes=lag)).isoformat(),
             "scope_start": (end - timedelta(minutes=available)).isoformat()}
    assert revision_history._follow_window(scope) == (end - timedelta(minutes=expected), end, period)


def test_live_automatically_uses_api_time(monkeypatch):
    base = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)

    class AdvancingClock(datetime):
        calls = 0

        @classmethod
        def now(cls, tz=None):
            cls.calls += 1
            return base + timedelta(seconds=cls.calls)

    calls = []
    frontier = {"tx": base - timedelta(hours=3)}
    def scope(*_):
        return APIResult("ok", {"scope_start": (base - timedelta(days=3)).isoformat(),
                                "tx": frontier["tx"].isoformat(),
                                "as_of": AdvancingClock.now().isoformat()})

    monkeypatch.setattr(APIClient, "get_continuous_page_scope", scope)
    monkeypatch.setattr(APIClient, "get_policy2_revisions", lambda self, wiki, **kw:
                        calls.append(kw) or APIResult("error", message="test"))
    app = AppTest.from_string('''
from dashboard.api_client import APIClient
from dashboard.views.revision_history import _continuity
_continuity(APIClient("http://unit.test"), "enwiki")
''').run()
    first_follow_end = calls[-1]["end"]
    assert calls[-1]["start"] == frontier["tx"] - (first_follow_end - frontier["tx"]) / 4
    assert calls[-1]["period"] == "hour"
    frontier["tx"] = base - timedelta(minutes=10)
    app.run()
    assert calls[-1]["end"] > first_follow_end
    assert calls[-1]["end"] - calls[-1]["start"] == timedelta(hours=1)
    assert calls[-1]["period"] == "minute"

    assert not app.checkbox and not app.text_input
