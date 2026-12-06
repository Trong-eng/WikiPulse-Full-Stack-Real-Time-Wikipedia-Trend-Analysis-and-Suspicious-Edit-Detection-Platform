from datetime import datetime, timedelta, timezone

import pytest
from streamlit.testing.v1 import AppTest

from dashboard.api_client import APIClient, APIResult
from dashboard.views import revision_history


@pytest.mark.parametrize("lag,available,expected,period", [
    (15, 60, 60, "5min"),
    (48, 120, 60, "5min"),
    (60, 120, 75, "5min"),
    (96, 180, 120, "5min"),
    (120, 180, 150, "5min"),
    (240, 600, 300, "5min"),
    (240, 250, 250, "5min"),
    (1_152, 1_500, 1_440, "5min"),
    (1_156, 1_500, 1_445, "15min"),
    (6_912, 9_000, 8_640, "15min"),
    (6_916, 9_000, 8_645, "hour"),
    (16_128, 30_000, 20_160, "hour"),
    (16_132, 30_000, 20_165, "day"),
    (10, 30, 30, "5min"),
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
    assert calls[-1]["period"] == "5min"
    frontier["tx"] = base - timedelta(minutes=10)
    app.run()
    assert calls[-1]["end"] > first_follow_end
    assert calls[-1]["end"] - calls[-1]["start"] == timedelta(hours=1)
    assert calls[-1]["period"] == "5min"

    assert not app.selectbox and not app.text_input
    app.checkbox(key="continuity_custom").check().run()
    start, end = "2026-11-30T10:00:00+00:00", "2026-11-30T11:00:00+00:00"
    app.text_input(key="continuity_start_enwiki").set_value(start).run()
    app.text_input(key="continuity_end_enwiki").set_value(end).run()
    app.selectbox(key="history_live_period").set_value("week").run()
    assert calls[-1] == {"start": datetime.fromisoformat(start), "end": datetime.fromisoformat(end), "period": "week"}
    app.checkbox(key="continuity_custom").uncheck().run()
    assert not app.selectbox and not app.text_input
    app.checkbox(key="continuity_custom").check().run()
    assert app.text_input(key="continuity_start_enwiki").value == start
    assert app.text_input(key="continuity_end_enwiki").value == end
    assert app.selectbox(key="history_live_period").value == "week"
