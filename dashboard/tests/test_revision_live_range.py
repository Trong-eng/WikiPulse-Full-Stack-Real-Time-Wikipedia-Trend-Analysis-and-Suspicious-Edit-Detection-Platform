from datetime import datetime, timedelta, timezone

from streamlit.testing.v1 import AppTest

from dashboard.api_client import APIClient, APIResult
from dashboard.views import revision_history


def test_live_custom_range_survives_reruns_and_follow_uses_current_time(monkeypatch):
    base = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)

    class AdvancingClock(datetime):
        calls = 0

        @classmethod
        def now(cls, tz=None):
            cls.calls += 1
            return base + timedelta(seconds=cls.calls)

    calls = []
    monkeypatch.setattr(revision_history, "datetime", AdvancingClock)
    monkeypatch.setattr(APIClient, "get_policy2_revisions", lambda self, wiki, **kw:
                        calls.append(kw) or APIResult("error", message="test"))
    app = AppTest.from_string('''
from dashboard.api_client import APIClient
from dashboard.views.revision_history import _continuity
_continuity(APIClient("http://unit.test"), "enwiki", "day")
''').run()
    first_follow_end = calls[-1]["end"]
    app.run()
    assert calls[-1]["end"] > first_follow_end
    assert calls[-1]["end"] - calls[-1]["start"] == timedelta(hours=1)

    app.checkbox(key="continuity_follow").uncheck().run()
    start = "2026-11-30T10:00:00+00:00"
    end = "2026-11-30T11:00:00+00:00"
    app.text_input(key="continuity_start_enwiki").set_value(start).run()
    app.text_input(key="continuity_end_enwiki").set_value(end).run()
    app.run()
    assert app.text_input(key="continuity_start_enwiki").value == start
    assert app.text_input(key="continuity_end_enwiki").value == end
    assert calls[-1]["start"] == datetime.fromisoformat(start)
    assert calls[-1]["end"] == datetime.fromisoformat(end)
    app.checkbox(key="continuity_follow").check().run()
    assert calls[-1]["end"] - calls[-1]["start"] == timedelta(hours=1)
    assert calls[-1]["end"] > datetime.fromisoformat(end)
    app.checkbox(key="continuity_follow").uncheck().run()
    assert app.text_input(key="continuity_start_enwiki").value == start
    assert app.text_input(key="continuity_end_enwiki").value == end
