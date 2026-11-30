from datetime import datetime, timedelta, timezone

import pytest


@pytest.mark.parametrize(("age", "expected"), [
    (timedelta(seconds=30), "LIVE"),
    (timedelta(minutes=2), "LIVE"),
    (timedelta(minutes=2, seconds=1), "Dữ liệu chậm"),
])
def test_live_freshness_uses_window_end_not_response_time(age, expected):
    from dashboard.views.live_freshness import freshness_text

    now = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)
    result = freshness_text("LIVE", now - age, now)
    assert expected in result
    assert (now - age).strftime("%Y-%m-%d %H:%M UTC") in result


def test_replay_does_not_claim_live_and_missing_is_unknown():
    from dashboard.views.live_freshness import freshness_text

    now = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)
    assert freshness_text("REPLAY", now - timedelta(days=1), now) is None
    assert "Chưa có dữ liệu" in freshness_text("LIVE", None, now)


def test_future_window_is_not_claimed_fresh():
    from dashboard.views.live_freshness import freshness_text

    now = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)
    assert "Chưa xác minh" in freshness_text("LIVE", now + timedelta(minutes=2), now)
