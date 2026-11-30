"""Overview must not confuse unknown continuity with an observed zero."""

from datetime import datetime, timezone

import pytest


def test_gap_with_no_observations_is_unknown_not_zero():
    from dashboard.views.overview import _continuity_summary

    summary = _continuity_summary({"revision_count": 0, "segments": [{"status": "gap"}]})
    assert summary == (None, False)


@pytest.mark.parametrize("status", ["data", "gap"])
def test_partial_range_shows_observed_count_but_cannot_compare(status):
    from dashboard.views.overview import _continuity_summary

    summary = _continuity_summary({"revision_count": 3, "segments": [{"status": status}]})
    assert summary == (3, False)


def test_full_range_allows_comparison_including_real_zero():
    from dashboard.views.overview import _continuity_summary

    assert _continuity_summary({"revision_count": 0, "segments": [{"status": "full"}]}) == (0, True)


def test_mixed_segments_are_not_complete():
    from dashboard.views.overview import _continuity_summary

    assert _continuity_summary({"revision_count": 5, "segments": [
        {"status": "full"}, {"status": "gap"}]}) == (5, False)


def test_comparison_requires_same_wiki_scope_and_generation():
    from dashboard.views.overview import _same_continuity_generation

    payload = {"wiki": "enwiki", "scope_start": "2025-11-26T09:28:16Z", "generation": 7}
    assert _same_continuity_generation(payload, dict(payload))
    for changed in ({"wiki": "viwiki"}, {"generation": 8}, {"scope_start": "2025-11-27T09:28:16Z"}):
        assert not _same_continuity_generation(payload, {**payload, **changed})


def test_previous_calendar_month_clips_end_of_month():
    from dashboard.views.overview import _previous_history_window

    start = datetime(2026, 3, 31, 12, tzinfo=timezone.utc)
    end = datetime(2026, 4, 30, 12, tzinfo=timezone.utc)
    assert _previous_history_window(start, end, "month") == (
        datetime(2026, 2, 28, 12, tzinfo=timezone.utc), start)


@pytest.mark.parametrize("period,start,end,expected", [
    ("day", "2026-11-01T00:00:00+00:00", "2026-11-02T00:00:00+00:00", True),
    ("day", "2026-11-01T10:00:00+00:00", "2026-11-02T00:00:00+00:00", False),
    ("month", "2026-11-01T00:00:00+00:00", "2026-12-01T00:00:00+00:00", True),
    ("month", "2026-11-26T09:28:16+00:00", "2026-12-01T00:00:00+00:00", False),
])
def test_comparison_requires_whole_calendar_periods(period, start, end, expected):
    from dashboard.views.overview import _whole_history_period

    assert _whole_history_period(datetime.fromisoformat(start), datetime.fromisoformat(end), period) is expected
