from datetime import datetime, timedelta, timezone

import pytest

from dashboard.overview_aggregation import aggregate_activity, compare_summaries

UTC = timezone.utc
START = datetime(2026, 11, 26, 23, 58, tzinfo=UTC)


def row(start, events=10, edits=6, new=2, anon=3, bot=2):
    return {
        "window_start": start.isoformat(),
        "window_end": (start + timedelta(minutes=1)).isoformat(),
        "event_count": events,
        "edit_count": edits,
        "new_page_count": new,
        "anonymous_edit_count": anon,
        "bot_edit_count": bot,
    }


@pytest.mark.parametrize("minutes", [5, 30, 60])
def test_aggregate_full_windows_and_midnight(minutes):
    rows = [row(START + timedelta(minutes=i)) for i in reversed(range(minutes))]
    summary = aggregate_activity(rows, START, START + timedelta(minutes=minutes))
    assert summary.expected_minutes == minutes
    assert summary.observed_minutes == minutes
    assert summary.observed_complete
    assert summary.points[0]["window_start"] == START
    assert summary.points[-1]["window_start"] == START + timedelta(minutes=minutes - 1)
    assert summary.totals["event_count"] == minutes * 10
    assert summary.totals["edit_count"] == minutes * 6
    assert summary.other_event_count == minutes * 2
    assert summary.edits_per_observed_minute == 6
    assert summary.anonymous_percentage == 50
    assert summary.bot_percentage == pytest.approx(100 / 3)


def test_gaps_are_null_and_zero_is_observed():
    rows = [row(START), row(START + timedelta(minutes=2), 0, 0, 0, 0, 0)]
    summary = aggregate_activity(rows, START, START + timedelta(minutes=3))
    assert summary.observed_minutes == 2
    assert not summary.observed_complete
    assert summary.points[1]["event_count"] is None
    assert summary.points[2]["event_count"] == 0
    assert summary.edits_per_observed_minute == 3


def test_empty_and_zero_denominator_are_unavailable():
    empty = aggregate_activity([], START, START + timedelta(minutes=1))
    assert empty.totals["event_count"] is None
    assert empty.edits_per_observed_minute is None
    assert empty.bot_percentage is None
    zero = aggregate_activity([row(START, 0, 0, 0, 0, 0)], START, START + timedelta(minutes=1))
    assert zero.totals["event_count"] == 0
    assert zero.edits_per_observed_minute == 0
    assert zero.bot_percentage is None and zero.anonymous_percentage is None


@pytest.mark.parametrize("mutation", ["duplicate", "outside", "duration", "unaligned", "negative", "bool", "inconsistent"])
def test_invalid_rows_rejected(mutation):
    item = row(START)
    rows = [item]
    if mutation == "duplicate":
        rows.append(dict(item))
    elif mutation == "outside":
        rows = [row(START + timedelta(minutes=5))]
    elif mutation == "duration":
        item["window_end"] = (START + timedelta(minutes=2)).isoformat()
    elif mutation == "unaligned":
        item["window_start"] = (START + timedelta(seconds=1)).isoformat()
    elif mutation == "negative":
        item["event_count"] = -1
    elif mutation == "bool":
        item["event_count"] = True
    else:
        item["edit_count"] = 20
    with pytest.raises(ValueError):
        aggregate_activity(rows, START, START + timedelta(minutes=5))


def test_comparison_requires_adjacent_complete_periods_and_nonzero_baseline():
    previous = aggregate_activity([row(START)], START, START + timedelta(minutes=1))
    current_start = START + timedelta(minutes=1)
    current = aggregate_activity(
        [row(current_start, 20, 12, 4, 6, 4)], current_start, current_start + timedelta(minutes=1)
    )
    assert compare_summaries(current, previous)["edit_count"] == 100
    missing = aggregate_activity([], current_start, current_start + timedelta(minutes=1))
    assert compare_summaries(missing, previous)["edit_count"] is None
    zero = aggregate_activity([row(START, 0, 0, 0, 0, 0)], START, current_start)
    assert compare_summaries(current, zero)["edit_count"] is None
    nonadjacent = aggregate_activity([row(START)], START, current_start)
    assert compare_summaries(nonadjacent, previous)["event_count"] is None
