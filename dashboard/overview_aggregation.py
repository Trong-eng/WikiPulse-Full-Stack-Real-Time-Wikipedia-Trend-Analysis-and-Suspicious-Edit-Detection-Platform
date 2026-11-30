"""Aggregate observed one-minute activity windows without inventing missing data."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

MINUTE = timedelta(minutes=1)
COUNT_FIELDS = (
    "event_count", "edit_count", "new_page_count", "anonymous_edit_count", "bot_edit_count"
)


@dataclass(frozen=True)
class ActivitySummary:
    start: datetime
    end: datetime
    expected_minutes: int
    observed_minutes: int
    points: list[dict[str, Any]]
    totals: dict[str, int | None]
    other_event_count: int | None
    edits_per_observed_minute: float | None
    anonymous_percentage: float | None
    bot_percentage: float | None

    @property
    def observed_complete(self) -> bool:
        """All expected rows are present; this does not guarantee source completeness."""
        return self.observed_minutes == self.expected_minutes


def _utc(value: datetime | str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
        if not isinstance(parsed, datetime) or parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("Timestamp must include a timezone")
        return parsed.astimezone(timezone.utc)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("Invalid timestamp") from exc


def aggregate_activity(
    rows: list[dict[str, Any]], start: datetime, end: datetime
) -> ActivitySummary:
    """Validate a bounded range and return one point per minute, using None for gaps."""
    start, end = _utc(start), _utc(end)
    if (start.second or start.microsecond or end.second or end.microsecond or end <= start
            or end - start > timedelta(minutes=120)):
        raise ValueError("Range must be minute-aligned and span 1–120 minutes")
    indexed: dict[datetime, dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Invalid activity row")
        try:
            window_start, window_end = _utc(row["window_start"]), _utc(row["window_end"])
            counts = {key: row[key] for key in COUNT_FIELDS}
        except KeyError as exc:
            raise ValueError("Incomplete activity row") from exc
        if (window_start.second or window_start.microsecond or window_end != window_start + MINUTE
                or not start <= window_start < end or window_start in indexed):
            raise ValueError("Invalid, duplicate, or out-of-range window")
        if any(type(value) is not int or value < 0 for value in counts.values()):
            raise ValueError("Invalid activity count")
        if (counts["edit_count"] + counts["new_page_count"] > counts["event_count"]
                or max(counts["bot_edit_count"], counts["anonymous_edit_count"]) > counts["edit_count"]):
            raise ValueError("Inconsistent activity counts")
        indexed[window_start] = {"window_start": window_start, **counts}

    expected = int((end - start) / MINUTE)
    points = [
        indexed.get(start + i * MINUTE, {"window_start": start + i * MINUTE, **dict.fromkeys(COUNT_FIELDS)})
        for i in range(expected)
    ]
    observed = len(indexed)
    totals = {
        field: sum(item[field] for item in indexed.values()) if observed else None
        for field in COUNT_FIELDS
    }
    if observed:
        events = totals["event_count"]
        edits = totals["edit_count"]
        new = totals["new_page_count"]
        other = events - edits - new
        average = edits / observed
        anonymous = totals["anonymous_edit_count"] / edits * 100 if edits else None
        bot = totals["bot_edit_count"] / edits * 100 if edits else None
    else:
        other = average = anonymous = bot = None
    return ActivitySummary(start, end, expected, observed, points, totals, other, average, anonymous, bot)


def compare_summaries(current: ActivitySummary, previous: ActivitySummary) -> dict[str, float | None]:
    """Percent change only for adjacent equal-length periods with all expected rows present."""
    keys = ("event_count", "edit_count", "new_page_count", "edits_per_observed_minute")
    changes: dict[str, float | None] = dict.fromkeys(keys)
    if not (current.observed_complete and previous.observed_complete
            and previous.end == current.start
            and current.expected_minutes == previous.expected_minutes):
        return changes
    for key in keys:
        new = current.edits_per_observed_minute if key == keys[-1] else current.totals[key]
        old = previous.edits_per_observed_minute if key == keys[-1] else previous.totals[key]
        if new is not None and old is not None and old != 0:
            changes[key] = (new - old) / old * 100
    return changes
