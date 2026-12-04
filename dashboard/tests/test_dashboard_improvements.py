"""Presentation preserves exact continuity boundaries and missing values."""

from datetime import date

from dashboard.views.history_controls import valid_saved_range
from dashboard.views.overview import _coverage_counts, _period_details
from dashboard.views.revision_history import _timeline_chart
from dashboard.views.suspicious_edits import _result_counts


def test_timeline_uses_real_segment_boundaries_and_statuses():
    segments = [
        {"start": "2026-11-01T00:00:00Z", "end": "2026-11-01T00:01:15Z", "status": "full"},
        {"start": "2026-11-01T00:01:15Z", "end": "2026-11-01T00:03:00Z", "status": "gap"},
    ]
    spec = _timeline_chart(segments).to_dict()
    assert spec["data"]["values"] == [{**segment, "lane": "Continuity"} for segment in segments]
    assert spec["encoding"]["x"]["field"] == "start"
    assert spec["encoding"]["x2"]["field"] == "end"


def test_period_summary_keeps_unobserved_gap_unknown():
    rows = [
        {"coverage": "full", "observed_revision_count": 0, "interval_start": "a", "interval_end": "b"},
        {"coverage": "gap", "observed_revision_count": 0, "interval_start": "b", "interval_end": "c"},
        {"coverage": "gap", "observed_revision_count": 3, "interval_start": "c", "interval_end": "d"},
    ]
    assert _coverage_counts(rows) == {"full": 1, "data": 0, "gap": 2}
    assert [row["Revision quan sát"] for row in _period_details(rows)] == [0, None, 3]


def test_suspicious_counts_report_requested_returned_visible_and_limit():
    assert _result_counts(10, 10, 2) == "Yêu cầu tối đa 10 · API trả 10 · Hiển thị 2 · Đã đạt giới hạn kết quả"
    assert _result_counts(20, 3, 1) == "Yêu cầu tối đa 20 · API trả 3 · Hiển thị 1"


def test_saved_date_range_is_only_reused_within_current_scope():
    low, high = date(2026, 1, 1), date(2026, 2, 28)
    assert valid_saved_range((low, high), low, high)
    assert not valid_saved_range((date(2025, 12, 31), high), low, high)
    assert not valid_saved_range((high, low), low, high)
