"""Presentation rules for the Suspicious Edits redesign."""

from dashboard.views.suspicious_edits import _risk_distribution, _wikipedia_diff_url


def test_score_distribution_uses_observed_values_not_fixed_algorithm_maximum():
    rows = [{"risk_score": 10}, {"risk_score": 75}, {"risk_score": 100}, {"risk_score": 75}]
    assert _risk_distribution(rows) == [
        {"Điểm": 10, "Số chỉnh sửa": 1},
        {"Điểm": 75, "Số chỉnh sửa": 2},
        {"Điểm": 100, "Số chỉnh sửa": 1},
    ]
    assert _risk_distribution([]) == []


def test_revision_diff_requires_valid_ids_and_allowed_wiki():
    assert _wikipedia_diff_url("enwiki", 123, 456) == (
        "https://en.wikipedia.org/w/index.php?diff=456&oldid=123"
    )
    assert _wikipedia_diff_url("enwiki", None, 456) is None
    assert _wikipedia_diff_url("enwiki", 0, 456) is None
    assert _wikipedia_diff_url("bad.example", 123, 456) is None


def test_selection_callback_uses_event_id_and_pauses_refresh(monkeypatch):
    from dashboard.views import suspicious_edits

    state = {"table": {"selection": {"rows": [1]}}}
    monkeypatch.setattr(suspicious_edits.st, "session_state", state)
    suspicious_edits._select_row("table", "enwiki", ["first", "second"])
    assert state["suspicious_selected_event_enwiki"] == "second"
    assert state["suspicious_paused_enwiki"] is True
    assert state["suspicious_needs_app_rerun"] is True
