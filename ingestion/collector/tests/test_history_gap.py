from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app.history_gap import derive_windows, parse_samples


def sample(minute, reconnects, published):
    return {"observed_at": datetime(2026, 11, 26, 10, minute, tzinfo=timezone.utc),
            "reconnects": reconnects, "published": published}


def test_reconnect_gets_conservative_window_and_unverified_status():
    result = derive_windows([sample(0, 0, 100), sample(1, 1, 200)], timedelta(minutes=2))
    assert result == [{"start": datetime(2026, 11, 26, 9, 58, tzinfo=timezone.utc),
                       "end": datetime(2026, 11, 26, 10, 3, tzinfo=timezone.utc),
                       "kind": "reconnect", "coverage": "unverified"}]


def test_counter_reset_is_treated_as_possible_restart():
    result = derive_windows([sample(0, 3, 100), sample(1, 0, 10)], timedelta(minutes=1))
    assert result[0]["kind"] == "restart"
    assert result[0]["coverage"] == "unverified"


def test_duplicate_or_out_of_order_samples_are_rejected():
    with pytest.raises(ValueError):
        derive_windows([sample(1, 0, 10), sample(0, 0, 5)], timedelta(minutes=1))


def test_fewer_than_two_samples_cannot_be_interpreted_as_no_gap():
    with pytest.raises(ValueError, match="at least two"):
        derive_windows([sample(0, 0, 10)], timedelta(minutes=1))


def test_malformed_counter_is_not_silently_skipped():
    with pytest.raises(ValueError, match="invalid counter"):
        parse_samples(['{"service":"collector","timestamp":"2026-11-26T10:00:00Z",'
                       '"message":"counters {bad}"}'])
