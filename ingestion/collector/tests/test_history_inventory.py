from datetime import datetime, timezone

import pytest

from ingestion.collector.app.history_inventory import (
    configured_months,
    lookback_start,
    partition_bounds,
    select_partitions,
)


def test_lookback_uses_calendar_months_and_clamps_leap_day():
    assert lookback_start(datetime(2024, 3, 31, 12, tzinfo=timezone.utc), 1) == datetime(
        2024, 2, 29, 12, tzinfo=timezone.utc
    )


@pytest.mark.parametrize("months", [0, -1])
def test_lookback_rejects_nonpositive_months(months):
    with pytest.raises(ValueError):
        lookback_start(datetime(2026, 1, 1, tzinfo=timezone.utc), months)


def test_lookback_rejects_naive_time():
    with pytest.raises(ValueError):
        lookback_start(datetime(2026, 1, 1), 1)


def test_partition_selection_is_half_open_and_uses_inventory():
    names = [
        "2026-10.enwiki.2025-12.tsv.bz2", "2026-10.enwiki.2026-01.tsv.bz2",
        "2026-10.enwiki.2026-02.tsv.bz2", "2026-10.enwiki.2026-03.tsv.bz2",
    ]
    start = datetime(2026, 1, 17, tzinfo=timezone.utc)
    end = datetime(2026, 3, 1, tzinfo=timezone.utc)
    assert select_partitions(names, "2026-10", "enwiki", start, end) == names[1:3]


def test_year_partition_and_missing_partitions_are_explicit():
    start = datetime(2025, 12, 1, tzinfo=timezone.utc)
    end = datetime(2026, 2, 1, tzinfo=timezone.utc)
    names = ["2026-10.viwiki.2025.tsv.bz2", "2026-10.viwiki.2026.tsv.bz2"]
    assert select_partitions(names, "2026-10", "viwiki", start, end) == names
    with pytest.raises(ValueError, match="missing"):
        select_partitions(names[:1], "2026-10", "viwiki", start, end)


def test_months_loads_dotenv_and_environment_override(tmp_path):
    envfile = tmp_path / ".env"
    envfile.write_text('HISTORY_LOOKBACK_MONTHS="6" # months\n', encoding="utf-8")
    assert configured_months({}, envfile) == 6
    assert configured_months({"HISTORY_LOOKBACK_MONTHS": "3"}, envfile) == 3
    assert configured_months({}, tmp_path / "missing") == 12


@pytest.mark.parametrize("value", ["0", "-3", "1.5", "abc", ""])
def test_months_rejects_bad_configuration(value, tmp_path):
    with pytest.raises(ValueError):
        configured_months({"HISTORY_LOOKBACK_MONTHS": value}, tmp_path / "missing")


def test_partition_bounds_identify_monthly_and_yearly_inputs():
    assert partition_bounds("2026-10.enwiki.2026-10.tsv.bz2", "enwiki", "2026-10") == (
        datetime(2026, 10, 1, tzinfo=timezone.utc), datetime(2026, 11, 1, tzinfo=timezone.utc))
    assert partition_bounds("2026-10.viwiki.2026.tsv.bz2", "viwiki", "2026-10") == (
        datetime(2026, 1, 1, tzinfo=timezone.utc), datetime(2027, 1, 1, tzinfo=timezone.utc))
    with pytest.raises(ValueError):
        partition_bounds("2026-10.viwiki.2025-10.tsv.bz2", "viwiki", "2026-10")
