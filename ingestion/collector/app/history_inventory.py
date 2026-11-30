"""Plan download partitions without modifying streaming data or network state."""

import calendar
import re
from datetime import datetime, timezone
from pathlib import Path


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("time must have a timezone")
    return value.astimezone(timezone.utc)


def lookback_start(end: datetime, months: int) -> datetime:
    """Subtract calendar months, clamping the day in a shorter target month."""
    end = _utc(end)
    if isinstance(months, bool) or not isinstance(months, int) or months < 1:
        raise ValueError("months must be a positive integer")
    year, month = divmod(end.year * 12 + end.month - 1 - months, 12)
    if not 1 <= year <= 9999:
        raise ValueError("lookback is outside supported datetime range")
    month += 1
    return end.replace(year=year, month=month, day=min(end.day, calendar.monthrange(year, month)[1]))


def configured_months(env, env_file=".env") -> int:
    """Read HISTORY_LOOKBACK_MONTHS from environment, then .env, then default 12."""
    key = "HISTORY_LOOKBACK_MONTHS"
    value = env.get(key)
    if value is None:
        path = Path(env_file)
        values = []
        if path.exists():
            for line in path.read_text(encoding="utf-8-sig").splitlines():
                match = re.match(r"^\s*(?:export\s+)?HISTORY_LOOKBACK_MONTHS\s*=\s*(.*)$", line)
                if match:
                    values.append(match.group(1).strip())
            if len(values) > 1:
                raise ValueError(f"{key} must appear at most once")
        value = values[0] if values else "12"
        if value[:1] in {"'", '"'}:
            quoted = re.fullmatch(r"(['\"])([0-9]+)\1\s*(?:#.*)?", value)
            if quoted is None:
                raise ValueError(f"{key} must be a positive integer")
            value = quoted.group(2)
        else:
            value = value.split("#", 1)[0].strip()
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]+", value) or int(value) < 1:
        raise ValueError(f"{key} must be a positive integer")
    return int(value)


def partition_bounds(name: str, wiki: str, snapshot: str):
    """Return nominal UTC time bounds of a canonical snapshot file partition."""
    if wiki not in {"enwiki", "viwiki"} or not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", snapshot):
        raise ValueError("invalid snapshot or wiki")
    period = r"(\d{4}-\d{2})" if wiki == "enwiki" else r"(\d{4})"
    match = re.fullmatch(rf"{re.escape(snapshot)}\.{re.escape(wiki)}\.{period}\.tsv\.bz2", name)
    if match is None:
        raise ValueError("invalid snapshot partition filename")
    label = match.group(1)
    lo = datetime.fromisoformat(label + ("-01" if wiki == "enwiki" else "-01-01"))
    lo = lo.replace(tzinfo=timezone.utc)
    if wiki == "enwiki" and lo.month < 12:
        hi = lo.replace(month=lo.month + 1)
    else:
        hi = lo.replace(year=lo.year + 1, month=1)
    return lo, hi


def select_partitions(names, snapshot: str, wiki: str, start: datetime, end: datetime) -> list[str]:
    """Select exact dump files for [start, end), refusing missing partitions."""
    start, end = _utc(start), _utc(end)
    if start >= end:
        raise ValueError("start must precede end")
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", snapshot):
        raise ValueError("invalid snapshot")
    if wiki not in {"enwiki", "viwiki"}:
        raise ValueError("unsupported wiki partitioning")
    found = set(names)
    required = []
    if wiki == "viwiki":
        for year in range(start.year, end.year + 1):
            if datetime(year, 1, 1, tzinfo=timezone.utc) < end:
                required.append(f"{snapshot}.{wiki}.{year:04d}.tsv.bz2")
    else:
        year, month = start.year, start.month
        while datetime(year, month, 1, tzinfo=timezone.utc) < end:
            required.append(f"{snapshot}.{wiki}.{year:04d}-{month:02d}.tsv.bz2")
            if month == 12:
                year, month = year + 1, 1
            else:
                month += 1
    missing = [name for name in required if name not in found]
    if missing:
        raise ValueError("missing dump partitions: " + ", ".join(missing))
    return required
