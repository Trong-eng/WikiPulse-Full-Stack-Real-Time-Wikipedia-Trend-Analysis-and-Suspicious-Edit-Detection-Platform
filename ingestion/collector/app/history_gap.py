"""Derive unverified candidate gap windows from sanitized collector counters."""

import argparse
import json
import sys
from datetime import datetime, timedelta

from ingestion.collector.app.history_inventory import _utc


def derive_windows(samples, padding):
    if not isinstance(padding, timedelta) or padding < timedelta(0):
        raise ValueError("padding must be non-negative")
    windows, previous, sample_count = [], None, 0
    for sample in samples:
        sample_count += 1
        observed = _utc(sample["observed_at"])
        current = (sample["reconnects"], sample["published"])
        if any(isinstance(x, bool) or not isinstance(x, int) or x < 0 for x in current):
            raise ValueError("counters must be non-negative integers")
        if previous is not None:
            prev_time, prev_counters = previous
            if observed <= prev_time:
                raise ValueError("samples must be strictly ordered")
            reset = current[0] < prev_counters[0] or current[1] < prev_counters[1]
            if reset or current[0] > prev_counters[0]:
                windows.append({"start": prev_time - padding, "end": observed + padding,
                                "kind": "restart" if reset else "reconnect",
                                "coverage": "unverified"})
        previous = observed, current
    if sample_count < 2:
        raise ValueError("at least two samples required")
    return windows


def parse_samples(lines):
    samples = []
    for line in lines:
        try:
            record = json.loads(line)
        except (ValueError, TypeError):
            continue
        if not isinstance(record, dict) or record.get("service") != "collector":
            continue
        message = record.get("message")
        if not isinstance(message, str) or not message.startswith("counters "):
            continue
        try:
            counters = json.loads(message[len("counters "):])
            samples.append({"observed_at": datetime.fromisoformat(record["timestamp"].replace("Z", "+00:00")),
                            "reconnects": counters["reconnects"], "published": counters["published"]})
        except (ValueError, TypeError, AttributeError, KeyError) as exc:
            raise ValueError("invalid counter record") from exc
    return samples


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--padding-seconds", type=int, default=120)
    args = parser.parse_args()
    samples = parse_samples(sys.stdin)
    windows = derive_windows(samples, timedelta(seconds=args.padding_seconds))
    for window in windows:
        window["start"] = window["start"].isoformat().replace("+00:00", "Z")
        window["end"] = window["end"].isoformat().replace("+00:00", "Z")
        print(json.dumps(window, sort_keys=True))


if __name__ == "__main__":
    main()
