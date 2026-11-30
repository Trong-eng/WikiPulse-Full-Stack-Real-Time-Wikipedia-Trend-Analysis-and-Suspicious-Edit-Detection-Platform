"""Collect both wikis with one serial Wikimedia API request queue."""

import argparse
import sqlite3
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path

import requests

from ingestion.collector.app.history_bridge import (
    Bridge,
    BridgeError,
    acquire_api_lock,
    retry_delay,
    retryable_lock,
)
from ingestion.collector.app.history_inventory import _utc


def run_serial(bridges, sleep=time.sleep):
    failures = {bridge.wiki: 0 for bridge in bridges}
    pages = 0
    while True:
        remaining = [bridge for bridge in bridges if not bridge.complete]
        if not remaining:
            return
        for bridge in remaining:
            try:
                bridge.step()
            except (BridgeError, requests.RequestException, ValueError, sqlite3.OperationalError) as exc:
                if isinstance(exc, sqlite3.OperationalError) and not retryable_lock(exc):
                    raise
                failures[bridge.wiki] += 1
                if failures[bridge.wiki] >= 5:
                    raise SystemExit("source repeatedly failed; checkpoints preserved")
                delay = retry_delay(exc)
                print(f"source error; checkpoint preserved; retrying after {delay}s", flush=True)
                sleep(delay)
                continue
            failures[bridge.wiki] = 0
            pages += 1
            if pages % 10 == 0 or bridge.complete:
                count, missing = bridge.counts()
                print(f"{bridge.wiki} revisions={count} missing_id={missing} "
                      f"complete={bridge.complete}", flush=True)
            if any(not item.complete for item in bridges):
                sleep(6)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--en-db", type=Path, required=True)
    parser.add_argument("--vi-db", type=Path, required=True)
    args = parser.parse_args()
    start = datetime.fromisoformat(args.start.replace("Z", "+00:00"))
    end = datetime.fromisoformat(args.end.replace("Z", "+00:00"))
    if (datetime.now(timezone.utc) - _utc(start)).total_seconds() >= 29 * 86400:
        parser.error("start is too close to or outside the RecentChanges retention limit")
    if args.en_db.resolve().parent != args.vi_db.resolve().parent:
        parser.error("bridge databases must share a directory for the global API lock")
    with ExitStack() as stack:
        stack.enter_context(acquire_api_lock(args.en_db.resolve().parent / ".wikipulse-wikimedia-api"))
        session = stack.enter_context(requests.Session())
        en = stack.enter_context(Bridge(args.en_db, "enwiki", start, end, session))
        vi = stack.enter_context(Bridge(args.vi_db, "viwiki", start, end, session))
        run_serial([en, vi])


if __name__ == "__main__":
    main()
