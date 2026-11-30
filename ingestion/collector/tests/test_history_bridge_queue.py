import sqlite3

import pytest

from ingestion.collector.app.history_bridge import BridgeError
from ingestion.collector.app.history_bridge_queue import retry_delay, run_serial


def test_bridges_are_processed_one_at_a_time_with_global_delay():
    calls, sleeps = [], []

    class Stub:
        def __init__(self, wiki, pages):
            self.wiki, self.pages = wiki, pages

        @property
        def complete(self):
            return self.pages == 0

        def step(self):
            calls.append(self.wiki)
            self.pages -= 1

        def counts(self):
            return 0, 0

    run_serial([Stub("enwiki", 2), Stub("viwiki", 1)], sleep=sleeps.append)
    assert calls == ["enwiki", "viwiki", "enwiki"]
    assert sleeps == [6, 6]


def test_failures_are_counted_per_wiki():
    class Stub:
        def __init__(self, wiki, fail):
            self.wiki, self.fail, self.calls = wiki, fail, 0

        @property
        def complete(self):
            return self.calls >= 7 and not self.fail

        def step(self):
            self.calls += 1
            if self.fail:
                raise BridgeError("failed")

        def counts(self):
            return 0, 0

    broken, good = Stub("enwiki", True), Stub("viwiki", False)
    with pytest.raises(SystemExit):
        run_serial([broken, good], sleep=lambda _: None)
    assert broken.calls == 5
    assert good.calls == 4


def test_retry_delay_honors_source_retry_after():
    assert retry_delay(BridgeError("slow", retry_after=120)) == 120
    assert retry_delay(BridgeError("slow", retry_after=5)) == 30


def test_transient_sqlite_lock_retries_without_losing_checkpoint():
    class Stub:
        wiki = "enwiki"
        calls = 0

        @property
        def complete(self):
            return self.calls >= 2

        def step(self):
            self.calls += 1
            if self.calls == 1:
                raise sqlite3.OperationalError("database is locked")

        def counts(self):
            return 1, 0

    bridge, sleeps = Stub(), []
    run_serial([bridge], sleep=sleeps.append)
    assert bridge.calls == 2
    assert sleeps == [30]
