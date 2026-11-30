"""Synthetic frozen snapshots are distinct from the live continuity API."""

import asyncio
import hashlib
import json
import sqlite3
import threading
import time

import httpx
import pytest

from api.tests.test_continuity import END, NOW, START, TX, client, revision
from ingestion.collector.app.history_continuity import ContinuityStore

ROUTES = ("frozen-continuity", "frozen-continuous-revisions")


@pytest.fixture
def snapshot(tmp_path):
    path = tmp_path / "snapshot.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("enwiki", START, TX, [revision(1, "2026-10-31T23:30:00Z")])
        store.observe("enwiki", [revision(2, "2026-11-01T00:00:30Z")], "sse")
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA journal_mode=DELETE")
    return path


def selection(path):
    with sqlite3.connect(path) as db:
        scope, tx, generation = db.execute("SELECT scope_start,tx,generation FROM state WHERE wiki='enwiki'").fetchone()
        fences = db.execute("SELECT COUNT(*) FROM reconciliation_fences WHERE wiki='enwiki'").fetchone()[0]
        conflicts = db.execute("SELECT COUNT(*) FROM conflicts WHERE wiki='enwiki'").fetchone()[0]
    receipt = {"format": 1, "wiki": "enwiki", "scope_start": scope, "tx": tx, "generation": generation,
               "fence_count": fences, "conflict_count": conflicts, "capture_lower": END,
               "capture_upper": "2026-11-01T00:03:01Z", "snapshot_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
               "snapshot_bytes": path.stat().st_size}
    encoded = json.dumps(receipt, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return {"enwiki": {"path": str(path), "receipt": receipt, "receipt_sha256": hashlib.sha256(encoded).hexdigest()}}


def set_selection(monkeypatch, config):
    encoded = json.dumps(config, sort_keys=True, separators=(",", ":"))
    monkeypatch.setenv("HISTORY_FROZEN_SNAPSHOTS", encoded)
    monkeypatch.setenv("HISTORY_FROZEN_SNAPSHOTS_SHA256", hashlib.sha256(encoded.encode()).hexdigest())


def refresh_receipt_digest(config):
    value = config["enwiki"]
    encoded = json.dumps(value["receipt"], sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    value["receipt_sha256"] = hashlib.sha256(encoded).hexdigest()


def request(connection, route, **params):
    return connection.get(f"/api/v2/history/{route}", params={
        "wiki": "enwiki", "start": START, "end": END, **params,
    })


@pytest.mark.parametrize("route", ROUTES)
def test_frozen_response_uses_capture_cutoff_and_is_explicitly_not_live(monkeypatch, settings, snapshot, route):
    set_selection(monkeypatch, selection(snapshot))
    with client(monkeypatch, settings, None) as connection:
        response = request(connection, route)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["source_mode"] == "frozen" and body["is_live"] is False
    assert "as_of" not in body and "lag_seconds" not in body
    assert body["snapshot_cutoff"] == END and body["cutoff_semantics"] == "event_time_upper_bound"
    assert body["snapshot_backfill_lag_seconds"] == 160
    assert body["server_now"] == NOW.isoformat().replace("+00:00", "Z")
    assert body["capture_start"] == END and body["capture_end"] == "2026-11-01T00:03:01Z"
    assert body["tx"] == TX and body["revision_count"] == 2
    assert body["snapshot_age_seconds_min"] == 59 and body["snapshot_age_seconds_max"] == 60


@pytest.mark.parametrize("route", ROUTES)
def test_missing_metadata_and_hash_mismatch_fail_closed(monkeypatch, settings, snapshot, route):
    monkeypatch.delenv("HISTORY_FROZEN_SNAPSHOTS", raising=False)
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, route).status_code == 503
    config = selection(snapshot)
    config["enwiki"]["receipt"]["snapshot_sha256"] = "0" * 64
    set_selection(monkeypatch, config)
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, route).status_code == 503


def test_frozen_range_cannot_extend_beyond_cutoff(monkeypatch, settings, snapshot):
    set_selection(monkeypatch, selection(snapshot))
    with client(monkeypatch, settings, None) as connection:
        response = request(connection, "frozen-continuity", end="2026-11-01T00:03:01Z")
    assert response.status_code == 422


@pytest.mark.parametrize("params", [
    {"wiki": "enwiki", "start": START, "end": "2026-11-01T00:03:01Z"},
    {"wiki": "enwiki", "start": "2026-10-31T22:00:00Z", "end": END},
    {"wiki": "enwiki", "start": START, "end": END, "unexpected": "x"},
    {"wiki": "enwiki", "start": "2026-11-01T00:00:00", "end": END},
])
def test_invalid_frozen_query_is_rejected_before_hash_or_slot(monkeypatch, settings, snapshot, params):
    from api.app.frozen_continuity import FrozenMetadata

    set_selection(monkeypatch, selection(snapshot))
    monkeypatch.setattr(FrozenMetadata, "verify_file", lambda _: pytest.fail("invalid request hashed snapshot"))
    with client(monkeypatch, settings, None) as connection:
        response = connection.get("/api/v2/history/frozen-continuity", params=params)
        assert response.status_code == 422


@pytest.mark.parametrize("condition", ["fence", "conflict"])
def test_frozen_fence_or_conflict_never_returns_full(monkeypatch, settings, snapshot, condition):
    with sqlite3.connect(snapshot) as db:
        if condition == "fence":
            db.execute("INSERT INTO reconciliation_fences VALUES ('enwiki',1,1,2)")
        else:
            db.execute("INSERT INTO conflicts VALUES ('enwiki',1,1,2)")
    set_selection(monkeypatch, selection(snapshot))
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, "frozen-continuity").status_code == 503


@pytest.mark.parametrize("condition", ["fence", "conflict"])
def test_frozen_snapshot_checks_database_even_if_receipt_claims_no_fence(monkeypatch, settings, snapshot, condition):
    with sqlite3.connect(snapshot) as db:
        if condition == "fence":
            db.execute("INSERT INTO reconciliation_fences VALUES ('enwiki',1,1,2)")
        else:
            db.execute("INSERT INTO conflicts VALUES ('enwiki',1,1,2)")
    config = selection(snapshot)
    config["enwiki"]["receipt"][condition + "_count"] = 0
    refresh_receipt_digest(config)
    set_selection(monkeypatch, config)
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, "frozen-continuity").status_code == 503


def test_frozen_clock_invalid_fails_closed(monkeypatch, settings, snapshot):
    config = selection(snapshot)
    config["enwiki"]["receipt"]["capture_upper"] = "2026-11-01T00:05:00Z"
    refresh_receipt_digest(config)
    set_selection(monkeypatch, config)
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, "frozen-continuity").status_code == 503


def test_unexpected_wal_fails_closed(monkeypatch, settings, snapshot):
    set_selection(monkeypatch, selection(snapshot))
    snapshot.with_name(snapshot.name + "-wal").write_bytes(b"")
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, "frozen-continuity").status_code == 503


@pytest.mark.parametrize("field,delta", [("scope_start", -1), ("tx", 1), ("generation", 1)])
def test_trusted_receipt_must_match_snapshot_state(monkeypatch, settings, snapshot, field, delta):
    config = selection(snapshot)
    config["enwiki"]["receipt"][field] += delta
    refresh_receipt_digest(config)
    set_selection(monkeypatch, config)
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, "frozen-continuity").status_code == 503


def test_mismatched_selection_digest_is_rejected(monkeypatch, settings, snapshot):
    set_selection(monkeypatch, selection(snapshot))
    monkeypatch.setenv("HISTORY_FROZEN_SNAPSHOTS_SHA256", "0" * 64)
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, "frozen-continuity").status_code == 503


def test_invalid_wiki_is_a_query_error_not_missing_snapshot(monkeypatch, settings, snapshot):
    set_selection(monkeypatch, selection(snapshot))
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, "frozen-continuity", wiki="dewiki").status_code == 422


def test_snapshot_change_during_query_fails_closed(monkeypatch, settings, snapshot):
    from api.app.frozen_continuity import FrozenMetadata

    set_selection(monkeypatch, selection(snapshot))
    original = FrozenMetadata.verify_file
    calls = []

    def mutate(metadata):
        identity = original(metadata)
        calls.append(1)
        if len(calls) == 1:
            with snapshot.open("ab") as stream:
                stream.write(b"changed")
        return identity

    monkeypatch.setattr(FrozenMetadata, "verify_file", mutate)
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, "frozen-continuity").status_code == 503


def test_v1_keeps_live_server_as_of_even_when_frozen_is_configured(monkeypatch, settings, snapshot):
    set_selection(monkeypatch, selection(snapshot))
    with client(monkeypatch, settings, json.dumps({"enwiki": str(snapshot)})) as connection:
        response = connection.get("/api/v1/history/continuity", params={"wiki": "enwiki", "start": START, "end": END})
    assert response.status_code == 200
    assert response.json()["as_of"] == NOW.isoformat().replace("+00:00", "Z")
    assert "source_mode" not in response.json()


def test_frozen_routes_share_one_nonblocking_slot_without_blocking_v1(monkeypatch, settings, snapshot):
    from api.app.frozen_continuity import FrozenMetadata

    set_selection(monkeypatch, selection(snapshot))
    original, entered, release = FrozenMetadata.verify_file, threading.Event(), threading.Event()
    results = []
    def blocked(metadata):
        entered.set()
        assert release.wait(10)
        return original(metadata)

    monkeypatch.setattr(FrozenMetadata, "verify_file", blocked)
    with (client(monkeypatch, settings, json.dumps({"enwiki": str(snapshot)})) as connection,
          client(monkeypatch, settings, json.dumps({"enwiki": str(snapshot)})) as other):
        thread = threading.Thread(target=lambda: results.append(request(connection, "frozen-continuity")))
        thread.start()
        try:
            assert entered.wait(5)
            started = time.monotonic()
            invalid = request(other, "frozen-continuity", end="2026-11-01T00:03:01Z")
            assert invalid.status_code == 422
            busy = request(other, "frozen-continuous-revisions")
            assert busy.status_code == 503 and time.monotonic() - started < 2
            assert busy.json()["detail"]["code"] == "CAPACITY_EXCEEDED"
            live = other.get("/api/v1/history/continuity", params={"wiki": "enwiki", "start": START, "end": END})
            assert live.status_code == 200
        finally:
            release.set()
            thread.join(10)
        assert not thread.is_alive() and results[0].status_code == 200
        assert request(connection, "frozen-continuity").status_code == 200


def test_frozen_slot_released_after_exception(monkeypatch, settings, snapshot):
    from api.app.frozen_continuity import FrozenMetadata

    set_selection(monkeypatch, selection(snapshot))
    original, calls = FrozenMetadata.verify_file, []
    def fail_once(metadata):
        calls.append(1)
        if len(calls) == 1:
            raise ValueError("synthetic failure")
        return original(metadata)

    monkeypatch.setattr(FrozenMetadata, "verify_file", fail_once)
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, "frozen-continuity").status_code == 503
        assert request(connection, "frozen-continuity").status_code == 200


def test_frozen_invalid_slot_config_is_fail_closed(monkeypatch, settings, snapshot):
    set_selection(monkeypatch, selection(snapshot))
    monkeypatch.setenv("HISTORY_FROZEN_MAX_CONCURRENCY", "2")
    with client(monkeypatch, settings, None) as connection:
        assert request(connection, "frozen-continuity").status_code == 503


def test_cancelled_client_does_not_release_slot_until_worker_finishes(monkeypatch, settings, snapshot):
    from api.app.frozen_continuity import FrozenMetadata

    set_selection(monkeypatch, selection(snapshot))
    original, entered, release = FrozenMetadata.verify_file, threading.Event(), threading.Event()

    def blocked(metadata):
        entered.set()
        assert release.wait(10)
        return original(metadata)

    monkeypatch.setattr(FrozenMetadata, "verify_file", blocked)
    with client(monkeypatch, settings, json.dumps({"enwiki": str(snapshot)})) as server:
        async def scenario():
            transport = httpx.ASGITransport(app=server.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://synthetic") as connection:
                params = {"wiki": "enwiki", "start": START, "end": END}
                first = asyncio.create_task(connection.get("/api/v2/history/frozen-continuity", params=params))
                try:
                    assert await asyncio.to_thread(entered.wait, 5)
                    first.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await first
                    busy = await connection.get("/api/v2/history/frozen-continuity", params=params)
                    assert busy.status_code == 503 and busy.json()["detail"]["code"] == "CAPACITY_EXCEEDED"
                    live = await connection.get("/api/v1/history/continuity", params=params)
                    assert live.status_code == 200
                finally:
                    release.set()
                for _ in range(100):
                    response = await connection.get("/api/v2/history/frozen-continuity", params=params)
                    if response.status_code == 200:
                        break
                    await asyncio.sleep(0.05)
                assert response.status_code == 200

        asyncio.run(scenario())
