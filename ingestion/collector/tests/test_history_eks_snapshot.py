"""Snapshots are independent, consistent and never grant cutover permission."""

import hashlib
import json
import sqlite3
import threading
import time
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_eks_snapshot import (
    snapshot_canonical,
    validate_capture_receipt,
)


def test_snapshot_report_binds_capture_interval_and_hash(tmp_path):
    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        report = snapshot_canonical(source, output, wiki="viwiki")
    lower = datetime.fromisoformat(report["capture_lower"])
    upper = datetime.fromisoformat(report["capture_upper"])
    assert lower.tzinfo is not None and upper.tzinfo is not None
    assert report["tx"] <= lower.timestamp() <= upper.timestamp()
    assert report["sha256"] == hashlib.sha256(output.read_bytes()).hexdigest()
    receipt = report["capture_receipt"]
    encoded = json.dumps(receipt, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    assert hashlib.sha256(encoded).hexdigest() == report["capture_receipt_sha256"]
    assert receipt["snapshot_sha256"] == report["sha256"]
    assert receipt["capture_lower"] == report["capture_lower"]
    validate_capture_receipt(receipt, expected_sha256=report["capture_receipt_sha256"],
                             expected_wiki="viwiki", expected_snapshot_sha256=report["sha256"])
    receipt["capture_lower"] = "2026-01-01T00:00:00+00:00"
    with pytest.raises(ValueError):
        validate_capture_receipt(receipt, expected_sha256=report["capture_receipt_sha256"],
                                 expected_wiki="viwiki", expected_snapshot_sha256=report["sha256"])


def test_snapshot_rejects_clock_rollback_during_capture(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        instants = iter((datetime(2026, 11, 29, 3, 0, 1, tzinfo=timezone.utc),
                         datetime(2026, 11, 29, 3, 0, 0, tzinfo=timezone.utc)))
        monkeypatch.setattr(history_eks_snapshot, "_utcnow", lambda: next(instants))
        with pytest.raises(ValueError, match="clock"):
            snapshot_canonical(source, output, wiki="viwiki")
    assert not output.exists()


@pytest.mark.parametrize("mutation", ["bounds", "future_tx", "naive", "invalid_count", "wrong_snapshot", "extra"])
def test_capture_receipt_rejects_invalid_semantics_even_with_matching_digest(tmp_path, mutation):
    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        report = snapshot_canonical(source, output, wiki="viwiki")
    receipt = dict(report["capture_receipt"])
    if mutation == "bounds":
        receipt["capture_upper"] = "2026-01-01T00:00:00+00:00"
    elif mutation == "future_tx":
        receipt["tx"] = datetime.fromisoformat(receipt["capture_lower"]).timestamp() + 1
    elif mutation == "naive":
        receipt["capture_lower"] = "2026-11-29T03:00:00"
    elif mutation == "invalid_count":
        receipt["fence_count"] = -1
    elif mutation == "wrong_snapshot":
        receipt["snapshot_sha256"] = "0" * 64
    else:
        receipt["extra"] = True
    encoded = json.dumps(receipt, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    digest = hashlib.sha256(encoded).hexdigest()
    with pytest.raises(ValueError):
        validate_capture_receipt(receipt, expected_sha256=digest, expected_wiki="viwiki",
                                 expected_snapshot_sha256=report["sha256"])


@pytest.mark.parametrize("seconds", [(1, 2, 1), (1, 2, 3, 2)])
def test_snapshot_rejects_clock_rollback_after_pinning(tmp_path, monkeypatch, seconds):
    from ingestion.collector.app import history_eks_snapshot

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        instants = iter(datetime(2026, 11, 29, 3, 0, n, tzinfo=timezone.utc) for n in seconds)
        monkeypatch.setattr(history_eks_snapshot, "_utcnow", lambda: next(instants))
        with pytest.raises(ValueError, match="clock"):
            snapshot_canonical(source, output, wiki="viwiki")
    assert not output.exists()


def test_snapshot_rejects_frontier_after_capture_lower(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        monkeypatch.setattr(history_eks_snapshot, "_utcnow",
                            lambda: datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc))
        with pytest.raises(ValueError, match="capture"):
            snapshot_canonical(source, output, wiki="viwiki")
    assert not output.exists()


def test_fence_retry_reports_only_successful_capture_bounds(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    stamps = [datetime(2026, 11, 29, 3, 0, n, tzinfo=timezone.utc) for n in range(4)]
    stamps += [datetime(2026, 11, 29, 3, 0, 4, tzinfo=timezone.utc)] * 2
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        store.begin_reconciliation("viwiki", frontier="2026-01-02T00:00:00Z",
                                   query_start="2026-01-01T23:55:00Z", query_end="2026-01-02T00:05:00Z")
        instants = iter(stamps)
        monkeypatch.setattr(history_eks_snapshot, "_utcnow", lambda: next(instants))
        def clear(_delay):
            with sqlite3.connect(source) as db:
                db.execute("DELETE FROM reconciliation_fences WHERE wiki='viwiki'")
                db.commit()
        monkeypatch.setattr(history_eks_snapshot, "time", SimpleNamespace(monotonic=time.monotonic, sleep=clear))
        report = snapshot_canonical(source, output, wiki="viwiki", require_unfenced=True,
                                    wait_unfenced_seconds=2)
    assert report["capture_lower"] == stamps[2].isoformat()
    assert report["capture_upper"] == stamps[3].isoformat()


def test_snapshot_rejects_clock_rollback_between_fence_retries(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        store.begin_reconciliation("viwiki", frontier="2026-01-02T00:00:00Z",
                                   query_start="2026-01-01T23:55:00Z", query_end="2026-01-02T00:05:00Z")
        instants = iter((datetime(2026, 11, 29, 3, 0, 2, tzinfo=timezone.utc),
                         datetime(2026, 11, 29, 3, 0, 3, tzinfo=timezone.utc),
                         datetime(2026, 11, 29, 3, 0, 1, tzinfo=timezone.utc)))
        monkeypatch.setattr(history_eks_snapshot, "_utcnow", lambda: next(instants))
        monkeypatch.setattr(history_eks_snapshot, "time", SimpleNamespace(monotonic=time.monotonic, sleep=lambda _: None))
        with pytest.raises(ValueError, match="clock"):
            snapshot_canonical(source, output, wiki="viwiki", require_unfenced=True, wait_unfenced_seconds=2)
    assert not output.exists()


def test_online_backup_includes_wal_and_preserves_fence(tmp_path):
    source = tmp_path / "live.sqlite"
    output = tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("enwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        store.begin_reconciliation("enwiki", frontier="2026-01-02T00:00:00Z",
                                   query_start="2026-01-01T23:55:00Z", query_end="2026-01-02T00:05:00Z")
        report = snapshot_canonical(source, output, wiki="enwiki")
        with sqlite3.connect(output) as db:
            assert db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
            assert db.execute("SELECT wiki FROM state").fetchone() == ("enwiki",)
            assert db.execute("PRAGMA journal_mode").fetchone() == ("delete",)
        assert report["fence_count"] == 1
        assert report["cutover_proven"] is False
        assert report["sha256"] == hashlib.sha256(output.read_bytes()).hexdigest()
        assert source.with_name(source.name + "-wal").exists()
    assert not list(tmp_path.glob(".continuity-snapshot-*.sqlite-wal"))
    assert not list(tmp_path.glob(".continuity-snapshot-*.sqlite-shm"))


def test_snapshot_rejects_wrong_wiki_without_creating_final_file(tmp_path):
    source = tmp_path / "live.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        with pytest.raises(ValueError):
            snapshot_canonical(source, tmp_path / "out.sqlite", wiki="enwiki")
    assert not (tmp_path / "out.sqlite").exists()


def test_snapshot_never_overwrites_existing_file(tmp_path):
    source = tmp_path / "live.sqlite"
    output = tmp_path / "out.sqlite"
    output.write_bytes(b"existing")
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        with pytest.raises(FileExistsError):
            snapshot_canonical(source, output, wiki="viwiki")
    assert output.read_bytes() == b"existing"


@pytest.mark.parametrize("linked_source", [True, False])
def test_snapshot_rejects_source_and_dangling_output_symlinks(tmp_path, linked_source):
    source = tmp_path / "live.sqlite"
    output = tmp_path / "out.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        link = tmp_path / "link.sqlite"
        try:
            link.symlink_to(source if linked_source else tmp_path / "missing.sqlite")
        except (OSError, NotImplementedError):
            pytest.skip("symlinks are not available")
        with pytest.raises(ValueError, match="symlink"):
            snapshot_canonical(link if linked_source else source, output if linked_source else link,
                               wiki="viwiki")
        assert not output.exists()
        assert not (tmp_path / "missing.sqlite").exists()


def test_backup_times_out_without_publishing_partial_snapshot(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        ticks = iter((0.0, 10.0))
        monkeypatch.setattr(history_eks_snapshot, "time", SimpleNamespace(monotonic=lambda: next(ticks)))
        with pytest.raises(TimeoutError):
            snapshot_canonical(source, output, wiki="viwiki", timeout_seconds=1)
    assert not output.exists()
    assert not list(tmp_path.glob(".continuity-snapshot-*"))


def test_backup_stops_before_publishing_when_wal_growth_exceeds_limit(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        sizes = iter((100, 1200))
        monkeypatch.setattr(history_eks_snapshot, "_wal_size", lambda _path: next(sizes))
        with pytest.raises(ValueError, match="WAL growth"):
            snapshot_canonical(source, output, wiki="viwiki", max_wal_growth_bytes=1000)
    assert not output.exists()
    assert not list(tmp_path.glob(".continuity-snapshot-*"))


def test_backup_finishes_while_wal_writer_continues(tmp_path):
    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    started, stop = threading.Event(), threading.Event()
    errors = []
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        def writer():
            try:
                with sqlite3.connect(source, timeout=5) as db:
                    started.set()
                    i = 1
                    while not stop.is_set():
                        db.execute("INSERT INTO revisions VALUES ('viwiki',?,?,NULL,4)", (i, 1767225600.0))
                        db.commit()
                        i += 1
            except Exception as error:
                errors.append(error)

        thread = threading.Thread(target=writer)
        thread.start()
        try:
            assert started.wait(5)
            result = snapshot_canonical(source, output, wiki="viwiki", timeout_seconds=5)
            assert result["cutover_proven"] is False
        finally:
            stop.set()
            thread.join(5)
        assert not thread.is_alive() and not errors


def test_writer_commits_during_pinned_backup_without_entering_snapshot(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    copy_started, committed = threading.Event(), threading.Event()
    errors, calls = [], []
    original = history_eks_snapshot._wal_size
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])

        def writer():
            try:
                assert copy_started.wait(5)
                with sqlite3.connect(source, timeout=5) as db:
                    db.execute("INSERT INTO revisions VALUES ('viwiki',1,1767225600,NULL,4)")
                    db.commit()
                committed.set()
            except Exception as error:
                errors.append(error)

        def check_wal(path):
            calls.append(1)
            if len(calls) == 2:
                copy_started.set()
                assert committed.wait(5)
            return original(path)

        monkeypatch.setattr(history_eks_snapshot, "_wal_size", check_wal)
        thread = threading.Thread(target=writer)
        thread.start()
        try:
            snapshot_canonical(source, output, wiki="viwiki", timeout_seconds=10)
        finally:
            copy_started.set()
            thread.join(5)
        assert committed.is_set() and not thread.is_alive() and not errors
        assert store.db.execute("SELECT count(*) FROM revisions").fetchone() == (1,)
        with sqlite3.connect(output) as snapshot:
            assert snapshot.execute("SELECT count(*) FROM revisions").fetchone() == (0,)


@pytest.mark.parametrize("condition", ["fence", "conflict"])
def test_optional_unfenced_snapshot_rejects_before_copy(tmp_path, condition):
    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        if condition == "fence":
            store.begin_reconciliation("viwiki", frontier="2026-01-02T00:00:00Z",
                                       query_start="2026-01-01T23:55:00Z", query_end="2026-01-02T00:05:00Z")
        else:
            store.db.execute("INSERT INTO conflicts VALUES ('viwiki',1,1767225600,1767225660)")
            store.db.commit()
        with pytest.raises(ValueError, match="fence or conflict"):
            snapshot_canonical(source, output, wiki="viwiki", require_unfenced=True)
    assert not output.exists()
    assert not list(tmp_path.glob(".continuity-snapshot-*"))


def test_optional_unfenced_snapshot_keeps_pinned_view_if_fence_appears_during_copy(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    copy_started, committed = threading.Event(), threading.Event()
    errors, calls = [], []
    original = history_eks_snapshot._wal_size
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])

        def writer():
            try:
                assert copy_started.wait(5)
                with sqlite3.connect(source, timeout=5) as db:
                    db.execute("INSERT INTO reconciliation_fences VALUES ('viwiki',1767312000,1767311700,1767312300)")
                    db.commit()
                committed.set()
            except Exception as error:
                errors.append(error)

        def check_wal(path):
            calls.append(1)
            if len(calls) == 2:
                copy_started.set()
                assert committed.wait(5)
            return original(path)

        monkeypatch.setattr(history_eks_snapshot, "_wal_size", check_wal)
        thread = threading.Thread(target=writer)
        thread.start()
        try:
            report = snapshot_canonical(source, output, wiki="viwiki", require_unfenced=True,
                                        wait_unfenced_seconds=2)
        finally:
            copy_started.set()
            thread.join(5)
        assert committed.is_set() and not thread.is_alive() and not errors
        assert report["fence_count"] == 0 and report["cutover_proven"] is False
        assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
        with sqlite3.connect(output) as snapshot:
            assert snapshot.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (0,)


def test_wait_for_unfenced_snapshot_does_not_block_writer(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    polling, errors = threading.Event(), []
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        store.begin_reconciliation("viwiki", frontier="2026-01-02T00:00:00Z",
                                   query_start="2026-01-01T23:55:00Z", query_end="2026-01-02T00:05:00Z")

        def writer():
            try:
                assert polling.wait(5)
                with sqlite3.connect(source, timeout=2) as db:
                    for _ in range(50):
                        db.execute("UPDATE state SET generation=generation+1 WHERE wiki='viwiki'")
                        db.commit()
                    db.execute("DELETE FROM reconciliation_fences WHERE wiki='viwiki'")
                    db.commit()
            except Exception as error:
                errors.append(error)

        thread = threading.Thread(target=writer)
        def pause(delay):
            polling.set()
            time.sleep(delay)

        monkeypatch.setattr(history_eks_snapshot, "time", SimpleNamespace(monotonic=time.monotonic, sleep=pause))
        thread.start()
        try:
            result = snapshot_canonical(source, output, wiki="viwiki", require_unfenced=True,
                                        wait_unfenced_seconds=3)
        finally:
            polling.set()
            thread.join(5)
        assert not thread.is_alive() and not errors
        assert result["fence_count"] == 0 and result["generation"] >= 51
        assert result["cutover_proven"] is False


def test_wait_for_unfenced_snapshot_times_out_and_keeps_fence(tmp_path):
    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        store.begin_reconciliation("viwiki", frontier="2026-01-02T00:00:00Z",
                                   query_start="2026-01-01T23:55:00Z", query_end="2026-01-02T00:05:00Z")
        start = time.monotonic()
        with pytest.raises(TimeoutError, match="unfenced"):
            snapshot_canonical(source, output, wiki="viwiki", require_unfenced=True,
                               wait_unfenced_seconds=0.2)
        assert time.monotonic() - start < 3
        assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
    assert not output.exists()
    assert not list(tmp_path.glob(".continuity-snapshot-*"))


def test_wait_does_not_retry_unresolved_conflict(tmp_path):
    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        store.db.execute("INSERT INTO conflicts VALUES ('viwiki',1,1767225600,1767225660)")
        store.db.commit()
        with pytest.raises(ValueError, match="conflict"):
            snapshot_canonical(source, output, wiki="viwiki", require_unfenced=True,
                               wait_unfenced_seconds=1)
    assert not output.exists()


def test_wait_requires_unfenced_mode(tmp_path):
    with pytest.raises(ValueError, match="unfenced wait"):
        snapshot_canonical(tmp_path / "source", tmp_path / "snapshot", wiki="enwiki",
                           wait_unfenced_seconds=1)


def test_wait_deadline_is_checked_even_when_first_fence_read_is_slow(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        ticks = iter((0.0, 2.0))
        monkeypatch.setattr(history_eks_snapshot, "time", SimpleNamespace(monotonic=lambda: next(ticks)))
        with pytest.raises(TimeoutError, match="unfenced"):
            snapshot_canonical(source, output, wiki="viwiki", require_unfenced=True,
                               wait_unfenced_seconds=1)
    assert not output.exists()
