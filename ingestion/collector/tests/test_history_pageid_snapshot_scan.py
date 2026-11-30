"""Read only bounded batches from synthetic canonical snapshots."""
import hashlib

import pytest

from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_eks_snapshot import snapshot_canonical
from ingestion.collector.app.history_pageid_lookup import LookupQueue
from ingestion.collector.app.history_pageid_snapshot_queue import SnapshotQueueCheckpoint
from ingestion.collector.app.history_pageid_snapshot_scan import ScanError, SnapshotScan


@pytest.fixture
def source(tmp_path):
    path, snapshot = tmp_path / "canonical.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(path) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        store.db.executemany("INSERT INTO revisions VALUES ('viwiki',?,?,?,1)", [
            (101, 1767225600.0, 9), (102, 1767225600.0, None),
            (103, 1767225600.0, None), (104, 1767225600.0, 10)])
        store.db.commit()
        report = snapshot_canonical(path, snapshot, wiki="viwiki")
    return snapshot, report


def scanner(source, wiki="viwiki"):
    snapshot, report = source
    return SnapshotScan(snapshot, wiki=wiki, receipt=report["capture_receipt"],
                        receipt_sha256=report["capture_receipt_sha256"], snapshot_sha256=report["sha256"])


def test_scan_is_bounded_keyset_and_snapshot_unchanged(source):
    snapshot, _ = source
    before = hashlib.sha256(snapshot.read_bytes()).digest()
    with scanner(source) as scan:
        first = scan.batch(after=0, limit=2)
        assert first == {"scanned": 2, "missing": 1, "ids": [102], "after": 102, "end": False,
                         "coverage_proven": False}
        second = scan.batch(after=first["after"], limit=2)
        assert second == {"scanned": 2, "missing": 1, "ids": [103], "after": 104, "end": False,
                          "coverage_proven": False}
        assert scan.batch(after=104, limit=2) == {"scanned": 0, "missing": 0, "ids": [], "after": 104,
                                                  "end": True, "coverage_proven": False}
    assert hashlib.sha256(snapshot.read_bytes()).digest() == before


def test_identity_hash_and_sidecar_fail_closed(source):
    snapshot, report = source
    with pytest.raises(ScanError):
        scanner(source, wiki="enwiki")
    with pytest.raises(ScanError):
        SnapshotScan(snapshot, wiki="viwiki", receipt=report["capture_receipt"],
                     receipt_sha256=report["capture_receipt_sha256"], snapshot_sha256="a" * 64)
    sidecar = snapshot.with_name(snapshot.name + "-wal")
    sidecar.write_bytes(b"")
    with pytest.raises(ScanError):
        scanner(source)


def test_changes_after_open_are_not_used(source):
    snapshot, _ = source
    with scanner(source) as scan:
        assert scan.batch(limit=1)["scanned"] == 1
        with snapshot.open("ab") as stream:
            stream.write(b"changed")
        with pytest.raises(ScanError):
            scan.batch(after=101, limit=1)


def _mutate_snapshot(source, statement, args=()):
    import sqlite3

    from ingestion.collector.app.history_eks_snapshot import capture_receipt_bytes

    path, report = source
    with sqlite3.connect(path) as db:
        db.execute(statement, args)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    report["sha256"] = digest
    report["capture_receipt"]["snapshot_sha256"] = digest
    report["capture_receipt"]["snapshot_bytes"] = path.stat().st_size
    report["capture_receipt_sha256"] = hashlib.sha256(capture_receipt_bytes(report["capture_receipt"])).hexdigest()


@pytest.mark.parametrize("statement", [
    "INSERT INTO revisions VALUES ('enwiki',42,1767225600,NULL,1)",
    "INSERT INTO revisions VALUES ('viwiki',0,1767225600,NULL,1)",
    "INSERT INTO revisions VALUES ('viwiki',-10,1767225600,NULL,1)",
    "INSERT INTO revisions VALUES ('viwiki','wrong',1767225600,NULL,1)",
])
def test_foreign_wiki_and_invalid_revision_ids_fail_closed(source, statement):
    _mutate_snapshot(source, statement)
    with pytest.raises(ScanError):
        with scanner(source) as scan:
            scan.batch(limit=10)


@pytest.mark.parametrize("value", [0, -1, "bad"])
def test_invalid_page_id_fails_closed_not_counted_as_present(source, value):
    _mutate_snapshot(source, "UPDATE revisions SET page_id=? WHERE revision_id=101", (value,))
    with scanner(source) as scan, pytest.raises(ScanError):
        scan.batch(limit=10)


@pytest.mark.parametrize("after,limit", [(True, 1), (-1, 1), (0, 0), (0, 1001), (0, True)])
def test_invalid_bounds_are_rejected(source, after, limit):
    with scanner(source) as scan, pytest.raises(ScanError):
        scan.batch(after=after, limit=limit)


def test_snapshot_queue_resume_is_idempotent_after_checkpoint_failure(source, tmp_path, monkeypatch):
    queue_path = tmp_path / "queue.sqlite"
    with scanner(source) as scan, LookupQueue(queue_path, "viwiki", tmp_path, None) as queue:
        job = SnapshotQueueCheckpoint(scan, queue)
        def fail(_before, _batch):
            raise RuntimeError("synthetic crash after queue insert")
        monkeypatch.setattr(job, "_checkpoint", fail)
        with pytest.raises(RuntimeError):
            job.step(limit=2)
        assert queue.results() == []
        assert job.status()["after"] == 0
    with scanner(source) as scan, LookupQueue(queue_path, "viwiki", tmp_path, None) as queue:
        job = SnapshotQueueCheckpoint(scan, queue)
        assert job.step(limit=2)["after"] == 102
        assert job.step(limit=2)["after"] == 104
        assert job.step(limit=2)["complete"] is True
        assert job.status()["scanned"] == 4
        assert job.status()["missing"] == 2
        assert queue.results() == [(102, None, "pending"), (103, None, "pending")]


def test_snapshot_queue_rejects_other_snapshot_and_wiki(source, tmp_path):
    from copy import deepcopy
    queue_path = tmp_path / "queue.sqlite"
    with scanner(source) as scan, LookupQueue(tmp_path / "other.sqlite", "enwiki", tmp_path, None) as queue:
        with pytest.raises(ScanError):
            SnapshotQueueCheckpoint(scan, queue)
    with scanner(source) as scan, LookupQueue(queue_path, "viwiki", tmp_path, None) as queue:
        SnapshotQueueCheckpoint(scan, queue)
    altered = deepcopy(source)
    _mutate_snapshot(altered, "UPDATE revisions SET page_id=11 WHERE revision_id=104")
    with scanner(altered) as scan, LookupQueue(queue_path, "viwiki", tmp_path, None) as queue:
        with pytest.raises(ScanError):
            SnapshotQueueCheckpoint(scan, queue)


def test_snapshot_queue_requires_same_receipt_pin_on_restart(source, tmp_path):
    from copy import deepcopy
    from datetime import datetime, timedelta

    from ingestion.collector.app.history_eks_snapshot import capture_receipt_bytes

    path = tmp_path / 'queue.sqlite'
    with scanner(source) as scan, LookupQueue(path, 'viwiki', tmp_path, None) as queue:
        job = SnapshotQueueCheckpoint(scan, queue)
        job.step(limit=2)
        expected = job.status()
    altered = deepcopy(source)
    receipt = altered[1]['capture_receipt']
    receipt['capture_upper'] = (datetime.fromisoformat(receipt['capture_upper']) + timedelta(seconds=1)).isoformat()
    altered[1]['capture_receipt_sha256'] = hashlib.sha256(capture_receipt_bytes(receipt)).hexdigest()
    with scanner(altered) as scan, LookupQueue(path, 'viwiki', tmp_path, None) as queue:
        before = queue.results()
        with pytest.raises(ScanError):
            SnapshotQueueCheckpoint(scan, queue)
        assert queue.results() == before
    with scanner(source) as scan, LookupQueue(path, 'viwiki', tmp_path, None) as queue:
        assert SnapshotQueueCheckpoint(scan, queue).status() == expected


def test_legacy_snapshot_checkpoint_without_receipt_is_rejected_without_modification(source, tmp_path):
    from ingestion.collector.app.history_pageid_lookup import LookupError
    path = tmp_path / 'legacy.sqlite'
    with scanner(source) as scan, LookupQueue(path, 'viwiki', tmp_path, None) as queue:
        with queue.db:
            queue.db.execute('CREATE TABLE snapshot_scan_checkpoint (id INTEGER PRIMARY KEY, wiki TEXT, '
                             'snapshot_sha256 TEXT, cursor INTEGER, scanned INTEGER, missing INTEGER, complete INTEGER)')
            queue.db.execute('INSERT INTO snapshot_scan_checkpoint VALUES(1,?,?,0,0,0,0)',
                             (scan.wiki, scan.snapshot_sha256))
        before = queue.db.execute('SELECT * FROM snapshot_scan_checkpoint').fetchall()
        with pytest.raises(ScanError):
            SnapshotQueueCheckpoint(scan, queue)
        with pytest.raises(LookupError):
            queue.checked_results()
        assert queue.db.execute('SELECT * FROM snapshot_scan_checkpoint').fetchall() == before
        assert [r[1] for r in queue.db.execute('PRAGMA table_info(snapshot_scan_checkpoint)')] == [
            'id', 'wiki', 'snapshot_sha256', 'cursor', 'scanned', 'missing', 'complete']


def test_receipt_pin_is_checked_at_scan_fetch_and_result(source, tmp_path):
    from ingestion.collector.app.history_pageid_lookup import LookupError
    from ingestion.collector.tests.test_history_pageid_lookup import (
        NOW,
        Response,
        Session,
        answer,
        page,
    )

    session = Session(Response(answer(page(19, 102, 103))))
    with scanner(source) as scan, LookupQueue(tmp_path / 'queue.sqlite', 'viwiki', tmp_path, session,
                                               clock=lambda: NOW) as queue:
        job = SnapshotQueueCheckpoint(scan, queue)
        assert job.step(limit=10)['complete']
        assert job.fetch(limit=2) == 'complete'
        queue.db.execute("UPDATE snapshot_scan_checkpoint SET snapshot_receipt_sha256=?", ('a' * 64,))
        queue.db.commit()
        with pytest.raises(ScanError):
            job.step(limit=10)
        with pytest.raises(ScanError):
            job.fetch(limit=2)
        with pytest.raises(LookupError):
            queue.checked_results()


def test_snapshot_queue_refuses_existing_candidates_and_blocks_lookup(source, tmp_path):
    from ingestion.collector.app.history_pageid_lookup import LookupError
    with scanner(source) as scan, LookupQueue(tmp_path / "nonempty.sqlite", "viwiki", tmp_path, None) as queue:
        queue.add([999])
        with pytest.raises(ScanError):
            SnapshotQueueCheckpoint(scan, queue)
    with scanner(source) as scan, LookupQueue(tmp_path / "fresh.sqlite", "viwiki", tmp_path, None) as queue:
        job = SnapshotQueueCheckpoint(scan, queue)
        assert not job.status()["complete"]
        with pytest.raises(LookupError):
            queue.step()
        with pytest.raises(LookupError):
            queue.add([999])
        while not job.status()["complete"]:
            job.step(limit=2)
        # No trust gate exists yet for exposing a snapshot-linked queue to the fetcher.
        with pytest.raises(LookupError):
            queue.step()


def test_empty_checkpoint_table_cannot_authorize_existing_candidates(source, tmp_path):
    with scanner(source) as scan, LookupQueue(tmp_path / "partial.sqlite", "viwiki", tmp_path, None) as queue:
        queue.add([999])
        queue.db.execute("""CREATE TABLE snapshot_scan_checkpoint (
            id INTEGER PRIMARY KEY, wiki TEXT, snapshot_sha256 TEXT, cursor INTEGER,
            scanned INTEGER, missing INTEGER, complete INTEGER)""")
        with pytest.raises(ScanError):
            SnapshotQueueCheckpoint(scan, queue)


def test_snapshot_changes_before_checkpoint_rolls_back_candidates(source, tmp_path, monkeypatch):
    path, _ = source
    with scanner(source) as scan, LookupQueue(tmp_path / "queue.sqlite", "viwiki", tmp_path, None) as queue:
        job = SnapshotQueueCheckpoint(scan, queue)
        original = queue._add_rows
        def change_after_add(ids):
            original(ids)
            with path.open("ab") as stream:
                stream.write(b"changed")
        monkeypatch.setattr(queue, "_add_rows", change_after_add)
        with pytest.raises(ScanError):
            job.step(limit=2)
        assert queue.results() == []
        assert job.status()["after"] == 0


def test_completed_scan_still_checks_snapshot_identity(source, tmp_path):
    path, _ = source
    with scanner(source) as scan, LookupQueue(tmp_path / "queue.sqlite", "viwiki", tmp_path, None) as queue:
        job = SnapshotQueueCheckpoint(scan, queue)
        while not job.status()["complete"]:
            job.step(limit=10)
        with path.open("ab") as stream:
            stream.write(b"changed")
        with pytest.raises(ScanError):
            job.step(limit=10)


def test_snapshot_bound_fetch_requires_complete_and_records_digests(source, tmp_path):
    from ingestion.collector.tests.test_history_pageid_lookup import (
        NOW,
        Response,
        Session,
        answer,
        page,
    )

    session = Session(Response(answer(page(19, 102, 103))))
    with scanner(source) as scan, LookupQueue(tmp_path / "queue.sqlite", "viwiki", tmp_path, session,
                                               clock=lambda: NOW) as queue:
        job = SnapshotQueueCheckpoint(scan, queue)
        with pytest.raises(ScanError):
            job.fetch(limit=11)
        with pytest.raises(ScanError):
            job.fetch(limit=2)
        assert session.requests == []
        while not job.status()['complete']:
            job.step(limit=2)
        assert job.fetch(limit=2) == 'complete'
        assert queue.results() == [(102, 19, 'resolved'), (103, 19, 'resolved')]
        assert queue.checked_results() == [(102, 19, 'integrity_checked'), (103, 19, 'integrity_checked')]
        import json
        receipt = json.loads(queue.db.execute('SELECT payload FROM lookup_receipts').fetchone()[0])
        assert receipt['snapshot_sha256'] == scan.snapshot_sha256
        assert receipt['snapshot_receipt_sha256'] == scan.receipt_sha256
        rows = queue.db.execute('SELECT wiki,snapshot_sha256,receipt_sha256,requested_count,matched_count, '
                                'length(request_sha256),length(response_sha256) FROM snapshot_fetch_observations').fetchall()
        assert rows == [('viwiki', scan.snapshot_sha256, scan.receipt_sha256, 2, 2, 64, 64)]


def test_snapshot_change_during_fetch_never_commits_result(source, tmp_path):
    from ingestion.collector.tests.test_history_pageid_lookup import (
        NOW,
        Response,
        Session,
        answer,
        page,
    )

    path, _ = source
    class MutatingSession(Session):
        def get(self, url, **kwargs):
            response = super().get(url, **kwargs)
            with path.open('ab') as stream:
                stream.write(b'changed')
            return response
    session = MutatingSession(Response(answer(page(19, 102, 103))))
    with scanner(source) as scan, LookupQueue(tmp_path / 'queue.sqlite', 'viwiki', tmp_path, session,
                                               clock=lambda: NOW) as queue:
        job = SnapshotQueueCheckpoint(scan, queue)
        while not job.status()['complete']:
            job.step(limit=10)
        with pytest.raises(ScanError):
            job.fetch(limit=2)
        assert queue.results() == [(102, None, 'pending'), (103, None, 'pending')]
        assert queue.db.execute('SELECT count(*) FROM snapshot_fetch_observations').fetchone() == (0,)


def test_snapshot_fetch_rejects_foreign_candidate_and_rolls_back_receipt_failure(source, tmp_path):
    import sqlite3

    from ingestion.collector.tests.test_history_pageid_lookup import (
        NOW,
        Response,
        Session,
        answer,
        page,
    )

    session = Session(Response(answer(page(19, 102, 103))))
    with scanner(source) as scan, LookupQueue(tmp_path / 'queue.sqlite', 'viwiki', tmp_path, session,
                                               clock=lambda: NOW) as queue:
        job = SnapshotQueueCheckpoint(scan, queue)
        while not job.status()['complete']:
            job.step(limit=10)
        with queue.db:
            queue.db.execute("INSERT INTO revisions(revision_id,page_id,status) VALUES (1,NULL,'pending')")
        with pytest.raises(ScanError):
            job.fetch(limit=2)
        assert not session.requests
        with queue.db:
            queue.db.execute('DELETE FROM revisions WHERE revision_id=1')
        queue.db.execute("CREATE TRIGGER fail_observation BEFORE INSERT ON snapshot_fetch_observations "
                         "BEGIN SELECT RAISE(ABORT, 'synthetic'); END")
        with pytest.raises(sqlite3.Error):
            job.fetch(limit=2)
        assert queue.results() == [(102, None, 'pending'), (103, None, 'pending')]
        assert queue.db.execute('SELECT count(*) FROM snapshot_fetch_observations').fetchone() == (0,)
