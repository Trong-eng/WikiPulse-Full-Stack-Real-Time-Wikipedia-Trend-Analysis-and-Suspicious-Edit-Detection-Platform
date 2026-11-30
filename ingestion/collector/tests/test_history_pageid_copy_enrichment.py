"""Synthetic, offline page-ID enrichment of a throwaway snapshot copy."""
from datetime import datetime, timezone

import pytest

from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_eks_snapshot import snapshot_canonical
from ingestion.collector.app.history_pageid_lookup import LookupQueue
from ingestion.collector.app.history_pageid_snapshot_queue import SnapshotQueueCheckpoint
from ingestion.collector.app.history_pageid_snapshot_scan import SnapshotScan
from ingestion.collector.tests.test_history_pageid_lookup import (
    NOW,
    Response,
    Session,
    answer,
    page,
)


@pytest.fixture
def ready(tmp_path):
    source, snapshot = tmp_path / 'canonical.sqlite', tmp_path / 'snapshot.sqlite'
    with ContinuityStore(source) as store:
        store.bootstrap('viwiki', '2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z', [
            {'revision_id': 102, 'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'page_id': None},
            {'revision_id': 103, 'event_time': datetime(2026, 1, 1, tzinfo=timezone.utc), 'page_id': None},
        ])
        report = snapshot_canonical(source, snapshot, wiki='viwiki')
    session = Session(Response(answer(page(19, 102, 103))))
    with SnapshotScan(snapshot, wiki='viwiki', receipt=report['capture_receipt'],
                      receipt_sha256=report['capture_receipt_sha256'], snapshot_sha256=report['sha256']) as scan:
        with LookupQueue(tmp_path / 'queue.sqlite', 'viwiki', tmp_path, session, clock=lambda: NOW) as queue:
            job = SnapshotQueueCheckpoint(scan, queue)
            while not job.status()['complete']:
                job.step(limit=10)
            assert job.fetch(limit=2) == 'complete'
            yield source, snapshot, scan, queue


def test_apply_verified_mappings_only_to_owned_copy_is_idempotent(ready):
    from ingestion.collector.app.history_pageid_copy_enrichment import CopyEnricher

    source, snapshot, scan, queue = ready
    with CopyEnricher(scan, queue) as lab:
        state = lab.store.db.execute('SELECT tx,generation FROM state').fetchone()
        minutes = lab.store.db.execute('SELECT * FROM minutes').fetchall()
        assert lab.apply([102, 103]) == 2
        assert lab.store.db.execute('SELECT page_id FROM revisions ORDER BY revision_id').fetchall() == [(19,), (19,)]
        assert lab.store.db.execute('SELECT tx,generation FROM state').fetchone() == (state[0], state[1] + 1)
        assert lab.store.db.execute('SELECT * FROM minutes').fetchall() == minutes
        assert lab.store.db.execute('SELECT count(*) FROM copy_pageid_audit').fetchone() == (2,)
        assert lab.apply([102, 103]) == 0
        assert lab.store.db.execute('SELECT tx,generation FROM state').fetchone() == (state[0], state[1] + 1)
    with ContinuityStore(source, readonly=True) as original:
        assert original.db.execute('SELECT page_id FROM revisions ORDER BY revision_id').fetchall() == [(None,), (None,)]


def test_rejects_unverified_or_tampered_receipt_without_mutating_copy(ready):
    from ingestion.collector.app.history_pageid_copy_enrichment import CopyEnricher

    _, _, scan, queue = ready
    with CopyEnricher(scan, queue) as lab:
        queue.db.execute("UPDATE lookup_receipts SET payload='{}'")
        queue.db.commit()
        with pytest.raises(ValueError):
            lab.apply([102])
        assert lab.store.db.execute('SELECT page_id FROM revisions ORDER BY revision_id').fetchall() == [(None,), (None,)]


def test_conflicting_page_id_rolls_back_batch_and_keeps_fence(ready):
    from ingestion.collector.app.history_pageid_copy_enrichment import CopyConflict, CopyEnricher

    _, _, scan, queue = ready
    with CopyEnricher(scan, queue) as lab:
        lab.store.db.execute('UPDATE revisions SET page_id=77 WHERE revision_id=103')
        lab.store.db.commit()
        with pytest.raises(CopyConflict):
            lab.apply([102, 103])
        assert lab.store.db.execute('SELECT page_id FROM revisions ORDER BY revision_id').fetchall() == [(None,), (77,)]
        assert lab.store.db.execute('SELECT count(*) FROM copy_pageid_audit').fetchone() == (0,)
        assert lab.store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
        assert lab.store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)


def test_write_failure_rolls_back_metadata_and_audit(ready):
    import sqlite3

    from ingestion.collector.app.history_pageid_copy_enrichment import CopyEnricher

    _, _, scan, queue = ready
    with CopyEnricher(scan, queue) as lab:
        lab.store.db.execute("CREATE TRIGGER reject_audit BEFORE INSERT ON copy_pageid_audit "
                             "BEGIN SELECT RAISE(ABORT,'synthetic failure'); END")
        lab.store.db.commit()
        state = lab.store.db.execute('SELECT tx,generation FROM state').fetchone()
        with pytest.raises(sqlite3.Error):
            lab.apply([102])
        assert lab.store.db.execute('SELECT page_id FROM revisions WHERE revision_id=102').fetchone() == (None,)
        assert lab.store.db.execute('SELECT tx,generation FROM state').fetchone() == state
        assert lab.store.db.execute('SELECT count(*) FROM copy_pageid_audit').fetchone() == (0,)


@pytest.mark.parametrize('mutation', [
    'UPDATE revisions SET event_time=event_time+60 WHERE revision_id=103',
    "UPDATE revisions SET event_time='invalid' WHERE revision_id=103",
    'DELETE FROM revisions WHERE revision_id=103',
])
def test_changed_or_missing_revision_blocks_batch_and_fences(ready, mutation):
    from ingestion.collector.app.history_pageid_copy_enrichment import CopyConflict, CopyEnricher

    _, _, scan, queue = ready
    with CopyEnricher(scan, queue) as lab:
        lab.store.db.execute(mutation)
        lab.store.db.commit()
        with pytest.raises(CopyConflict):
            lab.apply([102, 103])
        assert lab.store.db.execute('SELECT page_id FROM revisions WHERE revision_id=102').fetchone() == (None,)
        assert lab.store.db.execute('SELECT count(*) FROM copy_pageid_audit').fetchone() == (0,)
        assert lab.store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


def test_existing_fence_blocks_all_enrichment(ready):
    from ingestion.collector.app.history_pageid_copy_enrichment import CopyConflict, CopyEnricher

    _, _, scan, queue = ready
    with CopyEnricher(scan, queue) as lab:
        lab.store.hold_reconciliation('viwiki')
        with pytest.raises(CopyConflict):
            lab.apply([102])
        assert lab.store.db.execute('SELECT page_id FROM revisions WHERE revision_id=102').fetchone() == (None,)
        assert lab.store.db.execute('SELECT count(*) FROM copy_pageid_audit').fetchone() == (0,)


def test_missing_lookup_receipt_blocks_enrichment(ready):
    from ingestion.collector.app.history_pageid_copy_enrichment import CopyEnricher

    _, _, scan, queue = ready
    with CopyEnricher(scan, queue) as lab:
        queue.db.execute('DELETE FROM lookup_proofs WHERE revision_id=102')
        queue.db.commit()
        with pytest.raises(ValueError, match='receipt'):
            lab.apply([102])
        assert lab.store.db.execute('SELECT page_id FROM revisions WHERE revision_id=102').fetchone() == (None,)


def test_snapshot_changed_during_copy_is_rejected(ready, monkeypatch):
    import shutil

    from ingestion.collector.app.history_pageid_copy_enrichment import CopyEnricher
    from ingestion.collector.app.history_pageid_snapshot_scan import ScanError

    _, snapshot, scan, queue = ready
    original = shutil.copyfileobj

    def corrupt_after_copy(source, output, *args, **kwargs):
        original(source, output, *args, **kwargs)
        with snapshot.open('ab') as stream:
            stream.write(b'changed')

    monkeypatch.setattr(shutil, 'copyfileobj', corrupt_after_copy)
    with pytest.raises(ScanError):
        CopyEnricher(scan, queue)


def test_snapshot_changed_during_apply_rolls_back_copy(ready):
    from ingestion.collector.app.history_pageid_copy_enrichment import CopyEnricher
    from ingestion.collector.app.history_pageid_snapshot_scan import ScanError

    _, snapshot, scan, queue = ready
    with CopyEnricher(scan, queue) as lab:
        def change_snapshot():
            with snapshot.open('ab') as stream:
                stream.write(b'changed')
            return 1

        lab.store.db.create_function('change_snapshot', 0, change_snapshot)
        lab.store.db.execute('CREATE TRIGGER change_source AFTER INSERT ON copy_pageid_audit '
                             'BEGIN SELECT change_snapshot(); END')
        lab.store.db.commit()
        state = lab.store.db.execute('SELECT tx,generation FROM state').fetchone()
        with pytest.raises(ScanError):
            lab.apply([102])
        assert lab.store.db.execute('SELECT page_id FROM revisions WHERE revision_id=102').fetchone() == (None,)
        assert lab.store.db.execute('SELECT count(*) FROM copy_pageid_audit').fetchone() == (0,)
        assert lab.store.db.execute('SELECT tx,generation FROM state').fetchone() == state


def test_process_death_rolls_back_uncommitted_copy_batch(tmp_path):
    import sqlite3
    import subprocess
    import sys
    from pathlib import Path

    script = r'''
import os, sys, tempfile
from datetime import datetime, timezone
from pathlib import Path
from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_eks_snapshot import snapshot_canonical
from ingestion.collector.app.history_pageid_lookup import LookupQueue
from ingestion.collector.app.history_pageid_snapshot_scan import SnapshotScan
from ingestion.collector.app.history_pageid_snapshot_queue import SnapshotQueueCheckpoint
from ingestion.collector.app.history_pageid_copy_enrichment import CopyEnricher
from ingestion.collector.tests.test_history_pageid_lookup import NOW, Response, Session, answer, page
p=Path(sys.argv[1]); tempfile.tempdir=str(p)
with ContinuityStore(p/'canonical.sqlite') as store:
    store.bootstrap('viwiki','2026-01-01T00:00:00Z','2026-01-02T00:00:00Z',
        [{'revision_id':102,'event_time':datetime(2026,1,1,tzinfo=timezone.utc),'page_id':None}])
    report=snapshot_canonical(p/'canonical.sqlite',p/'snapshot.sqlite',wiki='viwiki')
with SnapshotScan(p/'snapshot.sqlite',wiki='viwiki',receipt=report['capture_receipt'],
                  receipt_sha256=report['capture_receipt_sha256'],snapshot_sha256=report['sha256']) as scan:
    with LookupQueue(p/'queue.sqlite','viwiki',p,Session(Response(answer(page(19,102)))),clock=lambda:NOW) as queue:
        job=SnapshotQueueCheckpoint(scan,queue)
        while not job.status()['complete']: job.step(limit=10)
        assert job.fetch(limit=1)=='complete'
        lab=CopyEnricher(scan,queue)
        lab.store.db.create_function('crash_now',0,lambda:os._exit(71))
        lab.store.db.execute('CREATE TRIGGER crash_after_audit AFTER INSERT ON copy_pageid_audit '
                             'BEGIN SELECT crash_now(); END')
        lab.store.db.commit()
        print(lab.store.path,flush=True)
        lab.apply([102])
        raise RuntimeError('fault injection did not execute')
'''
    result = subprocess.run([sys.executable, '-c', script, str(tmp_path)], capture_output=True, text=True, timeout=30)
    assert result.returncode == 71, result.stderr
    copied = Path(result.stdout.strip())
    assert copied.is_relative_to(tmp_path)
    with sqlite3.connect(copied) as db:
        assert db.execute('SELECT page_id FROM revisions WHERE revision_id=102').fetchone() == (None,)
        assert db.execute('SELECT count(*) FROM copy_pageid_audit').fetchone() == (0,)
        assert db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (0,)
        assert db.execute('PRAGMA quick_check').fetchone() == ('ok',)
