"""Page ID lookup stays isolated from the canonical database."""
from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app.history_pageid_lookup import LookupError, LookupQueue

NOW = datetime(2026, 11, 29, tzinfo=timezone.utc)


class Response:
    def __init__(self, body, status=None, headers=None):
        self.body, self.status, self.headers = body, status, headers or {}

    def raise_for_status(self):
        if self.status:
            raise self.status

    def json(self):
        return self.body


class Session:
    def __init__(self, response):
        self.response, self.requests = response, []

    def get(self, url, **kwargs):
        self.requests.append((url, kwargs))
        return self.response


def answer(*pages):
    return {"batchcomplete": True, "query": {"pages": list(pages)}}


def page(page_id, *ids):
    return {"pageid": page_id, "revisions": [{"revid": rid} for rid in ids]}


def test_resolved_and_missing_are_durable_and_bound_to_wiki(tmp_path):
    path = tmp_path / "queue.sqlite"
    session = Session(Response(answer(page(9, 101, 102))))
    with LookupQueue(path, "viwiki", tmp_path, session, clock=lambda: NOW) as queue:
        queue.add([101, 102, 103])
        assert queue.step() == "partial"
        assert queue.results() == [(101, 9, "resolved"), (102, 9, "resolved"), (103, None, "pending")]
    assert session.requests[0][0] == "https://vi.wikipedia.org/w/api.php"
    assert session.requests[0][1]["params"]["revids"] == "101|102|103"
    with LookupQueue(path, "viwiki", tmp_path, session, clock=lambda: NOW + timedelta(seconds=13)) as queue:
        assert queue.results() == [(101, 9, "resolved"), (102, 9, "resolved"), (103, None, "pending")]
    with pytest.raises(LookupError):
        LookupQueue(path, "enwiki", tmp_path, session)


def test_live_response_shape_ignores_title_and_namespace(tmp_path):
    body = answer({"ns": 0, "pageid": 9, "title": "Synthetic title", "revisions": [{"revid": 101}]})
    path = tmp_path / "queue.sqlite"
    with LookupQueue(path, "viwiki", tmp_path, Session(Response(body)), clock=lambda: NOW) as queue:
        queue.add([101])
        assert queue.step() == "complete"
        assert queue.results() == [(101, 9, "resolved")]
    assert b"Synthetic title" not in path.read_bytes()


@pytest.mark.parametrize("body", [
    answer(page(9, 999)),
    answer(page(9, 101), page(10, 101)),
    answer(page(True, 101)),
    {"batchcomplete": True, "query": {"pages": []}, "continue": {"continue": "x"}},
    {"query": {"pages": []}},
    {"error": {"code": "maxlag"}},
    {"batchcomplete": True, "query": {"pages": "bad"}},
])
def test_invalid_response_fails_closed_without_checkpoint(tmp_path, body):
    with LookupQueue(tmp_path / "queue.sqlite", "enwiki", tmp_path, Session(Response(body)), clock=lambda: NOW) as queue:
        queue.add([101])
        with pytest.raises(LookupError):
            queue.step()
        assert queue.results() == [(101, None, "pending")]


def test_cooldown_is_shared_and_persisted(tmp_path):
    session = Session(Response(answer(page(9, 101))))
    with LookupQueue(tmp_path / "queue.sqlite", "enwiki", tmp_path, session, clock=lambda: NOW) as queue:
        queue.add([101, 102])
        assert queue.step(limit=1) == "complete"
        assert queue.step(limit=1) == "retry"
        assert len(session.requests) == 1
    with LookupQueue(tmp_path / "queue.sqlite", "enwiki", tmp_path, session, clock=lambda: NOW + timedelta(seconds=13)) as queue:
        session.response = Response(answer(page(9, 102)))
        assert queue.step(limit=1) == "complete"
        assert len(session.requests) == 2


def test_source_retry_after_keeps_batch_pending_and_defers_shared_lock(tmp_path):
    session = Session(Response({"error": {"code": "maxlag"}}, headers={"Retry-After": "90"}))
    path = tmp_path / "queue.sqlite"
    with LookupQueue(path, "enwiki", tmp_path, session, clock=lambda: NOW) as queue:
        queue.add([101])
        with pytest.raises(LookupError):
            queue.step()
        assert queue.results() == [(101, None, "pending")]
    with LookupQueue(path, "enwiki", tmp_path, session, clock=lambda: NOW + timedelta(seconds=60)) as queue:
        assert queue.step() == "retry"
        assert len(session.requests) == 1


def test_source_response_unexpected_type_is_not_checkpointed(tmp_path):
    with LookupQueue(tmp_path / "queue.sqlite", "enwiki", tmp_path,
                     Session(Response({"batchcomplete": 1, "query": {"pages": []}})), clock=lambda: NOW) as queue:
        queue.add([101])
        with pytest.raises(LookupError):
            queue.step()
        assert queue.results() == [(101, None, "pending")]


@pytest.mark.parametrize("body", [answer(), {"batchcomplete": True, "query": {"pages": [], "badrevids": {"101": {}}}}])
def test_missing_source_ids_remain_pending(tmp_path, body):
    with LookupQueue(tmp_path / "queue.sqlite", "enwiki", tmp_path, Session(Response(body)), clock=lambda: NOW) as queue:
        queue.add([101])
        assert queue.step() == "partial"
        assert queue.results() == [(101, None, "pending")]


@pytest.mark.parametrize('badrevids,pages', [
    ({'101': {}}, [page(9, 101)]),  # One revision cannot be both found and bad.
    ({'999': {}}, []),  # The source must only report requested IDs.
    ({'0101': {}}, []),  # Non-canonical ID spelling is ambiguous.
    ({'101': 'invalid'}, []),
    ({'101': {'revid': 102}}, []),
    ({'101': {'revid': True}}, []),
    ([], []),
    (None, []),
])
def test_invalid_or_contradictory_badrevids_do_not_checkpoint(tmp_path, badrevids, pages):
    payload = {'batchcomplete': True, 'query': {'pages': pages, 'badrevids': badrevids}}
    with LookupQueue(tmp_path / 'queue.sqlite', 'enwiki', tmp_path,
                     Session(Response(payload)), clock=lambda: NOW) as queue:
        queue.add([101])
        with pytest.raises(LookupError):
            queue.step()
        assert queue.results() == [(101, None, 'pending')]
        assert queue.db.execute('SELECT attempts FROM revisions WHERE revision_id=101').fetchone() == (0,)


def test_bounded_input_and_paged_results(tmp_path):
    with LookupQueue(tmp_path / "queue.sqlite", "enwiki", tmp_path, Session(Response({}))) as queue:
        with pytest.raises(LookupError):
            queue.add(list(range(1, 1002)))
        queue.add([1, 2, 3])
        assert queue.results(limit=2) == [(1, None, "pending"), (2, None, "pending")]
        assert queue.results(limit=2, after=2) == [(3, None, "pending")]
        for kwargs in ({"limit": 0}, {"limit": 501}, {"after": -1}, {"after": True}):
            with pytest.raises(LookupError):
                queue.results(**kwargs)


def test_database_failure_rolls_back_all_batch_results(tmp_path):
    import sqlite3

    with LookupQueue(tmp_path / "queue.sqlite", "enwiki", tmp_path,
                     Session(Response(answer(page(9, 101, 102)))), clock=lambda: NOW) as queue:
        queue.add([101, 102])
        queue.db.execute("CREATE TRIGGER fail_update BEFORE UPDATE ON revisions WHEN NEW.revision_id=102 "
                         "BEGIN SELECT RAISE(ABORT, 'synthetic'); END")
        with pytest.raises(sqlite3.Error):
            queue.step()
        assert queue.results() == [(101, None, "pending"), (102, None, "pending")]


def test_pending_id_does_not_starve_new_ids_after_restart(tmp_path):
    path = tmp_path / "queue.sqlite"
    session = Session(Response(answer()))
    with LookupQueue(path, "enwiki", tmp_path, session, clock=lambda: NOW) as queue:
        queue.add([101, 102])
        assert queue.step(limit=1) == "partial"
        assert session.requests[-1][1]["params"]["revids"] == "101"
    session.response = Response(answer(page(9, 102)))
    with LookupQueue(path, "enwiki", tmp_path, session, clock=lambda: NOW + timedelta(seconds=13)) as queue:
        assert queue.step(limit=1) == "complete"
        assert session.requests[-1][1]["params"]["revids"] == "102"
        assert queue.results() == [(101, None, "pending"), (102, 9, "resolved")]


def test_input_validation_and_unrelated_sqlite_remains_unchanged(tmp_path):
    import sqlite3
    p = tmp_path / "not-queue.sqlite"
    with sqlite3.connect(p) as db:
        db.execute("create table important (value text)")
        db.execute("insert into important values ('original')")
    with pytest.raises(LookupError):
        LookupQueue(p, "enwiki", tmp_path, Session(Response({})))
    with sqlite3.connect(p) as db:
        assert db.execute("select value from important").fetchone() == ("original",)
    with LookupQueue(tmp_path / "queue.sqlite", "enwiki", tmp_path, Session(Response({}))) as queue:
        for value in (True, -1, 0, 2**63, "1"):
            with pytest.raises(LookupError):
                queue.add([value])
        assert queue.results() == []


def test_batch_provenance_survives_restart_and_old_resolved_is_unproven(tmp_path):
    path = tmp_path / 'queue.sqlite'
    session = Session(Response(answer(page(9, 101))))
    with LookupQueue(path, 'enwiki', tmp_path, session, clock=lambda: NOW) as queue:
        queue.add([101, 102])
        queue.db.execute("UPDATE revisions SET page_id=8,status='resolved' WHERE revision_id=102")
        queue.db.commit()
        assert queue.step() == 'complete'
        assert queue.checked_results() == [(101, 9, 'integrity_checked'), (102, None, 'no_receipt')]
    with LookupQueue(path, 'enwiki', tmp_path, session, clock=lambda: NOW) as queue:
        assert queue.checked_results() == [(101, 9, 'integrity_checked'), (102, None, 'no_receipt')]


def test_old_queue_resolved_mapping_does_not_gain_provenance(tmp_path):
    import sqlite3

    from ingestion.collector.app.history_pageid_lookup import APPLICATION_ID

    path = tmp_path / 'legacy.sqlite'
    with sqlite3.connect(path) as db:
        db.executescript(f'''
            PRAGMA application_id={APPLICATION_ID}; PRAGMA user_version=1;
            CREATE TABLE metadata (wiki TEXT PRIMARY KEY);
            INSERT INTO metadata VALUES ('enwiki');
            CREATE TABLE revisions (revision_id INTEGER PRIMARY KEY, page_id INTEGER,
                status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0);
            INSERT INTO revisions VALUES (101,9,'resolved',0);
        ''')
    with LookupQueue(path, 'enwiki', tmp_path, Session(Response({}))) as queue:
        assert queue.results() == [(101, 9, 'resolved')]
        assert queue.checked_results() == [(101, None, 'no_receipt')]
        assert queue.db.execute('SELECT count(*) FROM lookup_receipts').fetchone() == (0,)


def test_open_legacy_snapshot_checkpoint_does_not_modify_queue(tmp_path):
    import hashlib
    import sqlite3

    from ingestion.collector.app.history_pageid_lookup import APPLICATION_ID

    path = tmp_path / 'legacy-snapshot.sqlite'
    with sqlite3.connect(path) as db:
        db.executescript(f'''
            PRAGMA application_id={APPLICATION_ID}; PRAGMA user_version=1;
            CREATE TABLE metadata (wiki TEXT PRIMARY KEY);
            INSERT INTO metadata VALUES ('viwiki');
            CREATE TABLE revisions (revision_id INTEGER PRIMARY KEY, page_id INTEGER,
                status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0);
            INSERT INTO revisions VALUES (101,NULL,'pending',0);
            CREATE TABLE snapshot_scan_checkpoint (id INTEGER PRIMARY KEY, wiki TEXT,
                snapshot_sha256 TEXT, cursor INTEGER, scanned INTEGER, missing INTEGER, complete INTEGER);
        ''')
        db.execute('INSERT INTO snapshot_scan_checkpoint VALUES(1,?,?,101,1,1,0)', ('viwiki', 'a' * 64))
    before = hashlib.sha256(path.read_bytes()).digest()
    with pytest.raises(LookupError):
        LookupQueue(path, 'viwiki', tmp_path, Session(Response({})))
    assert hashlib.sha256(path.read_bytes()).digest() == before
    with sqlite3.connect(path) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert 'lookup_receipts' not in tables and 'lookup_proofs' not in tables
        assert db.execute('SELECT revision_id,page_id,status FROM revisions').fetchall() == [(101, None, 'pending')]


@pytest.mark.parametrize('statement', [
    "UPDATE lookup_receipts SET payload='{}'",
    "UPDATE revisions SET page_id=10 WHERE revision_id=101",
    "UPDATE lookup_proofs SET page_id=10 WHERE revision_id=101",
    "UPDATE lookup_proofs SET digest='0000000000000000000000000000000000000000000000000000000000000000'",
])
def test_provenance_tampering_never_returns_verified_mapping(tmp_path, statement):
    with LookupQueue(tmp_path / 'queue.sqlite', 'enwiki', tmp_path,
                     Session(Response(answer(page(9, 101)))), clock=lambda: NOW) as queue:
        queue.add([101])
        assert queue.step() == 'complete'
        queue.db.execute(statement)
        queue.db.commit()
        with pytest.raises(LookupError):
            queue.checked_results()


def test_receipt_insert_failure_rolls_back_mapping_and_receipt(tmp_path):
    import sqlite3

    with LookupQueue(tmp_path / 'queue.sqlite', 'enwiki', tmp_path,
                     Session(Response(answer(page(9, 101)))), clock=lambda: NOW) as queue:
        queue.add([101])
        queue.db.execute("CREATE TRIGGER fail_receipt BEFORE INSERT ON lookup_proofs "
                         "BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END")
        with pytest.raises(sqlite3.IntegrityError):
            queue.step()
        assert queue.results() == [(101, None, 'pending')]
        assert queue.db.execute('SELECT count(*) FROM lookup_receipts').fetchone() == (0,)
