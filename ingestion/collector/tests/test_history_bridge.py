import sqlite3
from datetime import datetime, timezone

import pytest

from ingestion.collector.app.history_bridge import Bridge, BridgeError, acquire_api_lock


class FakeResponse:
    def __init__(self, data):
        self.data = data

    def raise_for_status(self):
        pass

    def json(self):
        return self.data


class FakeSession:
    def __init__(self, pages):
        self.pages = iter(pages)
        self.requests = []

    def get(self, url, **kwargs):
        self.requests.append((url, kwargs))
        return FakeResponse(next(self.pages))


START = datetime(2026, 11, 1, tzinfo=timezone.utc)
END = datetime(2026, 11, 2, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def fixed_clock(monkeypatch):
    monkeypatch.setattr("ingestion.collector.app.history_bridge.utc_now",
                        lambda: datetime(2026, 11, 26, tzinfo=timezone.utc))


def test_page_checkpoint_and_resume_without_saving_sensitive_fields(tmp_path):
    path = tmp_path / "bridge.sqlite"
    first = FakeSession([{
        "query": {"recentchanges": [{"type": "edit", "revid": 12, "timestamp": "2026-11-01T01:00:00Z", "user": "private"}]},
        "continue": {"continue": "-||", "rccontinue": "cursor-a"},
    }])
    with Bridge(path, "enwiki", START, END, first) as bridge:
        assert not bridge.step()
    second = FakeSession([{
        "query": {"recentchanges": [{"type": "new", "revid": 13, "timestamp": "2026-11-01T02:00:00Z"}]},
    }])
    with Bridge(path, "enwiki", START, END, second) as bridge:
        assert bridge.step()
    assert second.requests[0][1]["params"]["rccontinue"] == "cursor-a"
    db = sqlite3.connect(path)
    assert db.execute("select wiki, revision_id from revisions order by revision_id").fetchall() == [
        ("enwiki", 12), ("enwiki", 13)
    ]
    assert b"private" not in path.read_bytes()


def test_duplicate_and_missing_revision_are_not_silently_counted(tmp_path):
    session = FakeSession([{"query": {"recentchanges": [
        {"type": "edit", "revid": 12, "timestamp": "2026-11-01T01:00:00Z"},
        {"type": "edit", "revid": 12, "timestamp": "2026-11-01T01:00:00Z"},
        {"type": "edit", "revid": 0, "timestamp": "2026-11-01T02:00:00Z"},
    ]}}])
    with Bridge(tmp_path / "data.sqlite", "viwiki", START, END, session) as bridge:
        assert bridge.step()
        assert bridge.counts() == (1, 1)


def test_error_response_does_not_advance_checkpoint(tmp_path):
    path = tmp_path / "data.sqlite"
    session = FakeSession([{"error": {"code": "maxlag", "info": "retry"}}])
    with Bridge(path, "enwiki", START, END, session) as bridge:
        with pytest.raises(BridgeError):
            bridge.step()
        assert bridge.counts() == (0, 0)
        assert not bridge.complete


def test_cannot_reuse_database_for_another_interval(tmp_path):
    path = tmp_path / "data.sqlite"
    with Bridge(path, "enwiki", START, END, FakeSession([])):
        pass
    with pytest.raises(BridgeError):
        Bridge(path, "viwiki", START, END, FakeSession([]))


def test_conflicting_duplicate_does_not_commit_page(tmp_path):
    session = FakeSession([{"query": {"recentchanges": [
        {"type": "edit", "revid": 12, "timestamp": "2026-11-01T01:00:00Z"},
        {"type": "edit", "revid": 12, "timestamp": "2026-11-01T02:00:00Z"},
    ]}}])
    with Bridge(tmp_path / "data.sqlite", "viwiki", START, END, session) as bridge:
        with pytest.raises(BridgeError, match="conflicting"):
            bridge.step()
        assert bridge.counts() == (0, 0)
        assert not bridge.complete


def test_expired_or_future_interval_is_not_marked_complete(tmp_path, monkeypatch):
    session = FakeSession([{"query": {"recentchanges": []}}])
    with Bridge(tmp_path / "expired.sqlite", "viwiki", START, END, session) as bridge:
        monkeypatch.setattr("ingestion.collector.app.history_bridge.utc_now",
                            lambda: datetime(2026, 12, 2, tzinfo=timezone.utc))
        with pytest.raises(BridgeError, match="retention"):
            bridge.step()
        assert not bridge.complete
    assert session.requests == []


def test_future_end_does_not_complete(tmp_path):
    session = FakeSession([{"query": {"recentchanges": []}}])
    with Bridge(tmp_path / "future.sqlite", "viwiki", START,
                datetime(2026, 11, 27, tzinfo=timezone.utc), session) as bridge:
        with pytest.raises(BridgeError, match="future"):
            bridge.step()
        assert not bridge.complete
        bridge.db.execute("UPDATE run SET complete=1 WHERE id=1")
        bridge.db.commit()
        with pytest.raises(BridgeError, match="future"):
            bridge.step()
    assert session.requests == []


def test_concurrent_cursor_change_cannot_reapply_page(tmp_path):
    path = tmp_path / "bridge.sqlite"

    class RacingSession:
        def get(self, *args, **kwargs):
            with sqlite3.connect(path) as other:
                other.execute("UPDATE run SET cursor=? WHERE id=1", ('{"rccontinue":"new"}',))
            return FakeResponse({"query": {"recentchanges": [
                {"type": "edit", "revid": 12, "timestamp": "2026-11-01T01:00:00Z"}
            ]}})

    with Bridge(path, "viwiki", START, END, RacingSession()) as bridge:
        with pytest.raises(BridgeError, match="checkpoint"):
            bridge.step()
        assert bridge.counts() == (0, 0)
        assert not bridge.complete


def test_existing_unrelated_sqlite_is_never_modified(tmp_path):
    path = tmp_path / "unrelated.sqlite"
    with sqlite3.connect(path) as db:
        db.execute("create table existing (value text)")
        db.execute("insert into existing values ('keep')")
    before = path.read_bytes()
    with pytest.raises(BridgeError, match="database"):
        Bridge(path, "viwiki", START, END, FakeSession([]))
    assert path.read_bytes() == before


def test_reader_does_not_block_checkpoint_commit(tmp_path):
    path = tmp_path / "bridge.sqlite"
    session = FakeSession([{"query": {"recentchanges": [
        {"type": "edit", "revid": 12, "timestamp": "2026-11-01T01:00:00Z"}
    ]}}])
    with Bridge(path, "viwiki", START, END, session) as bridge:
        bridge.db.execute("PRAGMA busy_timeout=0")
        with sqlite3.connect(path) as reader:
            reader.execute("BEGIN")
            assert reader.execute("SELECT COUNT(*) FROM revisions").fetchone()[0] == 0
            assert bridge.step()
        assert bridge.counts() == (1, 0)


def test_only_one_bridge_writer_may_open_database(tmp_path):
    path = tmp_path / "bridge.sqlite"
    with Bridge(path, "viwiki", START, END, FakeSession([])):
        with pytest.raises(BridgeError, match="in use"):
            Bridge(path, "viwiki", START, END, FakeSession([]))
    with Bridge(path, "viwiki", START, END, FakeSession([])):
        pass


def test_lock_failure_does_not_leave_uninitializable_database(tmp_path, monkeypatch):
    import ingestion.collector.app.history_bridge as module

    path = tmp_path / "bridge.sqlite"
    original = module._lock_writer
    monkeypatch.setattr(module, "_lock_writer", lambda _: (_ for _ in ()).throw(BridgeError("busy")))
    with pytest.raises(BridgeError):
        Bridge(path, "viwiki", START, END, FakeSession([]))
    assert not path.exists()
    monkeypatch.setattr(module, "_lock_writer", original)
    with Bridge(path, "viwiki", START, END, FakeSession([])) as bridge:
        assert bridge.counts() == (0, 0)


def test_initialization_failure_leaves_no_partial_database(tmp_path, monkeypatch):
    import ingestion.collector.app.history_bridge as module

    path = tmp_path / "bridge.sqlite"
    publish = module._publish_database
    monkeypatch.setattr(module, "_publish_database", lambda *_: (_ for _ in ()).throw(OSError("fail")))
    with pytest.raises(OSError):
        Bridge(path, "viwiki", START, END, FakeSession([]))
    assert not path.exists()
    monkeypatch.setattr(module, "_publish_database", publish)
    with Bridge(path, "viwiki", START, END, FakeSession([])) as bridge:
        assert bridge.counts() == (0, 0)


def test_shared_api_lock_prevents_parallel_queues(tmp_path):
    path = tmp_path / "global-api"
    with acquire_api_lock(path):
        with pytest.raises(BridgeError, match="in use"):
            acquire_api_lock(path)
    with acquire_api_lock(path):
        pass


def test_page_id_persisted_across_paginated_resume(tmp_path):
    path = tmp_path / 'page-identity.sqlite'
    first = FakeSession([{'query': {'recentchanges': [
        {'type': 'edit', 'revid': 12, 'pageid': 101, 'timestamp': '2026-11-01T01:00:00Z'},
        {'type': 'new', 'revid': 13, 'timestamp': '2026-11-01T01:01:00Z'},
    ]}, 'continue': {'continue': '-||', 'rccontinue': 'cursor-a'}}])
    with Bridge(path, 'enwiki', START, END, first, track_conflicts=True, page_ids=True) as bridge:
        assert not bridge.step()
        assert bridge.db.execute('SELECT revision_id,page_id FROM revisions ORDER BY revision_id').fetchall() == [
            (12, 101), (13, None)]
    second = FakeSession([{'query': {'recentchanges': [
        {'type': 'edit', 'revid': 14, 'pageid': 102, 'timestamp': '2026-11-01T02:00:00Z'}]}}])
    with Bridge(path, 'enwiki', START, END, second, track_conflicts=True, page_ids=True) as bridge:
        assert bridge.step()
        assert bridge.db.execute('SELECT revision_id,page_id FROM revisions ORDER BY revision_id').fetchall() == [
            (12, 101), (13, None), (14, 102)]
    assert second.requests[0][1]['params']['rccontinue'] == 'cursor-a'


@pytest.mark.parametrize('bad_page', [True, 0, -1, '101', 2**63])
def test_invalid_page_id_never_advances_cursor(tmp_path, bad_page):
    session = FakeSession([{'query': {'recentchanges': [
        {'type': 'edit', 'revid': 12, 'pageid': bad_page, 'timestamp': '2026-11-01T01:00:00Z'}]},
        'continue': {'continue': '-||', 'rccontinue': 'bad-page'}}])
    with Bridge(tmp_path / 'invalid-id.sqlite', 'enwiki', START, END, session, track_conflicts=True, page_ids=True) as bridge:
        with pytest.raises(BridgeError):
            bridge.step()
        assert bridge.db.execute('SELECT cursor,complete,missing FROM run').fetchone() == (None, 0, 0)
        assert bridge.counts() == (0, 0)


def test_page_id_stage_rejects_revision_id_outside_sqlite_integer_range(tmp_path):
    session = FakeSession([{'query': {'recentchanges': [
        {'type': 'edit', 'revid': 2**63, 'pageid': 101, 'timestamp': '2026-11-01T01:00:00Z'}]}}])
    with Bridge(tmp_path / 'invalid-revision.sqlite', 'enwiki', START, END, session, page_ids=True) as bridge:
        with pytest.raises(BridgeError):
            bridge.step()
        assert bridge.db.execute('SELECT cursor,complete,missing FROM run').fetchone() == (None, 0, 0)
        assert bridge.counts() == (0, 0)


def test_page_id_conflict_across_pages_keeps_cursor_and_persists_marker(tmp_path):
    path = tmp_path / 'conflicting-id.sqlite'
    session = FakeSession([
        {'query': {'recentchanges': [
            {'type': 'edit', 'revid': 12, 'pageid': 101, 'timestamp': '2026-11-01T01:00:00Z'}]},
         'continue': {'continue': '-||', 'rccontinue': 'cursor-a'}},
        {'query': {'recentchanges': [
            {'type': 'edit', 'revid': 12, 'pageid': 102, 'timestamp': '2026-11-01T01:00:00Z'}]},
         'continue': {'continue': '-||', 'rccontinue': 'cursor-b'}},
    ])
    with Bridge(path, 'enwiki', START, END, session, track_conflicts=True, page_ids=True) as bridge:
        assert not bridge.step()
        checkpoint = bridge.db.execute('SELECT cursor,complete,missing FROM run').fetchone()
        with pytest.raises(BridgeError):
            bridge.step()
        assert bridge.db.execute('SELECT cursor,complete,missing FROM run').fetchone() == checkpoint
        assert bridge.db.execute('SELECT revision_id,page_id FROM revisions').fetchall() == [(12, 101)]
        assert bridge.conflicted
    with Bridge(path, 'enwiki', START, END, FakeSession([]), track_conflicts=True, page_ids=True) as bridge:
        assert bridge.conflicted


def test_duplicate_can_fill_missing_page_id_without_duplicate_revision(tmp_path):
    session = FakeSession([{'query': {'recentchanges': [
        {'type': 'edit', 'revid': 12, 'timestamp': '2026-11-01T01:00:00Z'},
        {'type': 'edit', 'revid': 12, 'pageid': 101, 'timestamp': '2026-11-01T01:00:00Z'},
        {'type': 'edit', 'revid': 12, 'timestamp': '2026-11-01T01:00:00Z'},
    ]}}])
    with Bridge(tmp_path / 'fill-id.sqlite', 'enwiki', START, END, session, track_conflicts=True, page_ids=True) as bridge:
        assert bridge.step()
        assert bridge.counts() == (1, 0)
        assert bridge.db.execute('SELECT revision_id,page_id FROM revisions').fetchall() == [(12, 101)]


def test_page_id_conflict_within_page_never_applies_revision_rows(tmp_path):
    session = FakeSession([{'query': {'recentchanges': [
        {'type': 'edit', 'revid': 12, 'pageid': 101, 'timestamp': '2026-11-01T01:00:00Z'},
        {'type': 'edit', 'revid': 12, 'pageid': 102, 'timestamp': '2026-11-01T01:00:00Z'},
    ]}}])
    with Bridge(tmp_path / 'conflict-page.sqlite', 'enwiki', START, END, session, track_conflicts=True, page_ids=True) as bridge:
        with pytest.raises(BridgeError):
            bridge.step()
        assert bridge.counts() == (0, 0)
        assert bridge.db.execute('SELECT cursor,complete FROM run').fetchone() == (None, 0)
        assert bridge.conflicted


def test_page_id_conflict_is_durable_even_without_explicit_conflict_flag(tmp_path):
    path = tmp_path / 'tracked-id.sqlite'
    session = FakeSession([{'query': {'recentchanges': [
        {'type': 'edit', 'revid': 12, 'pageid': 101, 'timestamp': '2026-11-01T01:00:00Z'},
        {'type': 'edit', 'revid': 12, 'pageid': 102, 'timestamp': '2026-11-01T01:00:00Z'},
    ]}}])
    with Bridge(path, 'enwiki', START, END, session, page_ids=True) as bridge:
        with pytest.raises(BridgeError):
            bridge.step()
        assert bridge.conflicted
        assert not bridge.complete
    with Bridge(path, 'enwiki', START, END, FakeSession([]), page_ids=True) as bridge:
        assert bridge.conflicted


def test_existing_legacy_bridge_schema_remains_unchanged(tmp_path):
    path = tmp_path / 'legacy.sqlite'
    with sqlite3.connect(path) as db:
        db.executescript('''
            CREATE TABLE run(id INTEGER PRIMARY KEY, wiki TEXT, start TEXT, end TEXT,
                             cursor TEXT, complete INTEGER NOT NULL DEFAULT 0, missing INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE revisions(wiki TEXT, revision_id INTEGER, event_time TEXT, event_type TEXT,
                                   PRIMARY KEY(wiki,revision_id));
        ''')
        db.execute('INSERT INTO run(id,wiki,start,end) VALUES(1,?,?,?)',
                   ('enwiki', '2026-11-01T00:00:00Z', '2026-11-02T00:00:00Z'))
    session = FakeSession([{'query': {'recentchanges': [
        {'type': 'edit', 'revid': 12, 'pageid': 101, 'timestamp': '2026-11-01T01:00:00Z'}]}}])
    with Bridge(path, 'enwiki', START, END, session, track_conflicts=True) as bridge:
        assert bridge.step()
        assert [row[1] for row in bridge.db.execute('PRAGMA table_info(revisions)')] == [
            'wiki', 'revision_id', 'event_time', 'event_type']
        assert bridge.db.execute('SELECT revision_id FROM revisions').fetchall() == [(12,)]


def test_page_id_format_is_opt_in_and_incompatible_versions_fail_closed(tmp_path):
    legacy, modern = tmp_path / 'legacy.sqlite', tmp_path / 'modern.sqlite'
    with Bridge(legacy, 'enwiki', START, END, FakeSession([])) as bridge:
        assert bridge.db.execute('PRAGMA user_version').fetchone()[0] == 0
    with pytest.raises(BridgeError):
        Bridge(legacy, 'enwiki', START, END, FakeSession([]), page_ids=True)
    with Bridge(legacy, 'enwiki', START, END, FakeSession([])) as bridge:
        assert bridge.db.execute('PRAGMA user_version').fetchone()[0] == 0
        assert [r[1] for r in bridge.db.execute('PRAGMA table_info(revisions)')] == [
            'wiki', 'revision_id', 'event_time', 'event_type']
    with Bridge(modern, 'enwiki', START, END, FakeSession([]), page_ids=True) as bridge:
        assert bridge.db.execute('PRAGMA user_version').fetchone()[0] == 2
    with pytest.raises(BridgeError):
        Bridge(modern, 'enwiki', START, END, FakeSession([]))
