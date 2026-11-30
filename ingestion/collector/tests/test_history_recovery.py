import json
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from threading import Event, Thread, current_thread

import pytest

from ingestion.collector.app.history_recovery import RecoveryError, Registry, read_recovery_job

NOW = datetime(2026, 11, 27, tzinfo=timezone.utc)
START = NOW - timedelta(hours=2)
END = NOW - timedelta(hours=1)


def add(registry, **kwargs):
    values = dict(wiki="viwiki", start=START, end=END, kind="candidate", now=NOW)
    values.update(kwargs)
    return registry.add(**values)


def test_durable_intervals_deduplicate_utc_and_preserve_known_gap(tmp_path):
    path = tmp_path / "registry.sqlite"
    with Registry(path) as registry:
        first = add(registry)
        assert add(registry, start=START.astimezone(timezone(timedelta(hours=7))),
                   known_gap=True) == first
        second = add(registry, start=START + timedelta(minutes=1))
        assert second != first
        assert registry.db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert registry.db.execute("PRAGMA synchronous").fetchone()[0] == 2
    with Registry(path) as registry:
        assert len(registry.jobs()) == 2
        assert registry.job(first)["coverage"] == "gap"
        assert add(registry) == first
        assert registry.job(first)["coverage"] == "gap"


@pytest.mark.parametrize("changes", [
    {"start": START.replace(tzinfo=None)}, {"end": START}, {"end": NOW + timedelta(seconds=1)},
    {"wiki": "otherwiki"}, {"kind": "private payload"},
])
def test_reject_invalid_scope_without_persisting(tmp_path, changes):
    with Registry(tmp_path / "registry.sqlite") as registry:
        with pytest.raises(ValueError):
            add(registry, **changes)
        assert registry.jobs() == []


def test_second_writer_fails_and_interrupted_claim_is_requeued(tmp_path):
    path = tmp_path / "registry.sqlite"
    with Registry(path) as registry:
        job_id = add(registry)
        assert registry.claim(NOW)["id"] == job_id
        with pytest.raises(RecoveryError):
            Registry(path)
    with Registry(path) as registry:
        assert registry.job(job_id)["status"] == "queued"
        assert registry.job(job_id)["coverage"] == "unverified"


def test_foreign_sqlite_is_not_reinitialized(tmp_path):
    path = tmp_path / "foreign.sqlite"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE keep(value)")
        db.execute("INSERT INTO keep VALUES(42)")
    with pytest.raises(RecoveryError):
        Registry(path)
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT * FROM keep").fetchall() == [(42,)]


def test_registry_v1_migrates_to_v2_with_stable_identity_and_preserved_jobs(tmp_path):
    path = tmp_path / "registry.sqlite"
    with sqlite3.connect(path) as db:
        db.executescript("""
            PRAGMA application_id=1464881746;
            PRAGMA user_version=1;
            CREATE TABLE jobs (
                id INTEGER PRIMARY KEY, wiki TEXT NOT NULL, start TEXT NOT NULL, end TEXT NOT NULL,
                kind TEXT NOT NULL, coverage TEXT NOT NULL, route TEXT NOT NULL, status TEXT NOT NULL,
                failures INTEGER NOT NULL DEFAULT 0, next_attempt TEXT NOT NULL, checked_at TEXT NOT NULL,
                error_code TEXT, rows INTEGER, missing INTEGER, snapshot_file TEXT, snapshot_id TEXT,
                UNIQUE(wiki,start,end,kind)
            );
            INSERT INTO jobs(id,wiki,start,end,kind,coverage,route,status,next_attempt,checked_at,rows,missing)
            VALUES(7,'viwiki','2026-11-26T22:00:00.000000Z','2026-11-26T23:00:00.000000Z',
                   'candidate','unverified','recentchanges','completed',
                   '2026-11-27T00:00:00.000000Z','2026-11-27T00:00:00.000000Z',1,0);
        """)

    with Registry(path) as registry:
        first_identity = registry.registry_id
        assert registry.db.execute("PRAGMA user_version").fetchone()[0] == 2
        assert registry.job(7)["status"] == "completed"

    with Registry(path) as registry:
        assert registry.registry_id == first_identity
        assert registry.job(7)["rows"] == 1
    assert read_recovery_job(path, 7)["registry_id"] == first_identity


def test_new_registry_persists_one_stable_identity_before_enabling_wal(tmp_path):
    path = tmp_path / "registry.sqlite"
    with Registry(path) as registry:
        identity = registry.registry_id
        assert registry.db.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        assert registry.db.execute("SELECT COUNT(*) FROM registry_meta").fetchone()[0] == 1

    with Registry(path) as registry:
        assert registry.registry_id == identity


def test_read_only_registry_rejects_noncanonical_or_duplicate_v2_identity(tmp_path):
    path = tmp_path / "registry.sqlite"
    with Registry(path) as registry:
        job_id = add(registry)
    with sqlite3.connect(path) as db:
        db.execute("INSERT INTO registry_meta(key,value) VALUES('extra','value')")

    with pytest.raises(ValueError, match="registry"):
        read_recovery_job(path, job_id)


def test_completed_job_never_promotes_coverage(tmp_path):
    with Registry(tmp_path / "registry.sqlite") as registry:
        job_id = add(registry, known_gap=True)
        registry.claim(NOW)
        registry.finish(job_id, status="completed", now=NOW, rows=0)
        assert registry.job(job_id)["coverage"] == "gap"
        assert registry.claim(NOW) is None


def test_runtime_resume_handoff_requires_explicit_fallback(tmp_path):
    with Registry(tmp_path / "registry.sqlite") as registry:
        sse_id = add(registry, kind="checkpoint")
        kafka_id = add(registry, kind="offset")
        assert registry.claim(NOW) is None
        assert registry.job(sse_id)["error_code"] == "collector_resume_required"
        assert registry.job(kafka_id)["error_code"] == "downstream_resume_required"
        registry.fallback(kafka_id, NOW)
        assert registry.claim(NOW)["id"] == kafka_id
        assert registry.job(sse_id)["status"] == "waiting"
        assert registry.job(kafka_id)["coverage"] == "unverified"


def test_checkpoint_import_reads_observations_without_cursor_or_ack_inference(tmp_path, monkeypatch):
    from ingestion.collector.app.checkpoint import Checkpoint

    path = tmp_path / "checkpoint.sqlite"
    monkeypatch.setattr("ingestion.collector.app.checkpoint.utc_now", lambda: START.isoformat())
    checkpoint = Checkpoint(path, source="source", broker="broker", topic="topic", run_id="run")
    checkpoint.save("sensitive-resume-token")
    checkpoint.close()
    monkeypatch.setattr("ingestion.collector.app.checkpoint.utc_now", lambda: END.isoformat())
    checkpoint = Checkpoint(path, source="source", broker="broker", topic="topic", run_id="run")
    checkpoint.close()
    before = path.read_bytes()
    with Registry(tmp_path / "registry.sqlite") as registry:
        registry.import_checkpoint(path, "viwiki", NOW)
        registry.import_checkpoint(path, "viwiki", NOW)
        jobs = registry.jobs()
        assert len(jobs) == 2
        assert {job["kind"] for job in jobs} == {"checkpoint", "heartbeat"}
        assert {job["coverage"] for job in jobs} == {"unverified"}
    assert path.read_bytes() == before
    assert b"sensitive-resume-token" not in (tmp_path / "registry.sqlite").read_bytes()


def test_checkpoint_disconnect_window_includes_backoff_heartbeats(tmp_path, monkeypatch):
    from ingestion.collector.app.checkpoint import Checkpoint

    path = tmp_path / "checkpoint.sqlite"
    monkeypatch.setattr("ingestion.collector.app.checkpoint.utc_now", lambda: START.isoformat())
    checkpoint = Checkpoint(path, source="source", broker="broker", topic="topic", run_id="run")
    checkpoint.observe("disconnected")
    monkeypatch.setattr("ingestion.collector.app.checkpoint.utc_now", lambda: END.isoformat())
    checkpoint.heartbeat()
    checkpoint.observe("connected")
    checkpoint.close()
    with Registry(tmp_path / "registry.sqlite") as registry:
        registry.import_checkpoint(path, "viwiki", END)
        job = registry.jobs()[0]
        assert datetime.fromisoformat(job["start"]) == START
        assert datetime.fromisoformat(job["end"]) == END


def test_checkpoint_import_rejects_missing_or_invalid_input_atomically(tmp_path):
    with Registry(tmp_path / "registry.sqlite") as registry:
        with pytest.raises(RecoveryError):
            registry.import_checkpoint(tmp_path / "missing.sqlite", "viwiki", NOW)
        assert not (tmp_path / "missing.sqlite").exists()
        path = tmp_path / "invalid.sqlite"
        with sqlite3.connect(path) as db:
            db.execute("PRAGMA user_version=1")
            db.execute("CREATE TABLE state(heartbeat_at)")
            db.execute("INSERT INTO state VALUES(?)", (NOW.isoformat(),))
            db.execute("CREATE TABLE observations(id,kind,observed_at,previous_heartbeat_at)")
            db.executemany("INSERT INTO observations VALUES(?,?,?,?)", [
                (1, "restart", END.isoformat(), START.isoformat()),
                (2, "restart", "bad timestamp", START.isoformat()),
            ])
        with pytest.raises(RecoveryError):
            registry.import_checkpoint(path, "viwiki", NOW)
        assert registry.jobs() == []


class Session:
    def __init__(self, pages):
        self.pages = iter(pages)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append(kwargs["params"])
        page = next(self.pages)
        if isinstance(page, Exception):
            raise page

        class Response:
            def raise_for_status(self):
                pass

            def json(self):
                return page

        return Response()


def step(registry, session, now=NOW):
    from ingestion.collector.app.history_recovery import work_step

    return work_step(registry, session, registry.path.parent, clock=lambda: now,
                     sleep=lambda _: None)


def test_bridge_page_resume_after_worker_restart_is_idempotent(tmp_path, monkeypatch):
    monkeypatch.setattr("ingestion.collector.app.history_bridge.utc_now", lambda: NOW)
    path = tmp_path / "registry.sqlite"
    first = Session([{"query": {"recentchanges": [
        {"type": "edit", "revid": 42, "timestamp": START.isoformat(), "user": "private-field"},
    ]}, "continue": {"continue": "-||", "rccontinue": "private-token"}}])
    with Registry(path) as registry:
        job_id = add(registry)
        assert step(registry, first)["status"] == "queued"
    second = Session([{"query": {"recentchanges": [
        {"type": "edit", "revid": 42, "timestamp": START.isoformat()},
        {"type": "new", "revid": 43, "timestamp": END.isoformat()},
    ]}}])
    with Registry(path) as registry:
        job = step(registry, second)
        assert second.calls[0]["rccontinue"] == "private-token"
        assert job["id"] == job_id
        assert (job["status"], job["coverage"], job["rows"]) == ("completed", "unverified", 1)
        assert step(registry, Session([])) is None
    assert b"private-field" not in b"".join(file.read_bytes() for file in tmp_path.rglob("*.sqlite"))


def test_retry_after_is_durable_bounded_and_does_not_advance_bridge(tmp_path, monkeypatch):
    import requests

    monkeypatch.setattr("ingestion.collector.app.history_bridge.utc_now", lambda: NOW)
    response = requests.Response()
    response.status_code = 429
    response.headers["Retry-After"] = "600"
    error = requests.HTTPError("private error text", response=response)
    path = tmp_path / "registry.sqlite"
    with Registry(path) as registry:
        job_id = add(registry)
        job = step(registry, Session([error]))
        assert (job["status"], job["failures"]) == ("retry", 1)
    with Registry(path) as registry:
        assert step(registry, Session([]), NOW + timedelta(seconds=599)) is None
        for attempt in range(2, 6):
            due = datetime.fromisoformat(registry.job(job_id)["next_attempt"])
            job = step(registry, Session([error]), due)
        assert (job["status"], job["failures"], job["coverage"]) == ("failed", 5, "unverified")
        assert job["error_code"] == "source_error"
    assert b"private error text" not in path.read_bytes()


def test_expired_queue_waits_for_snapshot_without_api_call(tmp_path):
    with Registry(tmp_path / "registry.sqlite") as registry:
        job_id = add(registry)
        job = step(registry, Session([]), NOW + timedelta(days=30))
        assert job["id"] == job_id
        assert (job["status"], job["route"], job["error_code"]) == (
            "waiting", "snapshot", "snapshot_required")
        assert job["coverage"] == "unverified"


def test_api_lock_contention_preserves_retry_budget(tmp_path):
    from ingestion.collector.app.history_bridge import acquire_api_lock

    with Registry(tmp_path / "registry.sqlite") as registry:
        add(registry)
        with acquire_api_lock(tmp_path / ".wikipulse-wikimedia-api"):
            job = step(registry, Session([]))
        assert (job["status"], job["error_code"], job["failures"]) == ("retry", "api_busy", 0)


def test_old_interval_reuses_snapshot_extractor_without_promoting_coverage(tmp_path):
    import bz2

    path = tmp_path / "2026-10.viwiki.2026.tsv.bz2"
    fields = [""] * 78
    fields[0], fields[2], fields[3], fields[4] = "viwiki", "revision", "create", "2026-09-01 01:00:00"
    fields[28], fields[60], fields[70] = "7", "42", "false"
    with bz2.open(path, "wt", encoding="utf-8") as stream:
        stream.write("\t".join(fields) + "\n")
    with Registry(tmp_path / "registry.sqlite") as registry:
        job_id = add(registry, start=stamp_for_test("2026-09-01T00:00:00Z"),
                     end=stamp_for_test("2026-09-02T00:00:00Z"))
        assert registry.job(job_id)["status"] == "waiting"
        registry.attach_snapshot(job_id, path, "2026-10", NOW)
        job = step(registry, Session([]))
        assert (job["status"], job["coverage"], job["rows"], job["snapshot_id"]) == (
            "completed", "unverified", 1, "2026-10")


def stamp_for_test(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def test_manual_retry_preserves_job_identity_gap_and_backoff_progress(tmp_path, monkeypatch):
    import requests

    monkeypatch.setattr("ingestion.collector.app.history_bridge.utc_now", lambda: NOW)
    with Registry(tmp_path / "registry.sqlite") as registry:
        job_id = add(registry, known_gap=True)
        for attempt in range(5):
            due = datetime.fromisoformat(registry.job(job_id)["next_attempt"])
            step(registry, Session([requests.ConnectionError("private")]), due)
        assert registry.job(job_id)["status"] == "failed"
        registry.retry(job_id, due)
        job = step(registry, Session([]), due)
        assert job["error_code"] == "api_busy"
        due = datetime.fromisoformat(job["next_attempt"])
        job = step(registry, Session([{"query": {"recentchanges": []}}]), due)
        assert (job["id"], job["status"], job["coverage"], job["rows"]) == (
            job_id, "completed", "gap", 0)
        assert len(registry.jobs()) == 1


def test_process_exit_after_source_commit_recovers_without_refetch(tmp_path):
    path = tmp_path / "registry.sqlite"
    script = f"""
import os
from datetime import datetime
from types import SimpleNamespace
from ingestion.collector.app.history_recovery import Registry, work_step
import ingestion.collector.app.history_bridge as bridge
now = datetime.fromisoformat({NOW.isoformat()!r})
bridge.utc_now = lambda: now
page = {{"query": {{"recentchanges": [{{"type": "edit", "revid": 42,
    "timestamp": {START.isoformat()!r}}}]}}}}
response = SimpleNamespace(raise_for_status=lambda: None, json=lambda: page)
session = SimpleNamespace(get=lambda *args, **kwargs: response)
with Registry({str(path)!r}) as registry:
    registry.add("viwiki", datetime.fromisoformat({START.isoformat()!r}),
                 datetime.fromisoformat({END.isoformat()!r}), "candidate", now)
    registry.finish = lambda *args, **kwargs: os._exit(91)
    work_step(registry, session, registry.path.parent, clock=lambda: now, sleep=lambda _: None)
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert result.returncode == 91, result.stderr
    with Registry(path) as registry:
        job = step(registry, Session([]))
        assert (job["status"], job["rows"], job["coverage"]) == ("completed", 1, "unverified")


def test_snapshot_cannot_complete_job_spanning_another_partition(tmp_path):
    source = tmp_path / "2026-10.enwiki.2026-09.tsv.bz2"
    source.write_bytes(b"not read")
    with Registry(tmp_path / "registry.sqlite") as registry:
        job_id = add(registry, wiki="enwiki", start=stamp_for_test("2026-09-01T00:00:00Z"),
                     end=stamp_for_test("2026-10-02T00:00:00Z"))
        with pytest.raises(ValueError):
            registry.attach_snapshot(job_id, source, "2026-10", NOW)
        assert registry.job(job_id)["status"] == "waiting"


def test_active_checkpoint_import_fails_without_creating_jobs(tmp_path):
    from ingestion.collector.app.checkpoint import Checkpoint

    checkpoint = Checkpoint(tmp_path / "checkpoint.sqlite", source="source", broker="broker",
                            topic="topic", run_id="run")
    try:
        with Registry(tmp_path / "registry.sqlite") as registry:
            with pytest.raises(RecoveryError):
                registry.import_checkpoint(tmp_path / "checkpoint.sqlite", "viwiki", NOW)
            assert registry.jobs() == []
    finally:
        checkpoint.close()


def test_cli_is_idempotent_and_omits_local_paths(tmp_path):
    command = [sys.executable, "-m", "ingestion.collector.app.history_recovery",
               "--db", str(tmp_path / "registry.sqlite")]
    arguments = ["add", "--wiki", "viwiki", "--start", START.isoformat(),
                 "--end", END.isoformat(), "--kind", "offset"]
    for attempt in range(2):
        result = subprocess.run(command + arguments, capture_output=True, text=True)
        assert result.returncode == 0, result.stderr
        jobs = json.loads(result.stdout)
        assert len(jobs) == 1
        assert (jobs[0]["route"], jobs[0]["status"], jobs[0]["coverage"]) == (
            "kafka", "waiting", "unverified")
        assert "snapshot_file" not in jobs[0]
        assert str(tmp_path) not in result.stdout
    result = subprocess.run(command + ["checkpoint", "--wiki", "viwiki", "--file",
                                      str(tmp_path / "private.sqlite")],
                            capture_output=True, text=True)
    assert result.returncode == 1
    assert result.stderr == "recovery command failed; state preserved\n"


def test_checkpoint_timestamp_and_write_are_serialized_with_reporter(tmp_path, monkeypatch):
    from ingestion.collector.app.checkpoint import Checkpoint

    monkeypatch.setattr("ingestion.collector.app.checkpoint.utc_now", lambda: START.isoformat())
    path = tmp_path / "checkpoint.sqlite"
    checkpoint = Checkpoint(path, source="source", broker="broker", topic="topic", run_id="run")
    captured, release, heartbeat_done = Event(), Event(), Event()

    def clock():
        if current_thread().name == "observer":
            captured.set()
            assert release.wait(5)
            return END.isoformat()
        return (END + timedelta(seconds=1)).isoformat()

    def heartbeat():
        checkpoint.heartbeat()
        heartbeat_done.set()

    monkeypatch.setattr("ingestion.collector.app.checkpoint.utc_now", clock)
    observer = Thread(target=lambda: checkpoint.observe("disconnected"), name="observer")
    observer.start()
    assert captured.wait(5)
    reporter = Thread(target=heartbeat)
    reporter.start()
    heartbeat_done.wait(0.5)
    release.set()
    observer.join(5)
    reporter.join(5)
    assert not observer.is_alive() and not reporter.is_alive()
    checkpoint.close()
    with Registry(tmp_path / "registry.sqlite") as registry:
        registry.import_checkpoint(path, "viwiki", NOW)
        assert {job["coverage"] for job in registry.jobs()} == {"unverified"}


def test_truncated_snapshot_exhausts_retry_budget_across_restarts(tmp_path):
    import bz2

    source = tmp_path / "2026-10.viwiki.2026.tsv.bz2"
    fields = [""] * 78
    fields[0], fields[2], fields[3], fields[4] = "viwiki", "revision", "create", "2026-09-01 01:00:00"
    fields[28], fields[60], fields[70] = "7", "42", "false"
    source.write_bytes(bz2.compress(("\t".join(fields) + "\n").encode())[:-10])
    path = tmp_path / "registry.sqlite"
    with Registry(path) as registry:
        job_id = add(registry, start=stamp_for_test("2026-09-01T00:00:00Z"),
                     end=stamp_for_test("2026-09-02T00:00:00Z"))
        registry.attach_snapshot(job_id, source, "2026-10", NOW)
    for attempt in range(5):
        with Registry(path) as registry:
            due = datetime.fromisoformat(registry.job(job_id)["next_attempt"])
            job = step(registry, Session([]), due)
    assert (job["status"], job["failures"], job["coverage"]) == ("failed", 5, "unverified")


def test_finished_bridge_is_reclaimed_even_after_retention_boundary(tmp_path, monkeypatch):
    from ingestion.collector.app.history_bridge import Bridge

    path = tmp_path / "registry.sqlite"
    with Registry(path) as registry:
        job_id = add(registry)
        registry.claim(NOW)
        output_dir = tmp_path / "registry-staging"
        output_dir.mkdir()
        with Bridge(output_dir / f"job-{job_id}-recentchanges.sqlite", "viwiki", START, END,
                    Session([{"query": {"recentchanges": []}}])) as bridge:
            monkeypatch.setattr("ingestion.collector.app.history_bridge.utc_now", lambda: NOW)
            bridge.step()
    with Registry(path) as registry:
        job = step(registry, Session([]), NOW + timedelta(days=30))
        assert (job["status"], job["rows"], job["coverage"]) == ("completed", 0, "unverified")


def test_retry_after_blocks_other_jobs_and_registries_on_shared_api_lock(tmp_path, monkeypatch):
    import requests

    monkeypatch.setattr("ingestion.collector.app.history_bridge.utc_now", lambda: NOW)
    response = requests.Response()
    response.status_code = 429
    response.headers["Retry-After"] = "600"
    with Registry(tmp_path / "first.sqlite") as registry:
        add(registry)
        step(registry, Session([requests.HTTPError(response=response)]))
        add(registry, end=END + timedelta(minutes=1))
        job = step(registry, Session([]))
        assert (job["status"], job["failures"], job["error_code"]) == ("retry", 0, "api_busy")
    with Registry(tmp_path / "second.sqlite") as registry:
        add(registry)
        job = step(registry, Session([]))
        assert (job["status"], job["error_code"]) == ("retry", "api_busy")
        job = step(registry, Session([{"query": {"recentchanges": []}}]),
                   NOW + timedelta(seconds=600))
        assert job["status"] == "completed"


def test_cli_truncated_source_is_sanitized_and_does_not_block_next_job(tmp_path):
    import bz2

    fields = [""] * 78
    fields[0], fields[2], fields[3], fields[4] = "viwiki", "revision", "create", "2026-09-01 01:00:00"
    fields[28], fields[60], fields[70] = "7", "42", "false"
    compressed = bz2.compress(("\t".join(fields) + "\n").encode())
    bad_dir, good_dir = tmp_path / "bad", tmp_path / "good"
    bad_dir.mkdir()
    good_dir.mkdir()
    bad, good = (directory / "2026-10.viwiki.2026.tsv.bz2" for directory in (bad_dir, good_dir))
    bad.write_bytes(compressed[:-10])
    good.write_bytes(compressed)
    path = tmp_path / "registry.sqlite"
    with Registry(path) as registry:
        for day, source in [(1, bad), (2, good)]:
            job_id = add(registry, start=datetime(2026, 9, day, tzinfo=timezone.utc),
                         end=datetime(2026, 9, day + 1, tzinfo=timezone.utc))
            registry.attach_snapshot(job_id, source, "2026-10", NOW)
    result = subprocess.run([sys.executable, "-m", "ingestion.collector.app.history_recovery",
                             "--db", str(path), "run", "--steps", "2", "--api-lock-dir", str(tmp_path)],
                            capture_output=True, text=True)
    assert result.returncode == 0 and result.stderr == ""
    first, second = json.loads(result.stdout)
    assert (first["status"], first["failures"], first["error_code"]) == ("retry", 1, "source_error")
    assert (second["status"], second["coverage"]) == ("completed", "unverified")
