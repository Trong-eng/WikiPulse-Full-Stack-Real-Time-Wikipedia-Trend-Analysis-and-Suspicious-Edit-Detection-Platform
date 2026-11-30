import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from ingestion.collector.app.history_export import export_parquet
from ingestion.collector.app.history_merge import merge_bundles

START = "2026-10-31T12:00:00Z"
END = "2026-11-03T06:00:00Z"


def test_history_pages_uses_versioned_daily_index(monkeypatch, settings, selected, tmp_path):
    path = tmp_path / "pages.sqlite"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT)")
        db.executemany("INSERT INTO metadata VALUES (?,?)", {
            "wiki": "viwiki", "dataset_version": selected["version_id"],
            "publication_start": START, "publication_end": END,
        }.items())
        db.execute("CREATE TABLE daily_totals(day TEXT PRIMARY KEY, with_page INTEGER, without_page INTEGER)")
        db.executemany("INSERT INTO daily_totals VALUES (?,?,?)", [
            ("2026-10-31", 1, 0), ("2026-11-01", 1, 1),
            ("2026-11-02", 0, 0), ("2026-11-03", 1, 0),
        ])
        db.execute("CREATE TABLE daily_pages(day TEXT, page_id INTEGER, revision_count INTEGER, PRIMARY KEY(day,page_id))")
        db.executemany("INSERT INTO daily_pages VALUES (?,?,?)", [
            ("2026-10-31", 10, 1), ("2026-11-01", 20, 1),
            ("2026-11-03", 40, 1),
        ])
    monkeypatch.setenv("HISTORY_PAGE_INDEXES", json.dumps({"viwiki": str(path)}))
    with client(monkeypatch, settings, selected) as connection:
        response = connection.get("/api/v1/history/pages", params={"wiki": "viwiki", "start": START, "end": END})
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["dataset_version"] == selected["version_id"]
        assert body["total_revision_count"] == 4
        assert body["indexed_revision_count"] == 3
        assert body["missing_page_id_count"] == 1
        assert body["data"] == [{"page_id": n, "revision_count": 1} for n in (10, 20, 40)]
        assert body["coverage"] == "unverified"
        assert connection.get("/api/v1/history/pages", params={"wiki": "viwiki", "start": "2026-11-01T01:00:00Z", "end": END}).status_code == 422
    with sqlite3.connect(path) as db:
        db.execute("UPDATE metadata SET value='wrong' WHERE key='dataset_version'")
    with client(monkeypatch, settings, selected) as connection:
        assert connection.get("/api/v1/history/pages", params={"wiki": "viwiki", "start": START, "end": END}).status_code == 503


def test_opt_in_rollup_exact_ranking_concurrency_and_tamper_fail_closed(monkeypatch, settings, selected, tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    from ingestion.collector.app.history_page_index import build_index
    from ingestion.collector.app.history_page_rollup import build_rollup

    source = tmp_path / 'pages.sqlite'
    sidecar = tmp_path / 'rollup.sqlite'
    version = selected['version_id']
    build_index(selected['directory'], source, wiki='viwiki', version=version)
    source_sha = hashlib.sha256(source.read_bytes()).hexdigest()
    result = build_rollup(source, sidecar, wiki='viwiki', version=version, expected_source_sha256=source_sha)
    monkeypatch.setenv('HISTORY_PAGE_INDEXES', json.dumps({'viwiki': str(source)}))
    monkeypatch.setenv('HISTORY_PAGE_ROLLUPS', json.dumps({'viwiki': {
        'path': str(sidecar), 'source_sha256': source_sha, 'rollup_sha256': result['sha256']}}))
    params = {'wiki': 'viwiki', 'start': START, 'end': END}
    with client(monkeypatch, settings, selected) as connection:
        # The initial validation hashes both files at startup, not every request.
        monkeypatch.setattr('ingestion.collector.app.history_page_rollup._digest',
                            lambda *_: pytest.fail('must not rehash per request'))
        def get_ranking(_):
            response = connection.get('/api/v1/history/pages', params=params)
            assert response.status_code == 200, response.text
            return response.json()['data']
        with ThreadPoolExecutor(max_workers=4) as pool:
            rows = list(pool.map(get_ranking, range(8)))
        assert all(row == [{'page_id': n, 'revision_count': 1} for n in (10, 20, 30, 40)] for row in rows)
        with sidecar.open('ab') as handle:
            handle.write(b'x')
        response = connection.get('/api/v1/history/pages', params=params)
        assert response.status_code == 503
        assert response.json()['detail']['source'] == 'page_index'


def test_invalid_opt_in_rollup_never_falls_back_to_daily(monkeypatch, settings, selected, tmp_path):
    from ingestion.collector.app.history_page_index import build_index

    source = tmp_path / 'pages.sqlite'
    build_index(selected['directory'], source, wiki='viwiki', version=selected['version_id'])
    monkeypatch.setenv('HISTORY_PAGE_INDEXES', json.dumps({'viwiki': str(source)}))
    monkeypatch.setenv('HISTORY_PAGE_ROLLUPS', json.dumps({'viwiki': {
        'path': str(tmp_path / 'missing.sqlite'), 'source_sha256': '0' * 64, 'rollup_sha256': '0' * 64}}))
    with client(monkeypatch, settings, selected) as connection:
        response = connection.get('/api/v1/history/pages', params={'wiki': 'viwiki', 'start': START, 'end': END})
        assert response.status_code == 503
        assert connection.get('/api/v1/history/revisions?wiki=viwiki').status_code == 200


def test_malformed_rollup_config_only_blocks_page_ranking(monkeypatch, settings, selected):
    monkeypatch.setenv('HISTORY_PAGE_ROLLUPS', 'invalid-json')
    with client(monkeypatch, settings, selected) as connection:
        response = connection.get('/api/v1/history/pages', params={'wiki': 'viwiki', 'start': START, 'end': END})
        assert response.status_code == 503
        assert connection.get('/api/v1/history/revisions?wiki=viwiki').status_code == 200


def test_history_serving_capacity_targets_24_months():
    from api.app import history

    assert history.MAX_HISTORY_MONTHS == 24
    assert history.MAX_REVISION_ROWS == 180_000_000
    assert history.MAX_OBSERVATION_ROWS == 360_000_000
    assert history.MAX_PARQUET_BYTES == 32 * 1024 * 1024 * 1024
    assert history.MAX_DAILY_ROWS == 800


def test_history_window_allows_24_calendar_months_and_rejects_more():
    from datetime import datetime, timezone

    from fastapi import HTTPException

    from api.app.history import window

    start = datetime(2024, 2, 29, tzinfo=timezone.utc)
    assert window(start, datetime(2026, 2, 28, tzinfo=timezone.utc))[1].day == 28
    with pytest.raises(HTTPException) as exc:
        window(start, datetime(2026, 3, 1, tzinfo=timezone.utc))
    assert exc.value.status_code == 422


def publication(root, coverage=()):
    root.mkdir(exist_ok=True)
    source = root / "source.sqlite"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT, "
                   "page_id INTEGER, source_revision_time TEXT)")
        db.executemany("INSERT INTO revisions VALUES ('viwiki',?,?,?,NULL)", [
            (1, "2026-10-31T13:00:00Z", 10), (2, "2026-11-01T05:30:00Z", 20),
            (3, "2026-11-01T06:30:00Z", 30), (4, "2026-11-03T01:00:00Z", 40)])
        db.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
        db.executemany("INSERT INTO metadata VALUES (?,?)", {
            "wiki": "viwiki", "start_utc": START, "end_utc": END,
            "snapshot": "2026-10", "source_file": "2026-10.viwiki.2026.tsv.bz2"}.items())
    export_parquet(source, root / "bundle", "snapshot")
    result = merge_bundles([root / "bundle"], root / "published", wiki="viwiki",
                           start=START, end=END, t0="2026-11-02T00:00:00Z", coverage=coverage)
    return {"directory": str(root / "published" / result["version_id"]),
            "version_id": result["version_id"], "dataset_kind": "replay_fixture"}


@pytest.fixture
def selected(tmp_path):
    return publication(tmp_path / "fixture")


def test_publication_cache_hint_preserves_verified_copy(monkeypatch, selected):
    from api.app import history

    monkeypatch.delenv("HISTORY_COPY_DROP_CACHE", raising=False)
    baseline = history.Publication("viwiki", selected)
    calls = []
    monkeypatch.setattr(history.os, "POSIX_FADV_DONTNEED", 4, raising=False)
    monkeypatch.setattr(history.os, "posix_fadvise", lambda fd, offset, length, advice:
                        calls.append((offset, length, advice)), raising=False)
    monkeypatch.setenv("HISTORY_COPY_DROP_CACHE", "1")
    original = history.Publication._load

    def check_copies(self, directory, wiki, selection):
        source = Path(selection["directory"])
        for path in directory.iterdir():
            assert hashlib.sha256(path.read_bytes()).digest() == hashlib.sha256((source / path.name).read_bytes()).digest()
        return original(self, directory, wiki, selection)

    monkeypatch.setattr(history.Publication, "_load", check_copies)
    hinted = history.Publication("viwiki", selected)
    assert hinted.days == baseline.days and hinted.metadata == baseline.metadata
    assert sorted(calls) == sorted((0, p.stat().st_size, 4) for p in Path(selected["directory"]).iterdir())


def test_publication_cache_hint_ranges_cover_each_copied_block(monkeypatch, selected):
    from api.app import history

    target = Path(selected["directory"]) / "revisions.parquet"
    with target.open("ab") as stream:
        stream.write(b"x" * (1024 * 1024 + 7))
    calls = []
    monkeypatch.setenv("HISTORY_COPY_DROP_CACHE", "1")
    monkeypatch.setattr(history.os, "POSIX_FADV_DONTNEED", 4, raising=False)
    monkeypatch.setattr(history.os, "posix_fadvise", lambda fd, offset, length, advice:
                        calls.append((offset, length)), raising=False)
    def check_snapshot(self, directory, wiki, selection):
        assert (directory / target.name).read_bytes() == target.read_bytes()
    monkeypatch.setattr(history.Publication, "_load", check_snapshot)
    history.Publication("viwiki", selected)
    assert (0, 1024 * 1024) in calls
    assert (1024 * 1024, target.stat().st_size - 1024 * 1024) in calls


@pytest.mark.parametrize("mode", ["disabled", "missing", "unsupported"])
def test_publication_cache_hint_is_optional(monkeypatch, selected, mode):
    from api.app import history

    if mode == "disabled":
        monkeypatch.delenv("HISTORY_COPY_DROP_CACHE", raising=False)
        monkeypatch.setattr(history.os, "posix_fadvise", lambda *args: pytest.fail("hint should be disabled"), raising=False)
    else:
        monkeypatch.setenv("HISTORY_COPY_DROP_CACHE", "1")
        if mode == "missing":
            monkeypatch.delattr(history.os, "posix_fadvise", raising=False)
        else:
            monkeypatch.setattr(history.os, "POSIX_FADV_DONTNEED", 4, raising=False)
            def unsupported(*args):
                raise OSError("unsupported")
            monkeypatch.setattr(history.os, "posix_fadvise", unsupported, raising=False)
    assert len(history.Publication("viwiki", selected).days) > 0


def test_publication_cache_hint_keeps_source_mutation_detection(monkeypatch, selected):
    from api.app import history

    monkeypatch.setenv("HISTORY_COPY_DROP_CACHE", "1")
    monkeypatch.setattr(history.os, "POSIX_FADV_DONTNEED", 4, raising=False)
    changed = []
    def mutate_once(*args):
        if not changed:
            changed.append(True)
            path = Path(selected["directory"]) / "counts.parquet"
            with path.open("ab") as stream:
                stream.write(b"x")
    monkeypatch.setattr(history.os, "posix_fadvise", mutate_once, raising=False)
    with pytest.raises(ValueError):
        history.Publication("viwiki", selected)
    assert changed


def test_publication_cache_hint_keeps_checksum_verification(monkeypatch, selected):
    from api.app import history

    monkeypatch.setenv("HISTORY_COPY_DROP_CACHE", "1")
    monkeypatch.setattr(history.os, "POSIX_FADV_DONTNEED", 4, raising=False)
    monkeypatch.setattr(history.os, "posix_fadvise", lambda *args: None, raising=False)
    rewrite_manifest(selected, lambda manifest: manifest["files"]["counts.parquet"].__setitem__("sha256", "0" * 64))
    with pytest.raises(ValueError, match="checksum"):
        history.Publication("viwiki", selected)


@pytest.mark.parametrize("defect", ["checksum", "schema", "summary"])
def test_real_verifier_failure_removes_private_snapshot(monkeypatch, settings, selected, tmp_path, defect):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from api.app import history

    if defect == "schema":
        path = Path(selected["directory"]) / "observations.parquet"
        pq.write_table(pa.table({"unexpected": [1]}), path)
        rewrite_manifest(selected, lambda manifest: manifest["files"].__setitem__(
            path.name, {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "rows": 1}))
    elif defect == "checksum":
        rewrite_manifest(selected, lambda manifest: manifest["files"]["counts.parquet"].__setitem__(
            "sha256", "0" * 64))
    else:
        rewrite_manifest(selected, lambda manifest: manifest["summary"].__setitem__("revision_count", 999))
    original = history.tempfile.TemporaryDirectory
    snapshots = []

    def temporary_snapshot(*args, **kwargs):
        kwargs["dir"] = tmp_path
        snapshot = original(*args, **kwargs)
        snapshots.append(Path(snapshot.name))
        return snapshot

    monkeypatch.setattr(history.tempfile, "TemporaryDirectory", temporary_snapshot)
    with client(monkeypatch, settings, selected) as connection:
        response = connection.get("/api/v1/history/revisions?wiki=viwiki")
        assert response.status_code == 503
        assert response.json()["detail"]["code"] == "DEPENDENCY_UNAVAILABLE"
        assert connection.get("/health").status_code == 200
    assert len(snapshots) == 1 and not snapshots[0].exists()


@contextmanager
def client(monkeypatch, settings, selected=None, registry=None):
    from api.app.main import create_app

    monkeypatch.setenv("HISTORY_PUBLICATIONS", json.dumps({"viwiki": selected} if selected else {}))
    monkeypatch.delenv("HISTORY_RECOVERY_DB", raising=False)
    if registry:
        monkeypatch.setenv("HISTORY_RECOVERY_DB", str(registry))
    store = SimpleNamespace(health=lambda: True, close=lambda: None)
    with TestClient(create_app(settings, store_factory=lambda _: store)) as connection:
        yield connection


def test_history_real_batch_defaults_zero_and_calendar_periods(monkeypatch, settings, selected):
    with client(monkeypatch, settings, selected) as connection:
        for period, counts in [("day", [1, 2, 0, 1]), ("week", [3, 1]), ("month", [1, 3])]:
            response = connection.get("/api/v1/history/revisions", params={"wiki": "viwiki", "period": period})
            assert response.status_code == 200, response.text
            body = response.json()
            assert [row["revision_count"] for row in body["data"]] == counts
            assert body["dataset_version"] == selected["version_id"]
            assert body["dataset_kind"] == "replay_fixture"
            assert body["coverage"] == "unverified"
            assert body["data"][0]["partial"] is True
            assert body["source"] == "revision_batch"
        assert connection.get("/health").status_code == 200


@pytest.mark.parametrize("start,end", [
    ("2026-11-01T07:00:00+07:00", "2026-11-02T07:00:00+07:00"),
    ("2026-10-31T20:00:00-04:00", "2026-11-01T19:00:00-05:00"),
])
def test_timezone_and_dst_equivalent_utc(monkeypatch, settings, selected, start, end):
    with client(monkeypatch, settings, selected) as connection:
        body = connection.get("/api/v1/history/revisions", params={"wiki": "viwiki", "start": start, "end": end}).json()
        assert body["start"] == "2026-11-01T00:00:00Z"
        assert [row["revision_count"] for row in body["data"]] == [2]


@pytest.mark.parametrize("params", [
    {"start": START}, {"start": "2026-11-01", "end": END},
    {"start": "2026-11-01T01:00:00Z", "end": END},
    {"start": "2026-10-30T00:00:00Z", "end": END},
    {"start": END, "end": START}, {"period": "year"}, {"wiki": "xxwiki"},
])
def test_invalid_scope_fails_closed(monkeypatch, settings, selected, params):
    with client(monkeypatch, settings, selected) as connection:
        response = connection.get("/api/v1/history/revisions", params={"wiki": "viwiki", **params})
        assert response.status_code == 422
        assert response.json()["detail"]["code"] == "INVALID_QUERY"


def test_unconfigured_or_corrupt_history_does_not_disable_live(monkeypatch, settings, selected):
    with client(monkeypatch, settings) as connection:
        assert connection.get("/api/v1/history/revisions?wiki=viwiki").status_code == 404
    selected["version_id"] = "0" * 64
    with client(monkeypatch, settings, selected) as connection:
        response = connection.get("/api/v1/history/revisions?wiki=viwiki")
        assert response.status_code == 503
        assert selected["directory"] not in response.text
        assert connection.get("/health").status_code == 200


def test_verifier_runs_once_and_get_uses_frozen_counts(monkeypatch, settings, selected):
    from ingestion.collector.app import history_merge

    calls = []
    original = history_merge.verify_publication

    def verify(*args, **kwargs):
        calls.append(True)
        return original(*args, **kwargs)

    monkeypatch.setattr(history_merge, "verify_publication", verify)
    with client(monkeypatch, settings, selected) as connection:
        monkeypatch.setattr(history_merge, "verify_publication", lambda *a, **k: pytest.fail("GET scanned"))
        for _ in range(3):
            assert connection.get("/api/v1/history/revisions?wiki=viwiki").status_code == 200
    assert len(calls) == 1


def evidence(start, end, status):
    return {"wiki": "viwiki", "start_utc": start, "end_utc": end, "status": status,
            "source": "review", "snapshot": None, "method": "manual_review",
            "checked_at": "2026-11-04T00:00:00Z", "evidence_sha256": "a" * 64}


def test_coverage_overlap_dedup_and_gap_wins(monkeypatch, settings, tmp_path):
    gap = evidence("2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z", "gap")
    unknown = evidence("2026-11-01T12:00:00Z", "2026-11-03T00:00:00Z", "unverified")
    chosen = publication(tmp_path / "overlap", [gap, unknown, gap])
    with client(monkeypatch, settings, chosen) as connection:
        body = connection.get("/api/v1/history/coverage?wiki=viwiki").json()
        assert body["coverage"] == "gap"
        assert [row["status"] for row in body["data"]] == ["unverified", "gap", "gap", "unverified", "unverified"]
        assert [len(row["evidence"]) for row in body["data"]] == [0, 1, 2, 1, 0]
        rows = connection.get("/api/v1/history/revisions?wiki=viwiki&period=month").json()["data"]
        assert [row["coverage"] for row in rows] == ["unverified", "gap"]


def registry(path):
    db = sqlite3.connect(path)
    db.executescript("PRAGMA application_id=1464881746; PRAGMA user_version=1; "
                     "PRAGMA journal_mode=WAL; CREATE TABLE jobs (id INTEGER PRIMARY KEY, wiki, "
                     "start, end, kind, coverage, route, status, failures, next_attempt, checked_at, "
                     "error_code, rows, snapshot_id, snapshot_file);")
    for job_id, status in [(1, "completed"), (2, "running")]:
        db.execute("INSERT INTO jobs VALUES (?, 'viwiki', ?, ?, 'candidate', 'gap', 'recentchanges', "
                   "?, 0, ?, ?, NULL, 4, NULL, 'PRIVATE-PATH')", (job_id, START, END, status, END, END))
    db.commit()
    return db


def test_registry_wal_read_only_limit_and_completed_not_verified(monkeypatch, settings, selected, tmp_path):
    path = tmp_path / "recovery.sqlite"
    writer = registry(path)
    before = writer.execute("SELECT * FROM jobs").fetchall()
    with client(monkeypatch, settings, selected, path) as connection:
        response = connection.get("/api/v1/history/recovery-jobs", params={"wiki": "viwiki", "start": START, "end": END, "limit": 1})
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["has_more"] is True
        assert body["data"][0]["status"] == "running"
        assert body["data"][0]["observed_revision_rows"] == 4
        assert "PRIVATE" not in response.text and "snapshot_file" not in response.text
        assert connection.get("/api/v1/history/coverage?wiki=viwiki").json()["coverage"] == "unverified"
    assert writer.execute("SELECT * FROM jobs").fetchall() == before
    assert writer.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    writer.close()


def test_registry_v2_from_producer_reads_running_job_without_mutating_it(monkeypatch, settings, tmp_path):
    from datetime import datetime, timezone

    from ingestion.collector.app.history_recovery import Registry

    path = tmp_path / "recovery-v2.sqlite"
    now = datetime(2026, 11, 4, tzinfo=timezone.utc)
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    end = datetime(2026, 11, 2, tzinfo=timezone.utc)
    with Registry(path) as writer:
        job_id = writer.add("viwiki", start, end, "candidate", now)
        assert writer.claim(now)["id"] == job_id
        before = dict(writer.job(job_id))
        assert writer.db.execute("PRAGMA user_version").fetchone()[0] == 2
        with client(monkeypatch, settings, registry=path) as connection:
            response = connection.get("/api/v1/history/recovery-jobs", params={
                "wiki": "viwiki", "start": START, "end": END, "limit": 10,
            })
        assert response.status_code == 200, response.text
        assert len(response.json()["data"]) == 1
        row = response.json()["data"][0]
        assert row["id"] == job_id and row["status"] == "running"
        assert row["coverage"] == "unverified"
        assert "registry_id" not in response.text and "snapshot_file" not in response.text
        assert dict(writer.job(job_id)) == before


def test_registry_v2_rejects_wrong_metadata(monkeypatch, settings, tmp_path):
    from ingestion.collector.app.history_recovery import Registry

    path = tmp_path / "corrupt-v2.sqlite"
    with Registry(path) as writer:
        writer.db.execute("UPDATE registry_meta SET value='not-a-uuid'")
        writer.db.commit()
    with client(monkeypatch, settings, registry=path) as connection:
        response = connection.get("/api/v1/history/recovery-jobs", params={
            "wiki": "viwiki", "start": START, "end": END,
        })
    assert response.status_code == 503
    assert response.json()["detail"]["source"] == "recovery_registry"


def test_registry_v2_completed_job_preserves_gap(monkeypatch, settings, tmp_path):
    from datetime import datetime, timezone

    from ingestion.collector.app.history_recovery import Registry

    path = tmp_path / "recovery-v2.sqlite"
    now = datetime(2026, 11, 4, tzinfo=timezone.utc)
    with Registry(path) as writer:
        job_id = writer.add("viwiki", datetime(2026, 11, 1, tzinfo=timezone.utc),
                            datetime(2026, 11, 2, tzinfo=timezone.utc), "candidate", now,
                            known_gap=True)
        writer.claim(now)
        writer.finish(job_id, status="completed", now=now, rows=5, missing=0)
        before = dict(writer.job(job_id))
        with client(monkeypatch, settings, registry=path) as connection:
            result = connection.get("/api/v1/history/recovery-jobs", params={
                "wiki": "viwiki", "start": START, "end": END,
            })
        assert result.status_code == 200
        assert [(row["status"], row["coverage"], row["observed_revision_rows"])
                for row in result.json()["data"]] == [("completed", "gap", 5)]
        assert dict(writer.job(job_id)) == before


def test_registry_unknown_version_is_rejected(monkeypatch, settings, tmp_path):
    path = tmp_path / "future.sqlite"
    db = registry(path)
    db.execute("PRAGMA user_version=3")
    db.commit()
    with client(monkeypatch, settings, registry=path) as connection:
        response = connection.get("/api/v1/history/recovery-jobs", params={
            "wiki": "viwiki", "start": START, "end": END,
        })
    assert response.status_code == 503
    db.close()


def test_registry_absent_is_not_empty_and_needs_no_publication(monkeypatch, settings, tmp_path):
    path = tmp_path / "missing.sqlite"
    with client(monkeypatch, settings, registry=path) as connection:
        response = connection.get("/api/v1/history/recovery-jobs", params={"wiki": "viwiki", "start": START, "end": END})
        assert response.status_code == 503
        assert response.json()["detail"]["source"] == "recovery_registry"
        assert not path.exists()


def test_publication_caps_checked_before_verification(monkeypatch, settings, selected):
    from api.app import history

    monkeypatch.setattr(history, "MAX_PARQUET_BYTES", 1)
    with client(monkeypatch, settings, selected) as connection:
        response = connection.get("/api/v1/history/revisions?wiki=viwiki")
        assert response.status_code == 503
        assert response.json()["detail"]["code"] == "CAPACITY_EXCEEDED"


def rewrite_manifest(selected, mutate):
    path = Path(selected["directory"]) / "_manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    mutate(manifest)
    manifest["version_id"] = hashlib.sha256(json.dumps(
        manifest["request"], sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    selected["version_id"] = manifest["version_id"]
    path.write_text(json.dumps(manifest), encoding="utf-8")


@pytest.mark.parametrize("mutation", ["missing", "duplicate", "negative", "hash"])
def test_bad_counts_and_hash_never_become_zero(monkeypatch, settings, selected, mutation):
    import pyarrow as pa
    import pyarrow.parquet as pq

    path = Path(selected["directory"]) / "counts.parquet"
    table = pq.read_table(path)
    rows = table.to_pylist()
    if mutation == "missing":
        rows.pop(0)
    elif mutation == "duplicate":
        rows.insert(0, rows[0])
    elif mutation == "negative":
        rows[0]["revision_count"] = -1
    else:
        path.write_bytes(b"invalid parquet")
    if mutation != "hash":
        pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), path)
        rewrite_manifest(selected, lambda manifest: manifest["files"].__setitem__(
            "counts.parquet", {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "rows": len(rows)}))
    with client(monkeypatch, settings, selected) as connection:
        response = connection.get("/api/v1/history/revisions?wiki=viwiki")
        assert response.status_code == 503
        assert "data" not in response.json()


@pytest.mark.parametrize("cap", ["MAX_MANIFEST_BYTES", "MAX_COUNTS_BYTES", "MAX_DAILY_ROWS"])
def test_capacity_fails_without_verifier_scan(monkeypatch, settings, selected, cap):
    from api.app import history
    from ingestion.collector.app import history_merge

    monkeypatch.setattr(history, cap, 1)
    monkeypatch.setattr(history_merge, "verify_publication", lambda *a, **k: pytest.fail("cap too late"))
    with client(monkeypatch, settings, selected) as connection:
        assert connection.get("/api/v1/history/revisions?wiki=viwiki").json()["detail"]["code"] == "CAPACITY_EXCEEDED"


def test_change_during_verification_is_rejected(monkeypatch, settings, selected):
    from ingestion.collector.app import history_merge

    original = history_merge.verify_publication

    def changing(*args, **kwargs):
        report = original(*args, **kwargs)
        path = Path(selected["directory"]) / "_manifest.json"
        path.write_text(path.read_text(encoding="utf-8") + " ", encoding="utf-8")
        return report

    monkeypatch.setattr(history_merge, "verify_publication", changing)
    with client(monkeypatch, settings, selected) as connection:
        assert connection.get("/api/v1/history/revisions?wiki=viwiki").status_code == 503


def test_transient_source_replacement_cannot_poison_verified_cache(monkeypatch, settings, selected):
    import pyarrow as pa
    import pyarrow.parquet as pq

    source = Path(selected["directory"]) / "counts.parquet"
    table = pq.read_table(source)
    forged = table.to_pylist()
    for row in forged:
        row["revision_count"] = 999
    original = pq.read_table
    replaced = []

    def transient(path, *args, **kwargs):
        if Path(path) == source and not replaced:
            replaced.append(True)
            backup = source.with_suffix(".original")
            source.rename(backup)
            try:
                pq.write_table(pa.Table.from_pylist(forged, schema=table.schema), source)
                return original(source, *args, **kwargs)
            finally:
                source.unlink()
                backup.rename(source)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(pq, "read_table", transient)
    with client(monkeypatch, settings, selected) as connection:
        response = connection.get("/api/v1/history/revisions?wiki=viwiki")
        assert response.status_code == 200, response.text
        assert [row["revision_count"] for row in response.json()["data"]] == [1, 2, 0, 1]


def test_compressed_counts_are_rejected_before_materialization(monkeypatch, settings, selected):
    import pyarrow as pa
    import pyarrow.parquet as pq

    source = Path(selected["directory"]) / "counts.parquet"
    table = pq.read_table(source)
    pq.write_table(pa.Table.from_pylist([table.to_pylist()[0]] * 50_000, schema=table.schema), source)
    assert source.stat().st_size < 1024 * 1024
    monkeypatch.setattr(pq, "read_table", lambda *a, **k: pytest.fail("unbounded decode"))
    with client(monkeypatch, settings, selected) as connection:
        response = connection.get("/api/v1/history/revisions?wiki=viwiki")
        assert response.status_code == 503
        assert response.json()["detail"]["code"] == "CAPACITY_EXCEEDED"


def test_publication_metadata_whitelists_tainted_private_fields(monkeypatch, settings, selected):
    def taint(manifest):
        manifest["request"]["sources"][0]["manifest"].update(
            username="PRIVATE-USERNAME", ip="192.0.2.73", comment="PRIVATE-COMMENT",
            cursor="PRIVATE-CURSOR", source_file="PRIVATE-PATH")

    rewrite_manifest(selected, taint)
    with client(monkeypatch, settings, selected) as connection:
        for endpoint in ("revisions", "coverage"):
            response = connection.get(f"/api/v1/history/{endpoint}?wiki=viwiki")
            assert response.status_code == 200
            assert "PRIVATE" not in response.text and "192.0.2.73" not in response.text


@pytest.mark.parametrize("field,value", [("status", "PRIVATE-ERROR"), ("rows", -1),
                                        ("snapshot_id", "2026-13"), ("checked_at", "2026-11-03")])
def test_registry_rejects_invalid_rows(monkeypatch, settings, tmp_path, field, value):
    path = tmp_path / "recovery.sqlite"
    writer = registry(path)
    writer.execute(f"UPDATE jobs SET {field}=? WHERE id=2", (value,))
    writer.commit()
    with client(monkeypatch, settings, registry=path) as connection:
        response = connection.get("/api/v1/history/recovery-jobs", params={"wiki": "viwiki", "start": START, "end": END})
        assert response.status_code == 503
        assert "PRIVATE" not in response.text
    writer.close()


def test_registry_empty_scope_and_budget(monkeypatch, settings, tmp_path):
    from api.app import history

    path = tmp_path / "recovery.sqlite"
    writer = registry(path)
    with client(monkeypatch, settings, registry=path) as connection:
        params = {"wiki": "viwiki", "start": END, "end": "2026-11-04T00:00:00Z"}
        body = connection.get("/api/v1/history/recovery-jobs", params=params).json()
        assert body["data"] == [] and body["has_more"] is False
        monkeypatch.setattr(history, "REGISTRY_BUDGET", 0)
        assert connection.get("/api/v1/history/recovery-jobs", params=params).status_code == 503
    writer.close()


def test_source_count_capacity_before_scan(monkeypatch, settings, selected):
    from ingestion.collector.app import history_merge

    rewrite_manifest(selected, lambda manifest: manifest["request"].__setitem__(
        "sources", manifest["request"]["sources"] * 33))
    monkeypatch.setattr(history_merge, "verify_publication", lambda *a, **k: pytest.fail("cap too late"))
    with client(monkeypatch, settings, selected) as connection:
        assert connection.get("/api/v1/history/revisions?wiki=viwiki").json()["detail"]["code"] == "CAPACITY_EXCEEDED"


@pytest.mark.parametrize("name,cap_name", [("revisions.parquet", "MAX_REVISION_ROWS"),
                                             ("observations.parquet", "MAX_OBSERVATION_ROWS")])
def test_parquet_row_capacity_before_scan(monkeypatch, settings, selected, name, cap_name):
    import pyarrow.parquet as pq

    from api.app import history

    cap = getattr(history, cap_name)

    original = pq.ParquetFile

    def metadata(path, *args, **kwargs):
        if Path(path).name == name:
            return SimpleNamespace(metadata=SimpleNamespace(num_rows=cap + 1))
        return original(path, *args, **kwargs)

    monkeypatch.setattr(pq, "ParquetFile", metadata)
    with client(monkeypatch, settings, selected) as connection:
        assert connection.get("/api/v1/history/revisions?wiki=viwiki").json()["detail"]["code"] == "CAPACITY_EXCEEDED"


def test_coverage_segment_capacity(monkeypatch, settings, tmp_path):
    from datetime import datetime, timedelta, timezone

    base = datetime(2026, 11, 1, tzinfo=timezone.utc)
    records = [evidence((base + timedelta(minutes=index * 2)).isoformat(),
                        (base + timedelta(minutes=index * 2 + 1)).isoformat(), "gap")
               for index in range(101)]
    selected = publication(tmp_path / "segments", records)
    with client(monkeypatch, settings, selected) as connection:
        for endpoint in ("revisions", "coverage"):
            response = connection.get(f"/api/v1/history/{endpoint}?wiki=viwiki")
            assert response.status_code == 503
            assert response.json()["detail"]["code"] == "CAPACITY_EXCEEDED"


@pytest.mark.parametrize("params", [
    {"start": "2025-10-31T00:00:00Z", "end": "2026-11-01T00:00:00Z"},
    {"start": "2026-11-01", "end": END}, {"limit": 101}, {"limit": 0},
])
def test_registry_query_bounds_before_io(monkeypatch, settings, params):
    with client(monkeypatch, settings) as connection:
        response = connection.get("/api/v1/history/recovery-jobs", params={"wiki": "viwiki", "start": START, "end": END, **params})
        assert response.status_code == 422


def test_registry_incompatible_schema_and_busy_fail_safe(monkeypatch, settings, tmp_path):
    path = tmp_path / "locked.sqlite"
    with sqlite3.connect(path) as writer:
        writer.execute("PRAGMA application_id=42")
    with client(monkeypatch, settings, registry=path) as connection:
        params = {"wiki": "viwiki", "start": START, "end": END}
        assert connection.get("/api/v1/history/recovery-jobs", params=params).status_code == 503
        writer = sqlite3.connect(path)
        writer.execute("BEGIN EXCLUSIVE")
        try:
            assert connection.get("/api/v1/history/recovery-jobs", params=params).status_code == 503
        finally:
            writer.rollback()
            writer.close()
