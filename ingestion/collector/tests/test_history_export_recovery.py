import hashlib
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytest.importorskip("pyarrow")
import pyarrow.parquet as pq

from ingestion.collector.app.history_export import export_parquet, export_recovery_job  # noqa: E402
from ingestion.collector.app.history_merge import main as merge_main  # noqa: E402
from ingestion.collector.app.history_merge import merge_bundles, verify_publication  # noqa: E402
from ingestion.collector.app.history_recovery import Registry, read_recovery_job  # noqa: E402
from ingestion.collector.app.history_verify_bundle import verify_bundle  # noqa: E402

NOW = datetime(2026, 11, 27, tzinfo=timezone.utc)
START = NOW - timedelta(hours=2)
END = NOW - timedelta(hours=1)


def make_job(registry_path, *, status="completed", rows=1, missing=0):
    with Registry(registry_path) as registry:
        job_id = registry.add("viwiki", START, END, "candidate", NOW)
        if status == "queued":
            return job_id
        job = registry.claim(NOW)
        assert job["id"] == job_id
        if status != "running":
            registry.finish(job_id, status=status, now=NOW, rows=rows, missing=missing)
    return job_id


def make_bridge_stage(registry_path, job_id, *, complete=1, row_count=1, missing=0,
                      wiki="viwiki", start=None, end=None):
    staging = registry_path.parent / f"{registry_path.stem}-staging"
    staging.mkdir(exist_ok=True)
    source = staging / f"job-{job_id}-recentchanges.sqlite"
    stage_start = start or START
    event_time = (stage_start + timedelta(minutes=1)).isoformat().replace("+00:00", "Z")
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT, page_id INTEGER)")
        db.executemany("INSERT INTO revisions VALUES (?,?,?,?)", [
            (wiki, index + 1, event_time, index + 10)
            for index in range(row_count)])
        db.execute("CREATE TABLE run (id INTEGER, wiki TEXT, start TEXT, end TEXT, complete INTEGER, "
                   "missing INTEGER, cursor TEXT)")
        db.execute("INSERT INTO run VALUES (1,?,?,?,?,?,NULL)", (
            wiki, (start or START).isoformat(), (end or END).isoformat(), complete, missing))
    return source


def make_snapshot_job(registry_path, *, snapshot_in_stage="2026-10", rows=1):
    start = datetime(2026, 10, 10, tzinfo=timezone.utc)
    end = datetime(2026, 10, 11, tzinfo=timezone.utc)
    snapshot_file = registry_path.parent / "2026-10.viwiki.2026.tsv.bz2"
    snapshot_file.write_bytes(b"snapshot input")
    with Registry(registry_path) as registry:
        job_id = registry.add("viwiki", start, end, "candidate", NOW)
        assert registry.job(job_id)["route"] == "snapshot"
        registry.attach_snapshot(job_id, snapshot_file, "2026-10", NOW)
        registry.claim(NOW)
        staging_dir = registry_path.parent / f"{registry_path.stem}-staging"
        staging_dir.mkdir(exist_ok=True)
        staging = staging_dir / f"job-{job_id}-snapshot.sqlite"
        digest = hashlib.sha256(snapshot_file.read_bytes()).hexdigest()
        with sqlite3.connect(staging) as db:
            db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT, page_id INTEGER)")
            db.executemany("INSERT INTO revisions VALUES (?,?,?,?)", [
                ("viwiki", index + 1, "2026-10-10T01:00:00Z", index + 10)
                for index in range(rows)])
            metadata = {
                "wiki": "viwiki", "snapshot": snapshot_in_stage, "source_file": snapshot_file.name,
                "source_sha256": digest, "start_utc": start.isoformat(), "end_utc": end.isoformat(),
                "requested_start_utc": start.isoformat(), "requested_end_utc": end.isoformat(),
                "counts": json.dumps({"inserted": rows, "scanned": rows}),
            }
            db.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
            db.executemany("INSERT INTO metadata VALUES (?,?)", metadata.items())
        registry.finish(job_id, status="completed", now=NOW, rows=rows, missing=None)
    return job_id, staging


def test_recovery_export_rejects_job_that_is_not_completed(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry, status="running")
    make_bridge_stage(registry, job_id, complete=1)

    with pytest.raises(ValueError, match="completed"):
        export_recovery_job(registry, job_id, tmp_path / "bundle")

    assert not (tmp_path / "bundle").exists()
    assert read_recovery_job(registry, job_id)["status"] == "running"


def test_recovery_export_rejects_completed_job_with_error(tmp_path):
    registry = tmp_path / "registry.sqlite"
    with Registry(registry) as recovery:
        job_id = recovery.add("viwiki", START, END, "candidate", NOW)
        recovery.claim(NOW)
        recovery.finish(job_id, status="completed", now=NOW, rows=1, missing=0,
                        error_code="source_error")
    make_bridge_stage(registry, job_id, complete=1)

    with pytest.raises(ValueError, match="completed"):
        export_recovery_job(registry, job_id, tmp_path / "bundle")

    assert not (tmp_path / "bundle").exists()


@pytest.mark.parametrize("complete", [0, 2])
def test_recovery_export_rejects_bridge_with_incomplete_pagination(tmp_path, complete):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    make_bridge_stage(registry, job_id, complete=complete)

    with pytest.raises(ValueError, match="pagination"):
        export_recovery_job(registry, job_id, tmp_path / "bundle")

    assert not (tmp_path / "bundle").exists()


@pytest.mark.parametrize("complete", [None, "invalid", -1])
def test_recovery_export_rejects_malformed_pagination_completion(tmp_path, complete):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    make_bridge_stage(registry, job_id, complete=complete)

    with pytest.raises(ValueError, match="pagination"):
        export_recovery_job(registry, job_id, tmp_path / "bundle")

    assert not (tmp_path / "bundle").exists()


def test_recovery_export_rejects_bridge_with_cursor_remaining(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    source = make_bridge_stage(registry, job_id, complete=1)
    with sqlite3.connect(source) as db:
        db.execute("UPDATE run SET cursor='{}' WHERE id=1")

    with pytest.raises(ValueError, match="cursor|pagination"):
        export_recovery_job(registry, job_id, tmp_path / "bundle")

    assert not (tmp_path / "bundle").exists()


@pytest.mark.parametrize("mismatch", ["wiki", "start", "end", "rows", "missing", "route"])
def test_recovery_export_rejects_staging_that_differs_from_job(tmp_path, mismatch):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry, rows=1, missing=0)
    if mismatch == "route":
        with sqlite3.connect(registry) as db:
            db.execute("UPDATE jobs SET route='sse' WHERE id=?", (job_id,))
    values = {
        "wiki": "enwiki" if mismatch == "wiki" else "viwiki",
        "start": START - timedelta(minutes=1) if mismatch == "start" else START,
        "end": END + timedelta(minutes=1) if mismatch == "end" else END,
        "row_count": 2 if mismatch == "rows" else 1,
        "missing": 1 if mismatch == "missing" else 0,
    }
    if mismatch != "route":
        make_bridge_stage(registry, job_id, **values)

    with pytest.raises(ValueError, match="identity|count|scope|route|staging"):
        export_recovery_job(registry, job_id, tmp_path / "bundle")

    assert not (tmp_path / "bundle").exists()


def test_recovery_export_rejects_row_outside_job_interval(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    source = make_bridge_stage(registry, job_id, complete=1)
    with sqlite3.connect(source) as db:
        db.execute("UPDATE revisions SET event_time=?", ((START - timedelta(minutes=1)).isoformat(),))

    with pytest.raises(ValueError, match="outside source interval"):
        export_recovery_job(registry, job_id, tmp_path / "bundle")

    assert not (tmp_path / "bundle").exists()


def test_recovery_export_rejects_valid_staging_with_mismatched_route(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    source = make_bridge_stage(registry, job_id, complete=1)
    job = read_recovery_job(registry, job_id)
    recovery = {"registry_id": job["registry_id"], "job_id": job_id, "route": "snapshot",
                "rows": 1, "missing": None}

    with pytest.raises(ValueError, match="route mismatch"):
        export_parquet(source, tmp_path / "bundle", "bridge", recovery=recovery, expected_job=job)

    assert not (tmp_path / "bundle").exists()


def test_recovery_export_keeps_missing_events_separate_from_revision_rows(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry, rows=0, missing=2)
    make_bridge_stage(registry, job_id, row_count=0, missing=2)

    result = export_recovery_job(registry, job_id, tmp_path / "bundle")
    manifest = json.loads((tmp_path / "bundle" / "_manifest.json").read_text(encoding="utf-8"))

    assert result["rows"] == 0
    assert manifest["recovery"]["rows"] == 0
    assert manifest["recovery"]["missing"] == 2
    assert manifest["missing_id"] == 2
    assert manifest["coverage"] == "unverified"


def test_recovery_export_records_job_provenance_without_promoting_coverage(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    make_bridge_stage(registry, job_id, complete=1)

    result = export_recovery_job(registry, job_id, tmp_path / "bundle")
    manifest = json.loads((tmp_path / "bundle" / "_manifest.json").read_text(encoding="utf-8"))

    assert result == {"rows": 1, "source_kind": "bridge", "coverage": "unverified"}
    assert manifest["manifest_version"] == 2
    assert manifest["recovery"] == {
        "registry_id": read_recovery_job(registry, job_id)["registry_id"],
        "job_id": job_id, "route": "recentchanges", "rows": 1, "missing": 0}
    assert manifest["pagination_complete"] is True
    assert manifest["coverage"] == "unverified"
    assert verify_bundle(tmp_path / "bundle")["integrity"] == "validated"

    with Registry(registry) as reopened:
        job = reopened.job(job_id)
    assert job["status"] == "completed"
    assert job["coverage"] == "unverified"


def test_recovery_export_supports_completed_snapshot_route(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id, staging = make_snapshot_job(registry)

    result = export_recovery_job(registry, job_id, tmp_path / "snapshot-bundle")
    manifest = json.loads((tmp_path / "snapshot-bundle" / "_manifest.json").read_text())

    assert result == {"rows": 1, "source_kind": "snapshot", "coverage": "unverified"}
    assert manifest["recovery"]["route"] == "snapshot"
    assert manifest["recovery"]["rows"] == 1
    assert manifest["recovery"]["missing"] is None
    assert verify_bundle(tmp_path / "snapshot-bundle")["integrity"] == "validated"
    assert staging.is_file()


@pytest.mark.parametrize("field", ["source_sha256", "requested_start_utc", "requested_end_utc"])
def test_recovery_export_rejects_missing_snapshot_metadata(tmp_path, field):
    registry = tmp_path / "registry.sqlite"
    job_id, staging = make_snapshot_job(registry)
    with sqlite3.connect(staging) as db:
        db.execute("DELETE FROM metadata WHERE key=?", (field,))

    with pytest.raises(ValueError, match="snapshot metadata"):
        export_recovery_job(registry, job_id, tmp_path / "snapshot-bundle")


def test_recovery_export_rejects_snapshot_effective_scope_mismatch(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id, staging = make_snapshot_job(registry)
    with sqlite3.connect(staging) as db:
        db.execute("UPDATE metadata SET value=? WHERE key='start_utc'",
                   ("2026-10-09T00:00:00+00:00",))

    with pytest.raises(ValueError, match="snapshot scope"):
        export_recovery_job(registry, job_id, tmp_path / "snapshot-bundle")


def _rewrite_snapshot_bundle(bundle, *, remove=(), updates=None):
    updates = updates or {}
    parquet = bundle / "data.parquet"
    table = pq.read_table(parquet)
    footer = json.loads(table.schema.metadata[b"wikipulse_history"])
    manifest_path = bundle / "_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    for key in remove:
        footer.pop(key, None)
        manifest.pop(key, None)
    footer.update(updates)
    manifest.update(updates)
    table = table.replace_schema_metadata({b"wikipulse_history": json.dumps(footer).encode()})
    pq.write_table(table, parquet)
    manifest["parquet_sha256"] = hashlib.sha256(parquet.read_bytes()).hexdigest()
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")


@pytest.mark.parametrize("field", ["source_sha256", "requested_start_utc", "requested_end_utc"])
def test_verify_bundle_requires_snapshot_v2_metadata(tmp_path, field):
    registry = tmp_path / "registry.sqlite"
    job_id, _ = make_snapshot_job(registry)
    bundle = tmp_path / "snapshot-bundle"
    export_recovery_job(registry, job_id, bundle)
    _rewrite_snapshot_bundle(bundle, remove=(field,))

    with pytest.raises(ValueError, match="recovery snapshot metadata"):
        verify_bundle(bundle)


def test_verify_bundle_rejects_invalid_snapshot_v2_interval(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id, _ = make_snapshot_job(registry)
    bundle = tmp_path / "snapshot-bundle"
    export_recovery_job(registry, job_id, bundle)
    _rewrite_snapshot_bundle(bundle, updates={
        "requested_start_utc": "2026-10-11T00:00:00+00:00",
        "requested_end_utc": "2026-10-11T00:00:00+00:00",
    })

    with pytest.raises(ValueError, match="recovery snapshot interval"):
        verify_bundle(bundle)


def test_verify_bundle_rejects_snapshot_effective_interval_mismatch(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id, _ = make_snapshot_job(registry)
    bundle = tmp_path / "snapshot-bundle"
    export_recovery_job(registry, job_id, bundle)
    _rewrite_snapshot_bundle(bundle, updates={
        "requested_start_utc": "2026-10-10T12:00:00+00:00",
    })

    with pytest.raises(ValueError, match="recovery snapshot effective interval"):
        verify_bundle(bundle)


def test_read_only_registry_lookup_sees_committed_state_during_writer_transaction(tmp_path):
    registry_path = tmp_path / "registry.sqlite"
    with Registry(registry_path) as registry:
        job_id = registry.add("viwiki", START, END, "candidate", NOW)
        registry.claim(NOW)
        registry.db.execute("BEGIN IMMEDIATE")
        registry.db.execute("UPDATE jobs SET status='completed' WHERE id=?", (job_id,))

        observed = read_recovery_job(registry_path, job_id)

        assert observed["status"] == "running"
        assert registry.job(job_id)["status"] == "completed"
        registry.db.rollback()


def test_recovery_exports_from_different_registries_have_distinct_identity(tmp_path):
    first_registry = tmp_path / "first.sqlite"
    second_registry = tmp_path / "second.sqlite"
    first_id = make_job(first_registry)
    second_id = make_job(second_registry)
    assert first_id == second_id
    make_bridge_stage(first_registry, first_id, complete=1)
    make_bridge_stage(second_registry, second_id, complete=1)

    export_recovery_job(first_registry, first_id, tmp_path / "first-bundle")
    export_recovery_job(second_registry, second_id, tmp_path / "second-bundle")
    first_manifest = json.loads((tmp_path / "first-bundle" / "_manifest.json").read_text())
    second_manifest = json.loads((tmp_path / "second-bundle" / "_manifest.json").read_text())

    assert first_manifest["recovery"]["registry_id"] != second_manifest["recovery"]["registry_id"]


def test_final_merge_revalidates_registry_and_rejects_duplicate_recovery_exports(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    make_bridge_stage(registry, job_id, complete=1)
    first_bundle, duplicate_bundle = tmp_path / "bundle-a", tmp_path / "bundle-b"
    export_recovery_job(registry, job_id, first_bundle)
    export_recovery_job(registry, job_id, duplicate_bundle)

    with pytest.raises(ValueError, match="duplicate recovery job"):
        merge_bundles([first_bundle, duplicate_bundle], tmp_path / "duplicate-publication",
                      wiki="viwiki", start=START, end=END, t0=END, recovery_db=registry)

    valid = merge_bundles([first_bundle], tmp_path / "valid-publication", wiki="viwiki",
                          start=START, end=END, t0=END, recovery_db=registry)
    assert valid["coverage"] == "unverified"
    assert verify_publication(tmp_path / "valid-publication" / valid["version_id"])["coverage"] == "unverified"

    with sqlite3.connect(registry) as db:
        db.execute("UPDATE jobs SET status='running' WHERE id=?", (job_id,))
    with pytest.raises(ValueError, match="completed"):
        merge_bundles([first_bundle], tmp_path / "stale-publication", wiki="viwiki",
                      start=START, end=END, t0=END, recovery_db=registry)


def test_final_merge_rejects_bridge_bundle_without_recovery_link(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    staging = make_bridge_stage(registry, job_id, complete=1)
    bundle = tmp_path / "unlinked-bundle"
    export_parquet(staging, bundle, "bridge")

    with pytest.raises(ValueError, match="recovery"):
        merge_bundles([bundle], tmp_path / "publication", wiki="viwiki",
                      start=START, end=END, t0=END)


def test_final_merge_rejects_bundle_linked_to_another_registry(tmp_path):
    registry = tmp_path / "registry.sqlite"
    other_registry = tmp_path / "other.sqlite"
    job_id = make_job(registry)
    other_job_id = make_job(other_registry)
    assert job_id == other_job_id
    make_bridge_stage(registry, job_id, complete=1)
    make_bridge_stage(other_registry, other_job_id, complete=1)
    bundle = tmp_path / "bundle"
    export_recovery_job(registry, job_id, bundle)

    with pytest.raises(ValueError, match="registry identity"):
        merge_bundles([bundle], tmp_path / "publication", wiki="viwiki",
                      start=START, end=END, t0=END, recovery_db=other_registry)


def test_read_only_registry_lookup_does_not_create_database_or_lock(tmp_path):
    missing = tmp_path / "missing.sqlite"

    with pytest.raises(ValueError, match="reference"):
        read_recovery_job(missing, 1)

    assert not missing.exists()
    assert not (tmp_path / "missing.sqlite.lock").exists()


@pytest.mark.parametrize("field,value", [
    ("snapshot", "2026-09"), ("source_file", "2026-10.viwiki.2025.tsv.bz2"),
    ("source_sha256", "0" * 64), ("requested_start_utc", "2026-10-09T00:00:00Z"),
    ("requested_end_utc", "2026-10-12T00:00:00Z"),
])
def test_recovery_export_rejects_snapshot_identity_mismatch(tmp_path, field, value):
    registry = tmp_path / "registry.sqlite"
    job_id, staging = make_snapshot_job(registry)
    with sqlite3.connect(staging) as db:
        db.execute("UPDATE metadata SET value=? WHERE key=?", (value, field))
    with pytest.raises(ValueError, match="identity|scope|checksum"):
        export_recovery_job(registry, job_id, tmp_path / "bundle")
    assert not (tmp_path / "bundle").exists()


def test_final_merge_rejects_repeated_recovery_input(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    make_bridge_stage(registry, job_id)
    first_bundle, second_bundle = tmp_path / "bundle-a", tmp_path / "bundle-b"
    export_recovery_job(registry, job_id, first_bundle)
    export_recovery_job(registry, job_id, second_bundle)
    with pytest.raises(ValueError, match="duplicate recovery job"):
        merge_bundles([first_bundle, second_bundle], tmp_path / "published", wiki="viwiki",
                      start=START, end=END, t0=END, recovery_db=registry)


def test_final_merge_checks_snapshot_source_again(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id, _ = make_snapshot_job(registry)
    bundle = tmp_path / "bundle"
    export_recovery_job(registry, job_id, bundle)
    job = read_recovery_job(registry, job_id)
    Path(job["snapshot_file"]).write_bytes(b"changed snapshot input")
    with pytest.raises(ValueError, match="snapshot checksum"):
        merge_bundles([bundle], tmp_path / "published", wiki="viwiki",
                      start=job["start"], end=job["end"], t0=NOW, recovery_db=registry)


def test_final_merge_rechecks_bridge_pagination_after_export(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    staging = make_bridge_stage(registry, job_id)
    bundle = tmp_path / "bundle"
    export_recovery_job(registry, job_id, bundle)
    with sqlite3.connect(staging) as db:
        db.execute("UPDATE run SET complete=0 WHERE id=1")
    with pytest.raises(ValueError, match="pagination"):
        merge_bundles([bundle], tmp_path / "published", wiki="viwiki",
                      start=START, end=END, t0=END, recovery_db=registry)


def test_final_merge_rejects_recovery_source_without_registry(tmp_path):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    make_bridge_stage(registry, job_id)
    bundle = tmp_path / "bundle"
    export_recovery_job(registry, job_id, bundle)
    with pytest.raises(ValueError, match="recovery database"):
        merge_bundles([bundle], tmp_path / "published", wiki="viwiki",
                      start=START, end=END, t0=END)


def test_merge_cli_accepts_read_only_recovery_registry(tmp_path, capsys):
    registry = tmp_path / "registry.sqlite"
    job_id = make_job(registry)
    make_bridge_stage(registry, job_id)
    bundle = tmp_path / "bundle"
    export_recovery_job(registry, job_id, bundle)
    output = tmp_path / "published"
    assert merge_main([
        "build", "--bundle", str(bundle), "--output-root", str(output), "--wiki", "viwiki",
        "--start", START.isoformat(), "--end", END.isoformat(), "--t0", END.isoformat(),
        "--recovery-db", str(registry),
    ]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["coverage"] == "unverified"
    assert verify_publication(output / result["version_id"])["version_id"] == result["version_id"]
