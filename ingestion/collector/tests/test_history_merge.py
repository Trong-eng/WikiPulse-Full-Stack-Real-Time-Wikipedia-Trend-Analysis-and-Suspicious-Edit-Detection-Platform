import hashlib
import importlib
import json
import sqlite3
from contextlib import closing
from datetime import datetime

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
export_parquet = importlib.import_module("ingestion.collector.app.history_export").export_parquet
export_recovery_job = importlib.import_module("ingestion.collector.app.history_export").export_recovery_job
Registry = importlib.import_module("ingestion.collector.app.history_recovery").Registry

START = "2026-11-01T00:00:00Z"
END = "2026-11-04T00:00:00Z"


def bundle(tmp_path, name, rows, kind="snapshot", **metadata):
    source = tmp_path / f"{name}.sqlite"
    output = tmp_path / name
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT, "
                   "page_id INTEGER, source_revision_time TEXT)")
        db.executemany("INSERT INTO revisions VALUES (?,?,?,?,?)", [
            ("viwiki", *row[:3], row[3] if len(row) == 4 else None) for row in rows])
        if kind == "bridge":
            db.execute("CREATE TABLE run (id INTEGER, wiki TEXT, start TEXT, end TEXT, "
                       "complete INTEGER, missing INTEGER)")
            db.execute("INSERT INTO run VALUES (1,'viwiki',?,?,1,0)", (START, END))
        else:
            values = {"wiki": "viwiki", "start_utc": START, "end_utc": END}
            if kind == "snapshot":
                values.update(snapshot="2026-10", source_file="2026-10.viwiki.2026.tsv.bz2")
            else:
                values.update(source="live_bronze_file_sample", counts='{"conflicting": 0}')
            values.update(metadata)
            db.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
            db.executemany("INSERT INTO metadata VALUES (?,?)", values.items())
    export_parquet(source, output, kind)
    return output


def recovery_bridge_bundle(tmp_path, name, rows, wal=False):
    registry_path = tmp_path / "recovery.sqlite"
    start = datetime.fromisoformat(START.replace("Z", "+00:00"))
    end = datetime.fromisoformat(END.replace("Z", "+00:00"))
    now = datetime.fromisoformat("2026-11-27T00:00:00+00:00")
    with Registry(registry_path) as registry:
        job_id = registry.add("viwiki", start, end, "candidate", now)
        registry.claim(now)
        staging_dir = tmp_path / "recovery-staging"
        staging_dir.mkdir(exist_ok=True)
        staging = staging_dir / f"job-{job_id}-recentchanges.sqlite"
        with sqlite3.connect(staging) as db:
            if wal:
                db.execute("PRAGMA journal_mode=WAL")
            db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT, page_id INTEGER)")
            db.executemany("INSERT INTO revisions VALUES ('viwiki',?,?,?)", [
                (row[0], row[1], row[2]) for row in rows
            ])
            db.execute("CREATE TABLE run (id INTEGER, wiki TEXT, start TEXT, end TEXT, complete INTEGER, "
                       "missing INTEGER, cursor TEXT)")
            db.execute("INSERT INTO run VALUES (1,'viwiki',?,?,1,0,NULL)", (start.isoformat(), end.isoformat()))
        if wal:
            with sqlite3.connect(staging) as checkpoint:
                checkpoint.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        registry.finish(job_id, status="completed", now=now, rows=len(rows), missing=0,
                        route="recentchanges")
    output = tmp_path / name
    export_recovery_job(registry_path, job_id, output)
    return output, registry_path


def recovery_snapshot_bundle(tmp_path, name, rows):
    registry_path = tmp_path / "snapshot-recovery.sqlite"
    start = datetime.fromisoformat("2026-10-10T00:00:00+00:00")
    end = datetime.fromisoformat("2026-10-11T00:00:00+00:00")
    now = datetime.fromisoformat("2026-11-27T00:00:00+00:00")
    snapshot_file = tmp_path / "2026-10.viwiki.2026.tsv.bz2"
    snapshot_file.write_bytes(b"snapshot input")
    digest = hashlib.sha256(snapshot_file.read_bytes()).hexdigest()
    with Registry(registry_path) as registry:
        job_id = registry.add("viwiki", start, end, "candidate", now)
        registry.attach_snapshot(job_id, snapshot_file, "2026-10", now)
        registry.claim(now)
        staging_dir = tmp_path / "snapshot-recovery-staging"
        staging_dir.mkdir(exist_ok=True)
        staging = staging_dir / f"job-{job_id}-snapshot.sqlite"
        with sqlite3.connect(staging) as db:
            db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT, page_id INTEGER)")
            db.executemany("INSERT INTO revisions VALUES ('viwiki',?,?,?)", [
                (row[0], row[1], row[2]) for row in rows
            ])
            db.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
            db.executemany("INSERT INTO metadata VALUES (?,?)", {
                "wiki": "viwiki", "snapshot": "2026-10", "source_file": snapshot_file.name,
                "source_sha256": digest, "start_utc": start.isoformat(), "end_utc": end.isoformat(),
                "requested_start_utc": start.isoformat(), "requested_end_utc": end.isoformat(),
            }.items())
        registry.finish(job_id, status="completed", now=now, rows=len(rows), missing=None,
                        route="snapshot")
    output = tmp_path / name
    export_recovery_job(registry_path, job_id, output)
    return output, registry_path, staging


def stage(tmp_path, bundles, corrections=()):
    merge = importlib.import_module("ingestion.collector.app.history_merge")
    with sqlite3.connect(tmp_path / "merge.sqlite") as db:
        merge.stage_inputs(db, bundles, wiki="viwiki", start=START, end=END,
                           corrections=list(corrections))
        revisions = db.execute("SELECT revision_id,status,event_time,page_id,observation_count "
                               "FROM revisions ORDER BY revision_id").fetchall()
        observations = db.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
        return revisions, observations


def correction(revision_id, status="hidden", checked_at="2026-11-05T00:00:00Z"):
    return {"wiki": "viwiki", "revision_id": revision_id, "status": status,
            "checked_at": checked_at, "source": "api", "evidence_sha256": "a" * 64,
            "reviewed": True}


def test_union_counts_overlap_once_preserving_observations_and_null(tmp_path):
    left = bundle(tmp_path, "snapshot", [(1, "2026-11-01T01:00:00Z", None),
                                        (2, "2026-11-02T01:00:00Z", 20)])
    right = bundle(tmp_path, "other-snapshot", [(1, "2026-11-01T01:00:00Z", 10),
                                                (3, "2026-11-03T01:00:00Z", 30)])
    rows, observations = stage(tmp_path, [left, right, left])
    assert [(row[0], row[1], row[4]) for row in rows] == [
        (1, "eligible", 2), (2, "eligible", 1), (3, "eligible", 1)]
    assert observations == 4
    with sqlite3.connect(tmp_path / "merge.sqlite") as db:
        assert db.execute("SELECT COUNT(*) FROM observations WHERE page_id IS NULL").fetchone()[0] == 1


def test_conflicting_timestamp_or_page_quarantines_whole_key(tmp_path):
    left = bundle(tmp_path, "left", [(1, "2026-11-01T01:00:00Z", 10),
                                    (2, "2026-11-02T01:00:00Z", 20)])
    right = bundle(tmp_path, "right", [(1, "2026-11-01T02:00:00Z", 10),
                                      (2, "2026-11-02T01:00:00Z", 21)])
    rows, _ = stage(tmp_path, [right, left])
    assert [(row[0], row[1], row[2], row[3]) for row in rows] == [
        (1, "timestamp_conflict", None, 10), (2, "page_conflict", "2026-11-02T01:00:00.000000Z", None)]


def test_legacy_bridge_page_id_is_not_treated_as_verified_observation(tmp_path):
    bridge = bundle(tmp_path, "bridge", [(1, "2026-11-01T01:00:00Z", 42)], "bridge")
    rows, observations = stage(tmp_path, [bridge])
    assert observations == 1
    assert rows[0][3] is None
    with sqlite3.connect(tmp_path / "merge.sqlite") as db:
        assert db.execute("SELECT page_id FROM observations").fetchone()[0] is None


def test_meta_dt_does_not_override_revision_time_or_create_time_conflict(tmp_path):
    live = bundle(tmp_path, "live", [(1, "2026-11-01T01:00:05Z", 10),
                                     (2, "2026-11-02T02:00:00Z", None)], "live")
    source = bundle(tmp_path, "snapshot", [(1, "2026-11-01T01:00:00Z", 10)])
    rows, _ = stage(tmp_path, [live, source])
    assert [(row[0], row[1], row[2]) for row in rows] == [
        (1, "eligible", "2026-11-01T01:00:00.000000Z"), (2, "unresolved_time", None)]


@pytest.mark.parametrize("counts", ['{"conflicting": 1}', '{}'])
def test_live_bundle_with_lost_or_unknown_conflicts_is_rejected(tmp_path, counts):
    live = bundle(tmp_path, "live", [], "live", counts=counts)
    with pytest.raises(ValueError, match="conflict counter"):
        stage(tmp_path, [live])


@pytest.mark.parametrize("status", ["hidden", "deleted", "inaccessible"])
def test_visibility_correction_excludes_old_observation(tmp_path, status):
    source = bundle(tmp_path, "snapshot", [(1, "2026-11-01T01:00:00Z", 10)])
    rows, _ = stage(tmp_path, [source], [correction(1, status)])
    assert rows[0][1] == status


def test_only_newer_reviewed_public_evidence_restores_visibility(tmp_path):
    source = bundle(tmp_path, "snapshot", [(1, "2026-11-01T01:00:00Z", 10)])
    rows, _ = stage(tmp_path, [source], [correction(1), correction(1, "public", "2026-11-06T00:00:00Z")])
    assert rows[0][1] == "eligible"


def test_unreviewed_or_ambiguous_visibility_fails_closed(tmp_path):
    source = bundle(tmp_path, "snapshot", [])
    records = [correction(1), correction(1, "public")]
    with pytest.raises(ValueError, match="conflicting corrections"):
        stage(tmp_path, [source], records)
    records = [{**correction(1), "reviewed": False}]
    with pytest.raises(ValueError, match="reviewed correction"):
        stage(tmp_path, [source], records)


def test_conflict_outside_requested_interval_is_not_discarded_early(tmp_path):
    source = bundle(tmp_path, "source", [(1, "2026-11-01T01:00:00Z", 10)])
    other = bundle(tmp_path, "other", [(1, "2026-11-03T01:00:00Z", 10)])
    merge = importlib.import_module("ingestion.collector.app.history_merge")
    with sqlite3.connect(tmp_path / "merge.sqlite") as db:
        merge.stage_inputs(db, [source, other], wiki="viwiki", start=START,
                           end="2026-11-02T00:00:00Z", corrections=[])
        assert db.execute("SELECT status FROM revisions").fetchone()[0] == "timestamp_conflict"


def publish(tmp_path, bundles, **options):
    merge = importlib.import_module("ingestion.collector.app.history_merge")
    settings = {"wiki": "viwiki", "start": START, "end": END, "t0": "2026-11-27T00:00:00Z"}
    settings.update(options)
    return merge.merge_bundles(bundles, tmp_path / "published", **settings)


def test_publication_is_versioned_idempotent_and_has_provenance(tmp_path):
    left = bundle(tmp_path, "left", [(1, "2026-11-01T01:00:00Z", 10)])
    right, registry_path = recovery_bridge_bundle(
        tmp_path, "right", [(1, "2026-11-01T01:00:00Z", 10),
                             (2, "2026-11-03T01:00:00Z", 20)])
    first = publish(tmp_path, [left, right], recovery_db=registry_path)
    output = tmp_path / "published" / first["version_id"]
    before = {path.name: path.read_bytes() for path in output.iterdir()}
    second = publish(tmp_path, [right, left, left], recovery_db=registry_path)
    assert first == second
    assert first["revision_count"] == 2
    assert first["observations"] == 3
    assert first["coverage"] == "unverified"
    assert {path.name: path.read_bytes() for path in output.iterdir()} == before
    observations = pq.read_table(output / "observations.parquet").to_pylist()
    manifest = json.loads((output / "_manifest.json").read_text())
    assert {row["source_id"] for row in observations} == {
        source["source_id"] for source in manifest["request"]["sources"]}
    assert set(observations[0]) == {"wiki", "revision_id", "event_time", "page_id", "time_basis", "source_id"}


def test_final_merge_rejects_mutated_recovery_bridge_content(tmp_path):
    source, registry_path = recovery_bridge_bundle(
        tmp_path, "bridge", [(1, "2026-11-01T01:00:00Z", 10)])
    staging = tmp_path / "recovery-staging" / "job-1-recentchanges.sqlite"
    with sqlite3.connect(staging) as db:
        db.execute("UPDATE revisions SET event_time='2026-11-02T01:00:00Z'")

    with pytest.raises(ValueError, match="bridge staging checksum"):
        publish(tmp_path, [source], recovery_db=registry_path)


def test_final_merge_rejects_wal_only_recovery_bridge_mutation(tmp_path):
    source, registry_path = recovery_bridge_bundle(
        tmp_path, "bridge", [(1, "2026-11-01T01:00:00Z", 10)], wal=True)
    staging = tmp_path / "recovery-staging" / "job-1-recentchanges.sqlite"
    reader = sqlite3.connect(staging)
    writer = sqlite3.connect(staging)
    try:
        reader.execute("BEGIN")
        writer.execute("UPDATE revisions SET event_time='2026-11-02T01:00:00Z'")
        writer.commit()
        assert (staging.parent / (staging.name + "-wal")).stat().st_size > 0
        with pytest.raises(ValueError, match="bridge staging changed during export"):
            publish(tmp_path, [source], recovery_db=registry_path)
    finally:
        writer.close()
        reader.close()


@pytest.mark.parametrize("phase", ["build", "retry", "competing_publication"])
@pytest.mark.parametrize("mutation", ["staging", "job"])
def test_final_merge_rechecks_recovery_before_returning(tmp_path, monkeypatch, phase, mutation):
    merge = importlib.import_module("ingestion.collector.app.history_merge")
    source, registry_path = recovery_bridge_bundle(
        tmp_path, "bridge", [(1, "2026-11-01T01:00:00Z", 10)])
    staging = tmp_path / "recovery-staging" / "job-1-recentchanges.sqlite"
    existing = None
    if phase == "retry":
        result = publish(tmp_path, [source], recovery_db=registry_path)
        existing = tmp_path / "published" / result["version_id"]
        before = {path.name: path.read_bytes() for path in existing.iterdir()}

    def mutate_recovery():
        target = staging if mutation == "staging" else registry_path
        with closing(sqlite3.connect(target)) as db:
            if mutation == "staging":
                db.execute("UPDATE run SET complete=0,cursor='synthetic-next-page' WHERE id=1")
            else:
                db.execute("UPDATE jobs SET status='running' WHERE id=1")
            db.commit()

    if phase == "build":
        write_query = merge._write_query

        def mutate_during_write(db, path, *args):
            result = write_query(db, path, *args)
            if path.name == "observations.parquet":
                mutate_recovery()
            return result

        monkeypatch.setattr(merge, "_write_query", mutate_during_write)
    elif phase == "retry":
        verify = merge.verify_publication

        def mutate_during_verification(publication, **kwargs):
            result = verify(publication, **kwargs)
            if publication == existing:
                mutate_recovery()
            return result

        monkeypatch.setattr(merge, "verify_publication", mutate_during_verification)
    else:
        atomic_publish = merge._publish_directory

        def competing_publish(temporary, output):
            atomic_publish(temporary, output)
            mutate_recovery()
            raise FileExistsError("simulated competing publication")

        monkeypatch.setattr(merge, "_publish_directory", competing_publish)

    with pytest.raises(ValueError, match="pagination|completed"):
        publish(tmp_path, [source], recovery_db=registry_path)
    if phase == "build":
        assert list((tmp_path / "published").iterdir()) == []
    elif phase == "retry":
        assert {path.name: path.read_bytes() for path in existing.iterdir()} == before
    else:
        publications = list((tmp_path / "published").iterdir())
        assert len(publications) == 1
        assert merge.verify_publication(publications[0])["coverage"] == "unverified"


def test_final_merge_rejects_snapshot_effective_scope_mismatch(tmp_path):
    source, registry_path, staging = recovery_snapshot_bundle(
        tmp_path, "snapshot", [(1, "2026-10-10T01:00:00Z", 10)])
    with sqlite3.connect(staging) as db:
        db.execute("UPDATE metadata SET value=? WHERE key='start_utc'",
                   ("2026-10-09T00:00:00+00:00",))

    with pytest.raises(ValueError, match="snapshot scope"):
        publish(tmp_path, [source], recovery_db=registry_path)


def test_utc_buckets_include_zero_days_and_clip_partial_week_month(tmp_path):
    source = bundle(tmp_path, "source", [(1, "2026-10-31T23:59:59Z", 10),
                                        (2, "2026-11-01T00:00:00Z", 20),
                                        (3, "2026-11-02T00:00:00Z", 30)],
                    start_utc="2026-10-31T12:00:00Z", end_utc="2026-11-03T00:00:00Z")
    result = publish(tmp_path, [source], start="2026-10-31T12:00:00Z", end="2026-11-03T00:00:00Z")
    rows = pq.read_table(tmp_path / "published" / result["version_id"] / "counts.parquet").to_pylist()
    assert [(row["bucket_start"].strftime("%Y-%m-%d"), row["revision_count"]) for row in rows
            if row["period"] == "week"] == [("2026-10-26", 2), ("2026-11-02", 1)]
    assert [(row["bucket_start"].month, row["revision_count"]) for row in rows
            if row["period"] == "month"] == [(10, 1), (11, 2)]
    october = next(row for row in rows if row["period"] == "month")
    assert october["partial"] is True
    assert october["interval_start"] == datetime.fromisoformat("2026-10-31T12:00:00+00:00")
    empty = bundle(tmp_path, "empty", [])
    result = publish(tmp_path, [empty])
    rows = pq.read_table(tmp_path / "published" / result["version_id"] / "counts.parquet").to_pylist()
    assert [row["revision_count"] for row in rows if row["period"] == "day"] == [0, 0, 0]
    assert all(row["coverage"] == "unverified" for row in rows)


def test_new_correction_builds_replacement_not_additive_version(tmp_path):
    source = bundle(tmp_path, "source", [(1, "2026-11-01T01:00:00Z", 10)])
    old = publish(tmp_path, [source])
    new = publish(tmp_path, [source], corrections=[correction(1)])
    assert old["revision_count"] == 1
    assert new["revision_count"] == 0
    assert new["status_counts"] == {"hidden": 1}
    assert old["version_id"] != new["version_id"]
    assert len(list((tmp_path / "published").iterdir())) == 2


def gap(**changes):
    return {"wiki": "viwiki", "start_utc": "2026-11-02T00:00:00Z", "end_utc": END,
            "status": "gap", "source": "registry", "snapshot": None,
            "method": "checkpoint_observation", "checked_at": "2026-11-05T00:00:00Z",
            "evidence_sha256": "b" * 64, **changes}


def test_gap_evidence_is_sticky_per_intersecting_bucket_only(tmp_path):
    source = bundle(tmp_path, "source", [])
    result = publish(tmp_path, [source], coverage=[gap(), gap(status="unverified")])
    rows = pq.read_table(tmp_path / "published" / result["version_id"] / "counts.parquet").to_pylist()
    assert result["coverage"] == "gap"
    assert [row["coverage"] for row in rows if row["period"] == "day"] == ["unverified", "gap", "gap"]
    with pytest.raises(ValueError, match="coverage evidence"):
        publish(tmp_path, [source], coverage=[gap(status="verified")])


def test_failed_batch_does_not_publish_partial_or_modify_previous(tmp_path, monkeypatch):
    merge = importlib.import_module("ingestion.collector.app.history_merge")
    source = bundle(tmp_path, "source", [(1, "2026-11-01T01:00:00Z", 10)])
    old = publish(tmp_path, [source])
    write = merge._write_query

    def fail_on_revisions(db, path, *args):
        if path.name == "revisions.parquet":
            raise OSError("simulated disk failure")
        return write(db, path, *args)

    with monkeypatch.context() as patch:
        patch.setattr(merge, "_write_query", fail_on_revisions)
        with pytest.raises(OSError, match="simulated disk failure"):
            publish(tmp_path, [source], corrections=[correction(1)])
    assert [path.name for path in (tmp_path / "published").iterdir()] == [old["version_id"]]
    assert publish(tmp_path, [source], corrections=[correction(1)])["revision_count"] == 0


def test_existing_publication_is_verified_on_retry(tmp_path, monkeypatch):
    source = bundle(tmp_path, "source", [])
    result = publish(tmp_path, [source])
    output = tmp_path / "published" / result["version_id"] / "counts.parquet"
    output.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="publication checksum"):
        publish(tmp_path, [source])
    assert output.read_bytes() == b"corrupt"


def test_source_change_after_staging_aborts_publication(tmp_path, monkeypatch):
    merge = importlib.import_module("ingestion.collector.app.history_merge")
    source = bundle(tmp_path, "source", [])
    original = merge.stage_inputs

    def mutate_after_stage(*args, **kwargs):
        result = original(*args, **kwargs)
        with (source / "data.parquet").open("ab") as stream:
            stream.write(b"changed")
        return result

    monkeypatch.setattr(merge, "stage_inputs", mutate_after_stage)
    with pytest.raises(ValueError, match="source bundle changed"):
        publish(tmp_path, [source])
    assert list((tmp_path / "published").iterdir()) == []


def test_old_revision_is_batched_without_streaming_watermark(tmp_path):
    source = bundle(tmp_path, "source", [(1, "2026-11-01T01:00:00Z", 10)])
    result = publish(tmp_path, [source], end="2026-11-01T01:00:00Z")
    assert result["revision_count"] == 0
    result = publish(tmp_path, [source])
    assert result["revision_count"] == 1


def test_untrusted_extra_correction_fields_never_reach_publication(tmp_path):
    source = bundle(tmp_path, "source", [])
    with pytest.raises(ValueError, match="reviewed correction"):
        publish(tmp_path, [source], corrections=[{**correction(1), "raw_payload": "synthetic-sensitive"}])


def test_retry_rejects_another_valid_version_in_expected_directory(tmp_path):
    source = bundle(tmp_path, "source", [])
    old = publish(tmp_path, [source])
    new = publish(tmp_path, [source], corrections=[correction(1)])
    old_dir = tmp_path / "published" / old["version_id"]
    new_dir = tmp_path / "published" / new["version_id"]
    for path in new_dir.iterdir():
        (old_dir / path.name).write_bytes(path.read_bytes())
    with pytest.raises(ValueError, match="publication identity"):
        publish(tmp_path, [source])


def test_crash_after_atomic_publish_is_recoverable_on_retry(tmp_path, monkeypatch):
    merge = importlib.import_module("ingestion.collector.app.history_merge")
    source = bundle(tmp_path, "source", [(1, "2026-11-01T01:00:00Z", 10)])
    atomic_publish = merge._publish_directory

    def crash_after_rename(temporary, output):
        atomic_publish(temporary, output)
        raise OSError("simulated lost response")

    with monkeypatch.context() as patch:
        patch.setattr(merge, "_publish_directory", crash_after_rename)
        with pytest.raises(OSError, match="simulated lost response"):
            publish(tmp_path, [source])
    assert publish(tmp_path, [source])["revision_count"] == 1
    assert len(list((tmp_path / "published").iterdir())) == 1


def test_abandoned_staging_never_counts_as_publication(tmp_path):
    source = bundle(tmp_path, "source", [])
    abandoned = tmp_path / "published" / ".revision-batch-crashed"
    abandoned.mkdir(parents=True)
    (abandoned / "counts.parquet").write_bytes(b"partial")
    result = publish(tmp_path, [source])
    assert result["revision_count"] == 0
    assert (abandoned / "counts.parquet").read_bytes() == b"partial"


def test_cli_build_verify_and_invalid_evidence_are_sanitized(tmp_path, capsys):
    merge = importlib.import_module("ingestion.collector.app.history_merge")
    source = bundle(tmp_path, "source", [])
    arguments = ["build", "--bundle", str(source), "--output-root", str(tmp_path / "published"),
                 "--wiki", "viwiki", "--start", START, "--end", END, "--t0", END]
    assert merge.main(arguments) == 0
    result = json.loads(capsys.readouterr().out)
    assert merge.main(["verify", str(tmp_path / "published" / result["version_id"])]) == 0
    assert json.loads(capsys.readouterr().out) == result
    evidence = tmp_path / "corrections.json"
    evidence.write_text(json.dumps([{**correction(1), "checked_at": None}]))
    assert merge.main(arguments + ["--corrections", str(evidence)]) == 1
    assert json.loads(capsys.readouterr().out) == {"status": "failed", "error": "invalid_input_or_publication"}


def test_verifier_rejects_unexpected_output_files(tmp_path):
    merge = importlib.import_module("ingestion.collector.app.history_merge")
    source = bundle(tmp_path, "source", [])
    result = publish(tmp_path, [source])
    output = tmp_path / "published" / result["version_id"]
    (output / "unintended.txt").write_text("synthetic-sensitive")
    with pytest.raises(ValueError, match="publication files"):
        merge.verify_publication(output)


def test_equivalent_utc_arguments_have_identical_identity(tmp_path):
    source = bundle(tmp_path, "source", [])
    result = publish(tmp_path, [source])
    shifted = publish(tmp_path, [source], start="2026-11-01T07:00:00+07:00",
                      end="2026-11-04T07:00:00+07:00", t0="2026-11-27T07:00:00+07:00")
    assert shifted == result


@pytest.mark.parametrize("values", [
    {"start": "2026-11-04T00:00:00Z"},
    {"start": "2026-11-01T00:00:00"},
    {"wiki": "otherwiki"},
    {"coverage": [gap(raw_payload="synthetic-sensitive")]},
])
def test_invalid_batch_boundary_has_no_publication(tmp_path, values):
    source = bundle(tmp_path, "source", [])
    with pytest.raises(ValueError):
        publish(tmp_path, [source], **values)
    assert not (tmp_path / "published").exists() or not list((tmp_path / "published").iterdir())


def rewrite_output(output, name, rows):
    path = output / name
    schema = pq.read_schema(path)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    manifest_path = output / "_manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["files"][name]["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    manifest_path.write_text(json.dumps(manifest))


def test_verifier_rejects_duplicate_revision_keys_even_when_counts_and_hashes_match(tmp_path):
    merge = importlib.import_module("ingestion.collector.app.history_merge")
    source = bundle(tmp_path, "source", [(1, "2026-11-01T01:00:00Z", 10),
                                        (2, "2026-11-01T01:00:00Z", 20)])
    result = publish(tmp_path, [source])
    output = tmp_path / "published" / result["version_id"]
    rows = pq.read_table(output / "revisions.parquet").to_pylist()
    rows[1]["revision_id"] = rows[0]["revision_id"]
    rewrite_output(output, "revisions.parquet", rows)
    with pytest.raises(ValueError, match="revision keys"):
        merge.verify_publication(output)


def test_verifier_bounds_batches_and_checks_cross_batch_rows(tmp_path, monkeypatch):
    merge = importlib.import_module("ingestion.collector.app.history_merge")
    rows = [(i, "2026-11-01T01:00:00Z", i) for i in range(1, 8195)]
    source = bundle(tmp_path, "source", rows)
    result = publish(tmp_path, [source])
    output = tmp_path / "published" / result["version_id"]
    original = pq.ParquetFile
    calls = []
    opens = []

    class TrackedParquetFile:
        def __init__(self, path, *args, **kwargs):
            self._file = original(path, *args, **kwargs)
            self._path = str(path)
            if self._path.endswith("revisions.parquet"):
                opens.append(kwargs)

        def __getattr__(self, name):
            return getattr(self._file, name)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self._file.close()

        def iter_batches(self, *args, **kwargs):
            if self._path.endswith("revisions.parquet"):
                calls.append((args, kwargs))
            return self._file.iter_batches(*args, **kwargs)

    monkeypatch.setattr(pq, "ParquetFile", TrackedParquetFile)
    assert merge.verify_publication(output) == result
    assert calls == [((), {"batch_size": 8192, "use_threads": False})]
    assert opens == [{}, {"pre_buffer": False}]
    revisions = pq.read_table(output / "revisions.parquet").to_pylist()
    original_id = revisions[8192]["revision_id"]
    revisions[8192]["revision_id"] = revisions[8191]["revision_id"]
    rewrite_output(output, "revisions.parquet", revisions)
    with pytest.raises(ValueError, match="revision keys"):
        merge.verify_publication(output)
    revisions[8192]["revision_id"] = original_id
    revisions[8192]["status"] = "not-a-status"
    rewrite_output(output, "revisions.parquet", revisions)
    with pytest.raises(ValueError, match="invalid published revision"):
        merge.verify_publication(output)


def test_intra_source_duplicates_and_conflicts_remain_visible_across_sources(tmp_path):
    source = bundle(tmp_path, "source", [
        (1, "2026-11-01T01:00:00Z", 10), (1, "2026-11-01T01:00:00Z", 10),
        (2, "2026-11-01T01:00:00Z", 20), (2, "2026-11-01T02:00:00Z", 20),
        (3, "2026-11-01T01:00:00Z", 30), (3, "2026-11-01T01:00:00Z", 31)])
    other, registry_path = recovery_bridge_bundle(
        tmp_path, "other", [(1, "2026-11-01T01:00:00Z", 10),
                             (2, "2026-11-01T01:00:00Z", 20),
                             (3, "2026-11-01T01:00:00Z", 30)])
    rows, observations = stage(tmp_path, [source, other])
    assert [(row[0], row[1]) for row in rows] == [
        (1, "eligible"), (2, "timestamp_conflict"), (3, "page_conflict")]
    assert observations == 9
    assert publish(tmp_path, [source, other], recovery_db=registry_path)["revision_count"] == 1


@pytest.mark.parametrize("status", ["hidden", "deleted", "inaccessible"])
@pytest.mark.parametrize("reexclude", [False, True])
def test_stale_public_and_reexclusion_never_restore_restricted_revision(tmp_path, status, reexclude):
    source = bundle(tmp_path, "source", [(1, "2026-11-01T01:00:00Z", 10)])
    records = [correction(1, "public", "2026-11-04T00:00:00Z"), correction(1, status)]
    if reexclude:
        records.extend([correction(1, "public", "2026-11-06T00:00:00Z"),
                        correction(1, status, "2026-11-07T00:00:00Z")])
    rows, _ = stage(tmp_path, [source], list(reversed(records)))
    assert rows[0][1] == status
    result = publish(tmp_path, [source], corrections=records)
    assert result["revision_count"] == 0
    assert result["status_counts"] == {status: 1}


@pytest.mark.parametrize("metadata", [
    {"source_sha256": "synthetic-private"},
    {"requested_start_utc": "synthetic-private"},
])
def test_source_metadata_cannot_copy_private_free_text_into_publication(tmp_path, metadata):
    source = bundle(tmp_path, "source", [], **metadata)
    with pytest.raises(ValueError):
        publish(tmp_path, [source])
    assert not list((tmp_path / "published").iterdir())


def test_live_source_metadata_time_basis_is_not_free_text(tmp_path):
    source = bundle(tmp_path, "source", [], "live", time_basis="synthetic-private")
    with pytest.raises(ValueError):
        publish(tmp_path, [source])
