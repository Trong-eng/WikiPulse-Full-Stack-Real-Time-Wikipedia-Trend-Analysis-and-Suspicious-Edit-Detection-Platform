import hashlib
import json
import sqlite3

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from ingestion.collector.app.history_export import export_parquet  # noqa: E402
from ingestion.collector.app.history_verify_bundle import verify_bundle  # noqa: E402


def make_bundle(tmp_path):
    source, output = tmp_path / "bridge.sqlite", tmp_path / "bridge.parquet"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE revisions (wiki TEXT, revision_id INTEGER, event_time TEXT)")
        db.execute("INSERT INTO revisions VALUES ('viwiki',12,'2026-11-01T01:00:00Z')")
        db.execute("CREATE TABLE run (id INTEGER, wiki TEXT, start TEXT, end TEXT, complete INTEGER, missing INTEGER)")
        db.execute("INSERT INTO run VALUES (1,'viwiki','2026-11-01T00:00:00Z','2026-11-02T00:00:00Z',0,0)")
    export_parquet(source, output, "bridge")
    return output


def test_verifies_bundle_but_does_not_claim_coverage(tmp_path):
    result = verify_bundle(make_bundle(tmp_path))
    assert result["rows"] == 1
    assert result["integrity"] == "validated"
    assert result["coverage"] == "unverified"
    assert result["pagination_complete"] is False


def test_rejects_manifest_tampering(tmp_path):
    bundle = make_bundle(tmp_path)
    path = bundle / "_manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["pagination_complete"] = True
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="metadata"):
        verify_bundle(bundle)


def test_rejects_path_traversal_in_manifest(tmp_path):
    bundle = make_bundle(tmp_path)
    path = bundle / "_manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["parquet_file"] = "../other.parquet"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="filename"):
        verify_bundle(bundle)


def test_empty_bundle_requires_provenance_and_exact_schema(tmp_path):
    bundle = tmp_path / "invalid.parquet"
    bundle.mkdir()
    fields = ["wiki", "revision_id", "event_time", "page_id", "source_kind", "coverage",
              "snapshot_version", "bridge_pagination_complete", "bridge_missing_id", "time_basis",
              "export_id", "source_index_sha256", "user"]
    schema = pa.schema([(name, pa.string()) for name in fields], metadata={b"wikipulse_history": b"{}"})
    pq.write_table(pa.Table.from_pylist([], schema=schema), bundle / "data.parquet")
    digest = hashlib.sha256((bundle / "data.parquet").read_bytes()).hexdigest()
    manifest = {"manifest_version": 1, "parquet_file": "data.parquet", "parquet_sha256": digest,
                "rows": 0, "coverage": "unverified", "source_kind": "bridge", "wiki": "viwiki",
                "export_id": "fake", "start_utc": "2026-11-01T00:00:00Z", "end_utc": "2026-11-02T00:00:00Z"}
    (bundle / "_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError):
        verify_bundle(bundle)


def test_extra_sensitive_column_is_rejected_even_when_hash_matches(tmp_path):
    bundle = make_bundle(tmp_path)
    parquet = bundle / "data.parquet"
    table = pq.read_table(parquet).append_column("user", pa.array(["private"]))
    pq.write_table(table, parquet)
    path = bundle / "_manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["parquet_sha256"] = hashlib.sha256(parquet.read_bytes()).hexdigest()
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="schema"):
        verify_bundle(bundle)


def test_extra_sensitive_footer_metadata_is_rejected(tmp_path):
    bundle = make_bundle(tmp_path)
    parquet = bundle / "data.parquet"
    table = pq.read_table(parquet)
    footer = json.loads(table.schema.metadata[b"wikipulse_history"])
    footer["user"] = "private"
    table = table.replace_schema_metadata({b"wikipulse_history": json.dumps(footer).encode()})
    pq.write_table(table, parquet)
    path = bundle / "_manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["user"] = "private"
    manifest["parquet_sha256"] = hashlib.sha256(parquet.read_bytes()).hexdigest()
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="metadata"):
        verify_bundle(bundle)
