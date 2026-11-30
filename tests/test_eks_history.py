"""History staging must not alter the active API or start on partial downloads."""

import hashlib
import json
from pathlib import Path
from uuid import UUID

import pytest

ROOT = Path(__file__).resolve().parents[1] / "deploy/eks/history"


def resources(name):
    return json.loads((ROOT / name).read_text(encoding="utf-8"))["items"]


def test_separate_history_claims_and_iam_service_account():
    items = resources("storage.json")
    claims = {item["metadata"]["name"]: item for item in items if item["kind"] == "PersistentVolumeClaim"}
    assert set(claims) == {"history-data", "history-scratch"}
    assert all(c["spec"]["storageClassName"] == "gp3-wikipulse" for c in claims.values())
    assert all(c["spec"]["accessModes"] == ["ReadWriteOnce"] for c in claims.values())
    assert any(item["kind"] == "ServiceAccount" and item["metadata"]["name"] == "history-loader"
               for item in items)


def test_loaders_use_pinned_download_and_do_not_retry_partial_output():
    items = resources("loaders.json")
    assert {i["metadata"]["name"] for i in items} == {"history-loader-enwiki", "history-loader-viwiki"}
    for item in items:
        wiki = item["metadata"]["name"].removeprefix("history-loader-")
        spec = item["spec"]
        pod = spec["template"]["spec"]
        assert spec["backoffLimit"] == 0 and pod["restartPolicy"] == "Never"
        assert pod["serviceAccountName"] == "history-loader"
        assert pod["nodeSelector"] == {"wikipulse.io/history-node": "true"}
        container = pod["containers"][0]
        assert container["command"] == ["python", "-m", "ingestion.collector.app.history_eks_s3"]
        args = container["args"]
        assert args[0] == "download" and args[args.index("--expected-wiki") + 1] == wiki
        assert all(flag in args for flag in ("--receipt", "--manifest", "--expected-sha256", "--expected-version"))
        assert args[args.index("--destination") + 1] == f"/history/{wiki}-$(PUBLICATION_VERSION)-$(POD_UID)"
        uid_env = next(e for e in container["env"] if e["name"] == "POD_UID")
        assert uid_env["valueFrom"]["fieldRef"]["fieldPath"] == "metadata.uid"


def test_history_api_is_isolated_and_requires_verified_snapshots():
    items = resources("api.json")
    deployment = next(i for i in items if i["kind"] == "Deployment")
    service = next(i for i in items if i["kind"] == "Service")
    pod = deployment["spec"]["template"]["spec"]
    assert deployment["metadata"]["name"] == "api-history"
    assert service["metadata"]["name"] == "api-history"
    assert service["spec"]["selector"] == {"app.kubernetes.io/name": "wikipulse-api-history"}
    assert pod["automountServiceAccountToken"] is False
    assert pod["nodeSelector"] == {"wikipulse.io/history-node": "true"}
    mount = next(m for m in pod["containers"][0]["volumeMounts"] if m["name"] == "history")
    assert mount["readOnly"] is True
    init = pod["initContainers"][0]
    assert init["command"] == ["python", "-m", "deploy.eks.history.check_selection"]
    assert init["envFrom"] == pod["containers"][0]["envFrom"]
    mounts = {m["name"]: m for m in init["volumeMounts"]}
    assert all(mounts[name]["readOnly"] for name in ("history", "trusted-enwiki", "trusted-viwiki"))
    volumes = {v["name"]: v for v in pod["volumes"]}
    assert volumes["trusted-enwiki"]["configMap"]["name"] == "history-transfer-enwiki"
    assert volumes["trusted-viwiki"]["configMap"]["name"] == "history-transfer-viwiki"


def test_slow_publication_load_is_guarded_by_startup_probe():
    deployment = next(i for i in resources("api.json") if i["kind"] == "Deployment")
    api = deployment["spec"]["template"]["spec"]["containers"][0]
    probe = api["startupProbe"]
    assert probe["tcpSocket"]["port"] == "http"
    assert probe["periodSeconds"] * probe["failureThreshold"] >= 90 * 60
    assert api["livenessProbe"]["tcpSocket"]["port"] == "http"
    assert api["resources"]["limits"]["memory"] == "3Gi"
    assert api["resources"]["limits"]["cpu"] == "1500m"


def test_history_api_explicitly_runs_one_uvicorn_worker():
    deployment = next(i for i in resources("api.json") if i["kind"] == "Deployment")
    assert deployment["spec"]["replicas"] == 1
    api = deployment["spec"]["template"]["spec"]["containers"][0]
    command = api["command"]
    assert command[:2] == ["uvicorn", "api.app.main:app"]
    assert command.count("--workers") == 1
    assert command[command.index("--workers") + 1] == "1"
    assert "--reload" not in command
    assert "args" not in api


def test_selection_requires_correct_markers_and_exact_api_paths(tmp_path):
    from deploy.eks.history.check_selection import validate_selection
    from ingestion.collector.app.history_eks_transfer import FILES, build_manifest, manifest_bytes

    uid = str(UUID(int=1))
    selections, indexes, frozen, env = {}, {}, {}, {}
    trusted = tmp_path / "trusted"
    for wiki in ("enwiki", "viwiki"):
        version = ("a" if wiki == "enwiki" else "b") * 64
        directory = tmp_path / f"{wiki}-{version}-{uid}"
        directory.mkdir()
        for name in FILES:
            path = directory / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes((wiki + name).encode())
        manifest = build_manifest(directory, wiki=wiki, version=version)
        encoded = manifest_bytes(manifest)
        digest = hashlib.sha256(encoded).hexdigest()
        (trusted / wiki).mkdir(parents=True)
        (trusted / wiki / "manifest.json").write_bytes(encoded)
        (directory / "_TRANSFER_VERIFIED").write_text(digest + "\n", encoding="utf-8")
        env.update({f"{wiki.upper()}_VERSION": version, f"{wiki.upper()}_POD_UID": uid,
                    f"{wiki.upper()}_MANIFEST_SHA256": digest})
        selections[wiki] = {"directory": str(directory / "publication"), "version_id": version,
                            "dataset_kind": "observed"}
        indexes[wiki] = str(directory / "page-index.sqlite")
        receipt = {"format": 1, "wiki": wiki, "scope_start": 1, "tx": 2, "generation": 1,
                   "fence_count": 0, "conflict_count": 0,
                   "capture_lower": "2026-11-29T00:00:00+00:00",
                   "capture_upper": "2026-11-29T00:00:01+00:00",
                   "snapshot_sha256": manifest["files"]["canonical.sqlite"]["sha256"],
                   "snapshot_bytes": manifest["files"]["canonical.sqlite"]["bytes"]}
        receipt_bytes = json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()
        frozen[wiki] = {"path": str(directory / "canonical.sqlite"), "receipt": receipt,
                        "receipt_sha256": hashlib.sha256(receipt_bytes).hexdigest()}
    env.update(HISTORY_PUBLICATIONS=json.dumps(selections), HISTORY_PAGE_INDEXES=json.dumps(indexes),
               HISTORY_FROZEN_SNAPSHOTS=json.dumps(frozen),
               HISTORY_FROZEN_SNAPSHOTS_SHA256=hashlib.sha256(
                   json.dumps(frozen, sort_keys=True, separators=(",", ":")).encode()).hexdigest())
    validate_selection(env, root=tmp_path, manifests_root=trusted)
    no_frozen = {key: value for key, value in env.items() if not key.startswith("HISTORY_FROZEN_")}
    validate_selection(no_frozen, root=tmp_path, manifests_root=trusted)
    for key in ("HISTORY_CONTINUITY_DATABASES", "HISTORY_CONTINUITY_POSTGRES_DSN"):
        with pytest.raises(ValueError):
            validate_selection({**env, key: ""}, root=tmp_path, manifests_root=trusted)
    wrong = json.loads(env["HISTORY_FROZEN_SNAPSHOTS"])
    wrong["enwiki"]["path"] = str(tmp_path / "wrong.sqlite")
    encoded_wrong = json.dumps(wrong, sort_keys=True, separators=(",", ":")).encode()
    with pytest.raises(ValueError):
        validate_selection({**env, "HISTORY_FROZEN_SNAPSHOTS": encoded_wrong.decode(),
                            "HISTORY_FROZEN_SNAPSHOTS_SHA256": hashlib.sha256(encoded_wrong).hexdigest()},
                           root=tmp_path, manifests_root=trusted)
    wrong = json.loads(env["HISTORY_FROZEN_SNAPSHOTS"])
    wrong["enwiki"]["receipt"]["fence_count"] = 1
    encoded_wrong = json.dumps(wrong, sort_keys=True, separators=(",", ":")).encode()
    with pytest.raises(ValueError):
        validate_selection({**env, "HISTORY_FROZEN_SNAPSHOTS": encoded_wrong.decode(),
                            "HISTORY_FROZEN_SNAPSHOTS_SHA256": hashlib.sha256(encoded_wrong).hexdigest()},
                           root=tmp_path, manifests_root=trusted)
    indexes["enwiki"] = str(tmp_path / "wrong.sqlite")
    env["HISTORY_PAGE_INDEXES"] = json.dumps(indexes)
    with pytest.raises(ValueError):
        validate_selection(env, root=tmp_path, manifests_root=trusted)
    indexes["enwiki"] = str(tmp_path / f"enwiki-{'a' * 64}-{uid}" / "page-index.sqlite")
    env["HISTORY_PAGE_INDEXES"] = json.dumps(indexes)
    marker = tmp_path / f"enwiki-{'a' * 64}-{uid}" / "_TRANSFER_VERIFIED"
    marker.write_text("d" * 64 + "\n", encoding="utf-8")
    with pytest.raises(ValueError):
        validate_selection(env, root=tmp_path, manifests_root=trusted)
    marker.unlink()
    with pytest.raises(ValueError):
        validate_selection(env, root=tmp_path, manifests_root=trusted)
    marker.write_text(env["ENWIKI_MANIFEST_SHA256"] + "\n", encoding="utf-8")
    (marker.parent / "canonical.sqlite").write_bytes(b"tampered")
    with pytest.raises(ValueError, match="checksum"):
        validate_selection(env, root=tmp_path, manifests_root=trusted)
