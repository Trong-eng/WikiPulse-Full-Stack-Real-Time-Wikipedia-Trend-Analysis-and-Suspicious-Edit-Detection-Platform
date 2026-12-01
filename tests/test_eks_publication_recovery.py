"""Guard the checked-in, opt-in snapshot-serving recovery manifest."""

import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
PUBLICATION = ROOT / "deploy" / "eks" / "history" / "publication"


def test_dashboard_serving_manifest_is_opt_in_and_does_not_embed_secrets():
    manifest = json.loads((PUBLICATION / 'dashboard-serving.json').read_text())
    deployment = next(x for x in manifest['items'] if x['kind'] == 'Deployment')
    service = next(x for x in manifest['items'] if x['kind'] == 'Service')
    assert deployment['spec']['replicas'] == 0
    assert service['spec']['selector'] == deployment['spec']['selector']['matchLabels']
    pod = deployment['spec']['template']['spec']
    assert pod['automountServiceAccountToken'] is False
    env_names = {e['name'] for c in pod['containers'] + pod['initContainers']
                 for e in c.get('env', [])}
    assert env_names <= {'DASHBOARD_API_URL', 'PIPELINE_MODE', 'WIKI_ALLOWLIST',
                         'HOME', 'TMPDIR', 'PYTHONDONTWRITEBYTECODE', 'DASHBOARD_HISTORY_SOURCE'}
    assert all('@sha256:' in c['image'] for c in pod['containers'] + pod['initContainers'])


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
def test_selection_is_pinned_and_validated(wiki):
    from ingestion.collector.app.history_eks_transfer import FILES, validate_manifest

    root = PUBLICATION / 'selection' / wiki
    manifest = json.loads((root / 'manifest.json').read_text())
    receipt = json.loads((root / 'receipt.json').read_text())
    assert receipt['wiki'] == wiki
    assert receipt['bucket'] and receipt['prefix'].startswith('history/')
    assert set(receipt['files']) == FILES
    assert all(receipt['files'].values())
    validate_manifest(manifest, expected_sha256=receipt['manifest_sha256'],
                      expected_wiki=wiki, expected_version=receipt['version'])


def test_publication_recovery_remains_opt_in_and_separate_from_live():
    resources = json.loads((PUBLICATION / "serving.json").read_text())['items']
    deployment = next(item for item in resources if item['kind'] == 'Deployment')
    service = next(item for item in resources if item['kind'] == 'Service')
    assert deployment['spec']['replicas'] == 0
    pod = deployment['spec']['template']['spec']
    assert not pod['automountServiceAccountToken']
    assert service['spec']['selector'] == deployment['spec']['selector']['matchLabels']
    api = next(c for c in pod['containers'] if c['name'] == 'api')
    assert pod['initContainers'][0]['image'] == api['image']
    assert '@sha256:' in api['image']
    env = {v['name']: v.get('value') for v in api['env']}
    assert 'HISTORY_CONTINUITY_DATABASES' not in env
    assert set(json.loads(env['HISTORY_PUBLICATIONS'])) == {'enwiki', 'viwiki'}
    history = next(v for v in pod['volumes'] if v['name'] == 'history')
    assert history['persistentVolumeClaim']['readOnly']


def test_proxy_rejects_v2_continuity_and_preserves_pinned_init():
    proxy = (PUBLICATION / 'nginx.conf').read_text()
    assert 'location ^~ /api/v2/history { return 404; }' in proxy
    stage = (PUBLICATION / 'stage.py').read_text()
    assert 'copy_publication(' in stage
    assert 'expected_sha256=selection["manifest_sha"]' in stage


def test_selection_uses_new_loader_directory_without_accepting_traversal(monkeypatch):
    spec = importlib.util.spec_from_file_location('publication_stage', PUBLICATION / 'stage.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for wiki in ('enwiki', 'viwiki'):
        monkeypatch.setenv(f'HISTORY_{wiki.upper()}_VERSION', 'a' * 64)
        monkeypatch.setenv(f'HISTORY_{wiki.upper()}_MANIFEST_SHA', 'b' * 64)
        monkeypatch.setenv(f'HISTORY_{wiki.upper()}_SOURCE_DIR', f'{wiki}-new-loader')
    assert module.read_selections()['enwiki']['source_dir'] == 'enwiki-new-loader'
    monkeypatch.setenv('HISTORY_ENWIKI_SOURCE_DIR', '../outside')
    with pytest.raises(ValueError):
        module.read_selections()


def test_stage_rejects_wrong_marker_before_copy(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location('publication_stage_guard', PUBLICATION / 'stage.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, 'HISTORY', tmp_path)
    monkeypatch.setenv('HISTORY_ENWIKI_VERSION', 'a' * 64)
    monkeypatch.setenv('HISTORY_ENWIKI_MANIFEST_SHA', 'b' * 64)
    monkeypatch.setenv('HISTORY_ENWIKI_SOURCE_DIR', 'enwiki-loader')
    monkeypatch.setenv('HISTORY_VIWIKI_VERSION', 'c' * 64)
    monkeypatch.setenv('HISTORY_VIWIKI_MANIFEST_SHA', 'd' * 64)
    monkeypatch.setenv('HISTORY_VIWIKI_SOURCE_DIR', 'viwiki-loader')
    source = tmp_path / 'enwiki-loader'
    source.mkdir()
    (source / '_TRANSFER_VERIFIED').write_text('wrong\n')
    calls = []
    monkeypatch.setattr(module, 'copy_publication', lambda *args, **kwargs: calls.append(args))
    with pytest.raises(ValueError, match='transfer marker mismatch'):
        module.main()
    assert not calls
