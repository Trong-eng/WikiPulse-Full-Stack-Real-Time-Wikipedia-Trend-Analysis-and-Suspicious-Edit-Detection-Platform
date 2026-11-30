"""Ingress values do not bake in addresses and only publish the dashboard."""

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_ingress_values_use_one_subnet_and_allocation_pair():
    script = ROOT / 'deploy/eks/render-ingress-values.py'
    result = subprocess.run([sys.executable, str(script), '--subnet', 'subnet-0123456789abcdef0',
                             '--eip', 'eipalloc-0123456789abcdef0'], check=True, capture_output=True, text=True)
    values = json.loads(result.stdout)
    annotations = values['service']['annotations']
    assert annotations['service.beta.kubernetes.io/aws-load-balancer-eip-allocations'] == 'eipalloc-0123456789abcdef0'
    assert annotations['service.beta.kubernetes.io/aws-load-balancer-subnets'] == 'subnet-0123456789abcdef0'
    assert values['service']['spec']['loadBalancerClass'] == 'service.k8s.aws/nlb'
    assert values['ingressRoute']['dashboard']['enabled'] is False


def test_ingress_rejects_missing_or_multiple_addresses():
    script = ROOT / 'deploy/eks/render-ingress-values.py'
    base = [sys.executable, str(script), '--subnet', 'subnet-0123456789abcdef0']
    assert subprocess.run(base, capture_output=True).returncode != 0
    assert subprocess.run(base + ['--subnet', 'subnet-1123456789abcdef0',
                                  '--eip', 'eipalloc-0123456789abcdef0'],
                          capture_output=True).returncode != 0
    assert subprocess.run(base + ['--eip', 'eipalloc-0123456789abcdef0',
                                  '--eip', 'eipalloc-1123456789abcdef0'],
                          capture_output=True).returncode != 0


def test_ingress_routes_only_dashboard_and_uses_letsencrypt_http01():
    source = (ROOT / 'deploy/eks/ingress.yaml').read_text(encoding='utf-8')
    assert 'wikipulse.recruitai.io.vn' in source
    assert 'name: dashboard' in source
    assert 'name: api' not in source
    assert 'letsencrypt.org' in source and 'ingressClassName: traefik' in source
