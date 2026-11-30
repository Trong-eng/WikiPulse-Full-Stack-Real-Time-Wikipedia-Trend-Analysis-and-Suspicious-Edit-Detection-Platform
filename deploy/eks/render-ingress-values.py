"""Render Traefik Helm values for one allocated EIP and subnet."""

import argparse
import json
import re


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--subnet', action='append', required=True)
    parser.add_argument('--eip', action='append', required=True)
    args = parser.parse_args()
    for label, items, prefix in (('subnet', args.subnet, 'subnet-'), ('EIP', args.eip, 'eipalloc-')):
        if len(items) != 1 or any(
                not re.fullmatch(prefix + r'(?:[a-f0-9]{8}|[a-f0-9]{17})', item) for item in items):
            parser.error(f'exactly one valid {label} identifier is required')
    annotations = {
        'service.beta.kubernetes.io/aws-load-balancer-scheme': 'internet-facing',
        'service.beta.kubernetes.io/aws-load-balancer-nlb-target-type': 'ip',
        'service.beta.kubernetes.io/aws-load-balancer-eip-allocations': ','.join(args.eip),
        'service.beta.kubernetes.io/aws-load-balancer-subnets': ','.join(args.subnet),
    }
    print(json.dumps({'service': {'spec': {'type': 'LoadBalancer',
                                          'loadBalancerClass': 'service.k8s.aws/nlb'},
                                  'annotations': annotations},
                      'ingressClass': {'enabled': True, 'isDefaultClass': False, 'name': 'traefik'},
                      'deployment': {'replicas': 2},
                      'ingressRoute': {'dashboard': {'enabled': False}},
                      'providers': {'kubernetesIngress': {'enabled': True}},
                      'api': {'dashboard': False}}, indent=2))


if __name__ == '__main__':
    main()
