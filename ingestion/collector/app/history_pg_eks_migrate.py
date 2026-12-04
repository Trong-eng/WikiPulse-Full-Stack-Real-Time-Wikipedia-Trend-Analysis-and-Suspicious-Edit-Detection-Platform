"""Import one pinned local snapshot into a new EKS PostgreSQL shadow schema."""

import json
import os
import re
import sys
from pathlib import Path


def snapshot_target(wiki, key, version, digest):
    prefix = 'history/staging/continuity-shadow-20261201/'
    if (wiki not in {'enwiki', 'viwiki'} or not isinstance(version, str) or not version
            or not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest)
            or key != prefix + wiki + '-' + digest + '.sqlite'):
        raise ValueError('invalid snapshot selection')
    return 'wp_shadow_import_' + wiki + '_20261201'


def run():
    import boto3
    import psycopg
    from psycopg import sql

    from ingestion.collector.app.history_pg_migration import migrate_sqlite
    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

    wiki, key, version, digest = (os.environ[name] for name in
                                  ('SNAPSHOT_WIKI', 'SNAPSHOT_KEY', 'SNAPSHOT_VERSION', 'SNAPSHOT_SHA256'))
    schema = snapshot_target(wiki, key, version, digest)
    bucket = 'wikipulse-demo-history-343781771123-ap-southeast-1'
    path = Path('/scratch/snapshot.sqlite')
    with path.open('xb') as target:
        boto3.client('s3', region_name='ap-southeast-1').download_fileobj(
            bucket, key, target, ExtraArgs={'VersionId': version})
    path.chmod(0o400)
    with psycopg.connect(host='continuity-postgres', dbname='continuity', user=os.environ['PGUSER'],
                         password=os.environ['PGPASSWORD'], connect_timeout=10, autocommit=True) as db:
        with db.transaction():
            if db.execute('SELECT 1 FROM pg_namespace WHERE nspname=%s', (schema,)).fetchone():
                raise ValueError('shadow schema already exists')
            db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
            db.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))
            MonotonicCoordinator(db).initialize()
            result = migrate_sqlite(path, db, wiki=wiki, source_cluster='local-snapshot',
                                    backup_dir='/scratch', policy2=True,
                                    prechecked_snapshot_sha256=digest)
            state = db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone()
            fence = db.execute('SELECT count(*) FROM reconciliation_fences WHERE wiki=%s', (wiki,)).fetchone()
            if not state or fence != (1,):
                raise ValueError('imported shadow fence unavailable')
            print(json.dumps({'wiki': wiki, 'schema': schema, 'tx': state[0],
                              'revisions': result['revisions']['count'], 'fences': fence[0],
                              'cutover': False}), flush=True)


def main():
    try:
        run()
        return 0
    except Exception as error:
        print(f'shadow import stopped: {type(error).__name__}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
