"""Install the frontier committer for one of the previously transferred Ohio wikis."""

import argparse
import hashlib
import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from ingestion.collector.app.history_pg_eks_viwiki import SCHEMAS
from ingestion.collector.app.history_pg_frontier_repair import install_frontier_repair
from ingestion.collector.app.history_pg_invalid import install_invalid_records
from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator
from ingestion.collector.app.history_pg_retained_gap import retained_gap_tables


def stage_source_tail(db, wiki, path):
    raw = path.read_bytes()
    receipt = json.loads(raw)
    start, end = (datetime.fromisoformat(receipt[key]) for key in ('from', 'to'))
    offsets, earlier = receipt['end_next_offsets'], receipt['start_next_offsets']
    if (not start.utcoffset() == end.utcoffset() == timedelta(0)
            or not 0 < (end - start).total_seconds() <= 300
            or receipt['wiki_revision_counts'] != {'enwiki': 0, 'viwiki': 0}
            or set(offsets) != set(earlier)
            or not all(type(offsets[k]) is int and type(earlier[k]) is int
                       and 0 <= earlier[k] < offsets[k] for k in offsets)):
        raise ValueError('tail receipt is not a bounded empty source interval')
    origins = receipt['sources']
    if set(origins) != {'codfw.mediawiki.recentchange', 'eqiad.mediawiki.recentchange'}:
        raise ValueError('tail receipt omits a source origin')
    for item in origins.values():
        left, right = item['left_anchor'],item['right_anchor']
        if not (datetime.fromisoformat(left[1]) <= start < end <= datetime.fromisoformat(right[1])
                and left[0] < right[0] and item['offset_count'] >= right[0]-left[0]+1):
            raise ValueError('source anchors do not bracket the receipt')
    source, instance, cluster, topic_id, topic = db.execute('''
        SELECT c.identity,k.instance_id,k.cluster_id,k.topic_id,k.topic_name
        FROM policy2_collector_source c JOIN policy2_kafka_streams k USING(wiki)
        WHERE c.wiki=%s''',(wiki,)).fetchone()
    if receipt['topic_id'] != topic_id or set(offsets) != {
        str(part) for part, in db.execute('SELECT partition FROM policy2_kafka_checkpoints WHERE wiki=%s',(wiki,))
    }:
        raise ValueError('source receipt does not match the deployed Kafka topic')
    if not db.execute('SELECT 1 FROM policy2_observed_gaps WHERE wiki=%s AND start_time=%s',
                      (wiki,end.timestamp())).fetchone():
        raise ValueError('tail receipt does not end at the recorded interruption')
    row = (wiki,start.timestamp(),end.timestamp(),source,instance,cluster,topic_id,topic,offsets,
           hashlib.sha256(raw).hexdigest())
    db.execute('''INSERT INTO policy2_frontier_source_windows
        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING''',
               (*row[:8],Jsonb(offsets),row[9]))
    if db.execute('SELECT * FROM policy2_frontier_source_windows WHERE wiki=%s AND start_time=%s',row[:2]
                  ).fetchone() != row:
        raise ValueError('conflicting source tail receipt')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('wiki', choices=SCHEMAS)
    parser.add_argument('--tail-receipt', type=Path)
    parser.add_argument('--invalid-record-recovery', action='store_true')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--common-recentchanges', action='store_true')
    mode.add_argument('--archive-common', action='store_true')
    args = parser.parse_args()
    wiki = args.wiki
    schema = SCHEMAS[wiki]
    with psycopg.connect(host=os.environ.get('CONTINUITY_PG_HOST','continuity-postgres'),
                         port=os.environ.get('CONTINUITY_PG_PORT','5432'),dbname='continuity',
                         user=os.environ['POSTGRES_USER'],password=os.environ.get('POSTGRES_PASSWORD'),
                         autocommit=True,connect_timeout=10) as db, db.transaction():
        db.execute("SET LOCAL lock_timeout='8s'")
        db.execute(sql.SQL('SET LOCAL search_path TO {}').format(sql.Identifier(schema)))
        history, old_job = map(sql.Identifier, retained_gap_tables(wiki))
        if not db.execute(sql.SQL('SELECT 1 FROM state s JOIN {} r USING(wiki) '
                                  'WHERE s.wiki=%s AND s.tx>=r.start_time').format(history),(wiki,)).fetchone():
            raise ValueError('Ohio retained gap was not found')
        if db.execute(sql.SQL('SELECT 1 FROM {} LIMIT 1').format(old_job)).fetchone():
            raise ValueError('legacy RecentChanges request still active')
        writer = wiki+'_continuity_writer'
        install_frontier_repair(db,wiki,'wp_tx_'+uuid4().hex,worker=writer,reader=wiki+'_continuity_reader')
        if args.common_recentchanges or args.archive_common:
            db.execute('SELECT policy2_frontier_archive_jobs(%s,%s)', (wiki,args.archive_common))
        if args.invalid_record_recovery:
            install_invalid_records(db, worker=writer)
        if args.tail_receipt:
            stage_source_tail(db, wiki, args.tail_receipt)
        db.execute(sql.SQL('GRANT SELECT ON policy2_shadow_advancer TO {}').format(sql.Identifier(writer)))
        if db.execute("SELECT to_regprocedure('phase4_commit_viwiki_gap()')").fetchone()[0]:
            db.execute(sql.SQL('REVOKE EXECUTE ON FUNCTION phase4_commit_viwiki_gap() FROM {}')
                       .format(sql.Identifier(writer)))
        assert db.execute("SELECT has_column_privilege(%s,'state','tx','UPDATE')",(writer,)).fetchone() == (False,)
        with db.transaction(force_rollback=True):
            db.execute(sql.SQL('SET LOCAL ROLE {}').format(sql.Identifier(writer)))
            MonotonicCoordinator(db).initialize()
        print(f'{wiki} frontier recovery ready',flush=True)


if __name__ == '__main__':
    main()
