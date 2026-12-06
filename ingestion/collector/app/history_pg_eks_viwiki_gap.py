"""Commit a verified RecentChanges gap using the restricted viwiki PostgreSQL role."""

from psycopg import sql

from ingestion.collector.app.history_pg_shadow_advance import VIWIKI_CUTOVER_SCHEMA
from ingestion.collector.app.history_pg_shadow_gap import merge_shadow_gap


def _body(schema):
    return f'''
    DECLARE s record; f record; g record; pinned jsonb;
    BEGIN
        SELECT * INTO STRICT s FROM {schema}.state WHERE wiki='viwiki' FOR UPDATE;
        SELECT * INTO STRICT f FROM {schema}.reconciliation_fences WHERE wiki='viwiki' FOR UPDATE;
        IF f.frontier<>s.tx OR f.query_start<>s.tx OR f.query_end<=s.tx OR f.query_end>s.tx+300
           OR f.query_end>extract(epoch FROM clock_timestamp()) OR f.batch_id IS NULL
           OR EXISTS(SELECT 1 FROM {schema}.conflicts WHERE wiki='viwiki')
           OR EXISTS(SELECT 1 FROM {schema}.policy2_issues WHERE wiki='viwiki')
           OR EXISTS(SELECT 1 FROM {schema}.policy2_legacy_evidence WHERE wiki='viwiki') THEN
            RAISE EXCEPTION 'viwiki gap fence is invalid' USING ERRCODE='55000';
        END IF;

        SELECT * INTO STRICT g FROM {schema}.policy2_observed_gaps
            WHERE wiki='viwiki' AND start_time<f.query_end AND end_time>s.tx;
        IF NOT (g.start_time<=s.tx AND f.query_end<=g.end_time) OR
           (g.start_time<s.tx AND NOT EXISTS(SELECT 1 FROM {schema}.policy2_shadow_gap_resolutions
                WHERE wiki='viwiki' AND start_time=g.start_time AND end_time=g.end_time
                  AND resolved_until=s.tx)) THEN
            RAISE EXCEPTION 'viwiki gap does not continue a recorded interval' USING ERRCODE='55000';
        END IF;

        SELECT b.vector INTO STRICT pinned FROM {schema}.policy2_shadow_gap_barriers b
            JOIN {schema}.policy2_kafka_streams k ON k.wiki=b.wiki
                AND (k.instance_id,k.cluster_id,k.topic_id,k.topic_name)=(b.instance,b.cluster,b.topic_id,b.topic)
            JOIN {schema}.policy2_collector_source a ON a.wiki=b.wiki AND a.identity=b.source
            WHERE b.wiki='viwiki' AND b.batch_id=f.batch_id AND b.frontier=s.tx AND b.gap_end=f.query_end
                AND (b.observation_start,b.observation_end,b.cause)=(g.start_time,g.end_time,g.cause);
        IF jsonb_typeof(pinned)<>'object' OR pinned='{{}}'::jsonb
           OR (SELECT count(*) FROM jsonb_object_keys(pinned)) <>
              (SELECT count(*) FROM {schema}.policy2_kafka_checkpoints WHERE wiki='viwiki')
           OR EXISTS(SELECT 1 FROM {schema}.policy2_kafka_checkpoints k WHERE k.wiki='viwiki'
                     AND (NOT (pinned ? k.partition::text) OR
                          k.next_offset<(pinned->>k.partition::text)::bigint)) THEN
            RAISE EXCEPTION 'viwiki Kafka barrier is incomplete' USING ERRCODE='55000';
        END IF;

        IF NOT EXISTS(SELECT 1 FROM {schema}.policy2_shadow_gap_merges m
                JOIN {schema}.egress_batches b USING(wiki,coverage_epoch,batch_id)
                WHERE m.wiki='viwiki' AND m.coverage_epoch=s.coverage_epoch AND m.batch_id=f.batch_id
                    AND b.status='closed' AND m.digest ~ '^[0-9a-f]{{64}}$')
           OR NOT EXISTS(SELECT 1 FROM {schema}.egress_page_receipts WHERE wiki='viwiki'
                         AND coverage_epoch=s.coverage_epoch AND batch_id=f.batch_id
                         AND complete AND source_kind='recentchanges')
           OR EXISTS(SELECT 1 FROM {schema}.egress_page_receipts WHERE wiki='viwiki'
                     AND coverage_epoch=s.coverage_epoch AND batch_id=f.batch_id AND source_kind<>'recentchanges') THEN
            RAISE EXCEPTION 'viwiki gap merge receipt is missing' USING ERRCODE='55000';
        END IF;

        UPDATE {schema}.state SET tx=f.query_end,generation=generation+1 WHERE wiki='viwiki';
        INSERT INTO {schema}.policy2_shadow_gap_resolutions VALUES('viwiki',g.start_time,g.end_time,f.query_end)
            ON CONFLICT(wiki,start_time) DO UPDATE SET resolved_until=excluded.resolved_until;
        DELETE FROM {schema}.reconciliation_fences WHERE wiki='viwiki';
        RETURN f.query_end;
    END'''


def install_viwiki_gap_committer(db, worker_role):
    """Install in the transferred schema and grant only the checked function."""
    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

    with db.transaction():
        if db.execute('SELECT current_schema()').fetchone() != (VIWIKI_CUTOVER_SCHEMA,):
            raise ValueError('viwiki transfer schema is required')
        MonotonicCoordinator(db).initialize()
        guard, = db.execute('SELECT role_name FROM policy2_shadow_advancer WHERE singleton').fetchone()
        schema_id, guard_id = sql.Identifier(VIWIKI_CUTOVER_SCHEMA), sql.Identifier(guard)
        from ingestion.collector.app.history_pg_egress import Policy2Dispatcher

        Policy2Dispatcher(db).initialize()
        db.execute('''CREATE TABLE IF NOT EXISTS policy2_shadow_gap_merges (
            wiki text NOT NULL,coverage_epoch bigint NOT NULL,batch_id text NOT NULL,digest text NOT NULL,
            PRIMARY KEY(wiki,coverage_epoch,batch_id))''')
        for table in ('policy2_shadow_gap_merges', 'policy2_shadow_gap_barriers',
                      'egress_batches', 'egress_page_receipts'):
            db.execute(sql.SQL('GRANT SELECT ON {}.{} TO {}').format(schema_id, sql.Identifier(table), guard_id))
        function = sql.SQL('{}.phase4_commit_viwiki_gap()').format(schema_id)
        db.execute(sql.SQL('''CREATE OR REPLACE FUNCTION {} RETURNS double precision
            LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS {}''').format(
                function, sql.Literal(_body(schema_id.as_string(db)))))
        db.execute(sql.SQL('REVOKE ALL ON FUNCTION {} FROM PUBLIC').format(function))
        db.execute(sql.SQL('ALTER FUNCTION {} OWNER TO {}').format(function, guard_id))
        db.execute(sql.SQL('GRANT EXECUTE ON FUNCTION {} TO {}').format(function, sql.Identifier(worker_role)))


def grant_viwiki_workers(db, role):
    """Give an unprivileged worker access to one transferred schema and its committers."""
    flags = db.execute('''SELECT rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls
        FROM pg_roles WHERE rolname=%s''', (role,)).fetchone()
    if not flags or any(flags) or db.execute('''SELECT 1 FROM pg_auth_members
        WHERE member=(SELECT oid FROM pg_roles WHERE rolname=%s)''', (role,)).fetchone():
        raise ValueError('viwiki workers require an independent database role')
    schema, worker = sql.Identifier(VIWIKI_CUTOVER_SCHEMA), sql.Identifier(role)
    with db.transaction():
        db.execute(sql.SQL('SET LOCAL search_path TO {}').format(schema))
        install_viwiki_gap_committer(db, role)
        db.execute(sql.SQL('GRANT USAGE,CREATE ON SCHEMA {} TO {}').format(schema, worker))
        db.execute(sql.SQL('GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA {} TO {}')
                   .format(schema, worker))
        db.execute(sql.SQL('GRANT USAGE,SELECT ON ALL SEQUENCES IN SCHEMA {} TO {}').format(schema, worker))
        db.execute(sql.SQL('REVOKE INSERT,UPDATE,DELETE ON {}.state FROM {}').format(schema, worker))
        db.execute(sql.SQL('GRANT UPDATE(generation,coverage_epoch) ON {}.state TO {}').format(schema, worker))
        db.execute(sql.SQL('GRANT EXECUTE ON FUNCTION {}.policy2_shadow_advance(text,text,text,text,text,text) TO {}')
                   .format(schema, worker))


def commit_viwiki_gap(db, wiki):
    if wiki != 'viwiki':
        raise ValueError('viwiki gap worker cannot commit another wiki')
    with db.transaction():
        merge_shadow_gap(db, wiki)
        return db.execute('SELECT phase4_commit_viwiki_gap()').fetchone()[0]
