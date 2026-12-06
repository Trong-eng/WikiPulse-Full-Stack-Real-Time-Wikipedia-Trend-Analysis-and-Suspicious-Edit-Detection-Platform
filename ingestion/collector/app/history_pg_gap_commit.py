"""Restricted PostgreSQL commit of a verified gap at the current frontier."""

from psycopg import sql
from psycopg.types.json import Jsonb

from ingestion.collector.app.history_pg_shadow_gap import merge_shadow_gap


def _commit_body(schema):
    return f'''
    DECLARE s record; f record; g record; e record; target double precision;
            ack_vector jsonb; previous double precision; finished text;
    BEGIN
        SELECT * INTO s FROM {schema}.state WHERE wiki=p_wiki FOR UPDATE;
        IF NOT FOUND OR p_mode IS NULL OR p_mode NOT IN ('sse','recentchanges')
           OR (SELECT count(*) FROM {schema}.state)<>1
           OR to_regclass(format('%s.%I','{schema}',p_wiki||'_retained_gap')) IS NOT NULL
           OR EXISTS(SELECT 1 FROM {schema}.conflicts WHERE wiki=p_wiki)
           OR EXISTS(SELECT 1 FROM {schema}.policy2_issues WHERE wiki=p_wiki)
           OR EXISTS(SELECT 1 FROM {schema}.policy2_legacy_evidence WHERE wiki=p_wiki) THEN
            RETURN 'unknown';
        END IF;
        SELECT * INTO f FROM {schema}.reconciliation_fences WHERE wiki=p_wiki FOR UPDATE;
        SELECT * INTO g FROM {schema}.policy2_observed_gaps
            WHERE wiki=p_wiki AND start_time<=s.tx AND end_time>s.tx;
        IF NOT FOUND OR g.end_time>extract(epoch FROM clock_timestamp())-120
           OR g.cause NOT IN ('sse_eof','sse_transport_error','collector_stopped')
           OR NOT EXISTS(SELECT 1 FROM {schema}.policy2_gap_recovery_config
                         WHERE wiki=p_wiki AND since<=to_timestamp(g.start_time))
           OR (SELECT count(*) FROM {schema}.policy2_observed_gaps
               WHERE wiki=p_wiki AND start_time<g.end_time AND end_time>s.tx)<>1 THEN
            RETURN 'unknown';
        END IF;
        SELECT resolved_until INTO previous FROM {schema}.policy2_shadow_gap_resolutions
            WHERE wiki=p_wiki AND start_time=g.start_time AND end_time=g.end_time FOR UPDATE;
        IF coalesce(previous,g.start_time)<>s.tx THEN RETURN 'unknown'; END IF;
        target := least(g.end_time,s.tx+300);

        IF p_mode='sse' THEN
            IF f.wiki IS NOT NULL THEN RETURN 'unknown'; END IF;
            SELECT * INTO e FROM {schema}.policy2_sse_resumes
                WHERE wiki=p_wiki AND start_time=g.start_time AND end_time=g.end_time;
            IF NOT FOUND THEN RETURN 'needs_recentchanges'; END IF;
            finished := 'gap_resumed';
        ELSE
            IF f.wiki IS NULL OR f.frontier<>s.tx OR f.query_start<>s.tx OR f.query_end<>target
               OR f.batch_id IS NULL THEN RETURN 'unknown'; END IF;
            SELECT * INTO e FROM {schema}.policy2_shadow_gap_barriers
                WHERE wiki=p_wiki AND batch_id=f.batch_id AND frontier=s.tx AND gap_end=target
                  AND (observation_start,observation_end,cause)=(g.start_time,g.end_time,g.cause);
            IF NOT FOUND OR NOT EXISTS(SELECT 1 FROM {schema}.policy2_shadow_gap_merges m
                 JOIN {schema}.egress_batches b USING(wiki,coverage_epoch,batch_id)
                 WHERE m.wiki=p_wiki AND m.coverage_epoch=s.coverage_epoch AND m.batch_id=f.batch_id
                   AND b.status='closed' AND m.digest ~ '^[0-9a-f]{{64}}$')
               OR NOT EXISTS(SELECT 1 FROM {schema}.egress_page_receipts WHERE wiki=p_wiki
                 AND coverage_epoch=s.coverage_epoch AND batch_id=f.batch_id AND complete AND source_kind='recentchanges')
               OR EXISTS(SELECT 1 FROM {schema}.egress_page_receipts WHERE wiki=p_wiki
                 AND coverage_epoch=s.coverage_epoch AND batch_id=f.batch_id AND source_kind<>'recentchanges') THEN
                RETURN 'unknown';
            END IF;
            finished := 'gap_committed';
        END IF;
        IF NOT EXISTS(SELECT 1 FROM {schema}.policy2_collector_source
                       WHERE wiki=p_wiki AND identity=e.source)
           OR NOT EXISTS(SELECT 1 FROM {schema}.policy2_kafka_streams WHERE wiki=p_wiki
                           AND (instance_id,cluster_id,topic_id,topic_name)=(e.instance,e.cluster,e.topic_id,e.topic)) THEN
            RETURN 'unknown';
        END IF;
        ack_vector := e.vector;
        IF jsonb_typeof(ack_vector)<>'object' OR ack_vector='{{}}'::jsonb
           OR (SELECT count(*) FROM jsonb_object_keys(ack_vector)) <>
              (SELECT count(*) FROM {schema}.policy2_kafka_checkpoints WHERE wiki=p_wiki)
           OR EXISTS(SELECT 1 FROM {schema}.policy2_kafka_checkpoints k WHERE k.wiki=p_wiki
                     AND (NOT (ack_vector ? k.partition::text) OR
                          jsonb_typeof(ack_vector->k.partition::text)<>'number' OR
                          (ack_vector->>k.partition::text) !~ '^(0|[1-9][0-9]*)$')) THEN
            RETURN 'unknown';
        END IF;
        IF EXISTS(SELECT 1 FROM {schema}.policy2_kafka_checkpoints k WHERE k.wiki=p_wiki
                  AND k.next_offset<(ack_vector->>k.partition::text)::numeric) THEN
            RETURN 'backlog';
        END IF;
        UPDATE {schema}.state SET tx=target,generation=generation+1 WHERE wiki=p_wiki;
        INSERT INTO {schema}.policy2_shadow_gap_resolutions VALUES(p_wiki,g.start_time,g.end_time,target)
            ON CONFLICT(wiki,start_time) DO UPDATE SET resolved_until=excluded.resolved_until;
        IF p_mode='recentchanges' THEN DELETE FROM {schema}.reconciliation_fences WHERE wiki=p_wiki; END IF;
        RETURN finished;
    END'''


def install_gap_committer(db, worker_role=None):
    """Install alongside the existing monotonic guard in a dedicated schema."""
    from ingestion.collector.app.history_pg_egress import Policy2Dispatcher
    from ingestion.collector.app.history_pg_shadow_advance import shadow_guard_is_valid

    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended('wikipulse-policy2-ack-init',0))")
        schema, = db.execute('SELECT current_schema()').fetchone()
        guard = db.execute('''SELECT tgenabled,tgtype,p.proname,p.prosrc
          FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid
          WHERE t.tgrelid=to_regclass('state') AND p.proname='policy2_guard_state' ''').fetchone()
        if not shadow_guard_is_valid(db, schema, guard):
            raise ValueError('restricted PostgreSQL frontier guard is required')
        if any(db.execute('SELECT to_regclass(%s)', (f'{wiki}_retained_gap',)).fetchone()[0]
               for wiki in ('enwiki', 'viwiki')):
            raise ValueError('retained Ohio gap is outside automatic recovery')
        owner, = db.execute('SELECT role_name FROM policy2_shadow_advancer WHERE singleton').fetchone()
        ident, owner_id = sql.Identifier(schema), sql.Identifier(owner)
        Policy2Dispatcher(db).initialize()
        db.execute('''CREATE TABLE IF NOT EXISTS policy2_shadow_gap_merges (
            wiki TEXT NOT NULL,coverage_epoch BIGINT NOT NULL,batch_id TEXT NOT NULL,digest TEXT NOT NULL,
            PRIMARY KEY(wiki,coverage_epoch,batch_id))''')
        initialize_recovery_evidence(db)
        for table in ('policy2_sse_resumes', 'policy2_shadow_gap_merges', 'policy2_shadow_gap_barriers',
                      'policy2_gap_recovery_config', 'egress_batches', 'egress_page_receipts'):
            db.execute(sql.SQL('GRANT SELECT ON {}.{} TO {}').format(ident, sql.Identifier(table), owner_id))
        function = sql.SQL('{}.policy2_commit_recovery_gap(text,text)').format(ident)
        db.execute(sql.SQL('''CREATE OR REPLACE FUNCTION {}.policy2_commit_recovery_gap(p_wiki text,p_mode text)
            RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS {}''').format(
            ident, sql.Literal(_commit_body(ident.as_string(db)))))
        db.execute(sql.SQL('REVOKE ALL ON FUNCTION {} FROM PUBLIC').format(function))
        db.execute(sql.SQL('ALTER FUNCTION {} OWNER TO {}').format(function, owner_id))
        if worker_role is not None:
            db.execute(sql.SQL('GRANT EXECUTE ON FUNCTION {} TO {}').format(function, sql.Identifier(worker_role)))


def initialize_recovery_evidence(db):
    db.execute('''CREATE TABLE IF NOT EXISTS policy2_gap_recovery_config (
        wiki TEXT PRIMARY KEY REFERENCES state(wiki), since TIMESTAMPTZ NOT NULL)''')
    db.execute('''CREATE TABLE IF NOT EXISTS policy2_sse_resumes (
        wiki TEXT NOT NULL, start_time DOUBLE PRECISION NOT NULL, end_time DOUBLE PRECISION NOT NULL,
        source TEXT NOT NULL, instance TEXT NOT NULL, cluster TEXT NOT NULL, topic_id TEXT NOT NULL,
        topic TEXT NOT NULL, vector JSONB NOT NULL, CHECK(start_time<end_time),
        PRIMARY KEY(wiki,start_time,end_time))''')


def record_sse_resume(db, wiki, start, end, vector):
    """Import the immutable barrier from the same ledger transaction as the gap."""
    source, = db.execute('SELECT identity FROM policy2_collector_source WHERE wiki=%s', (wiki,)).fetchone()
    stream = db.execute('SELECT instance_id,cluster_id,topic_id,topic_name FROM policy2_kafka_streams WHERE wiki=%s',
                        (wiki,)).fetchone()
    if not stream:
        raise ValueError('Kafka identity is required for a resume')
    db.execute('''INSERT INTO policy2_sse_resumes VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)
                  ON CONFLICT(wiki,start_time,end_time) DO NOTHING''', (wiki, start, end, source, *stream, Jsonb(vector)))
    pinned = db.execute('''SELECT source,instance,cluster,topic_id,topic,vector FROM policy2_sse_resumes
        WHERE wiki=%s AND start_time=%s AND end_time=%s''', (wiki, start, end)).fetchone()
    if pinned != (source, *stream, vector):
        raise ValueError('SSE resume barrier changed')


def commit_recentchanges(db, wiki):
    with db.transaction():
        merge_shadow_gap(db, wiki)
        if db.execute("SELECT policy2_commit_recovery_gap(%s,'recentchanges')", (wiki,)).fetchone() != ('gap_committed',):
            raise ValueError('gap changed before committing')
