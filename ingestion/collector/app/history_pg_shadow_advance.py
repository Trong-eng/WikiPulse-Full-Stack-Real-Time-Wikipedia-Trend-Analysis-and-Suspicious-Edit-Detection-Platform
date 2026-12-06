"""Install a restricted, evidence-checked LIVE committer in disposable shadow schemas."""

import re

RUNTIME_SHADOW_SCHEMAS = {wiki: 'wp_shadow_ohio_v2_' + wiki for wiki in ('viwiki', 'enwiki')}
VIWIKI_CUTOVER_SCHEMA = 'wp_shadow_p4_viwiki_20261204'
RUNTIME_SHADOW_LAG_SECONDS = 120


def _is_runtime_schema(schema):
    return schema == VIWIKI_CUTOVER_SCHEMA or schema in RUNTIME_SHADOW_SCHEMAS.values()


def _guard_body(role):
    return f'''
                BEGIN
                    IF TG_OP = 'DELETE' THEN
                        RAISE EXCEPTION 'policy 2 state deletion is disabled' USING ERRCODE='23514';
                    END IF;
                    IF NEW.scope_start IS DISTINCT FROM OLD.scope_start THEN
                        RAISE EXCEPTION 'policy 2 scope changes are disabled' USING ERRCODE='23514';
                    END IF;
                    IF NEW.tx IS DISTINCT FROM OLD.tx AND
                       (current_user <> '{role}' OR NEW.tx::text IN ('NaN','Infinity','-Infinity')
                        OR NEW.tx < OLD.tx OR NEW.tx > OLD.tx + 300) THEN
                        RAISE EXCEPTION 'unsafe policy 2 frontier change' USING ERRCODE='23514';
                    END IF;
                    RETURN NEW;
                END '''


def _advance_body(schema, *, archived_ack=True, runtime=None):
    if runtime is None:
        runtime = _is_runtime_schema(schema.strip('"'))
    clock = f"v_now - interval '{RUNTIME_SHADOW_LAG_SECONDS} seconds'" if runtime else 'v_now'
    archive = runtime and archived_ack
    declarations = ' v_archived boolean := false;' if archive else ''
    select_archive = f"""
            IF FOUND AND v_ack.status='observed' AND v_ack.connected_at>to_timestamp(v_tx) THEN
                SELECT 'observed'::text AS status,e.epoch,e.connected_at,e.marker_at,e.recorded_at,
                       e.vector,v_ack.imported_at AS imported_at INTO v_ack
                FROM {schema}.policy2_collector_ack_epochs e
                WHERE e.wiki=p_wiki AND e.closed AND e.connected_at<=to_timestamp(v_tx)
                   AND e.marker_at>to_timestamp(v_tx)
                   AND e.recorded_at<v_ack.connected_at
                   AND 1=(SELECT count(*) FROM {schema}.policy2_collector_ack_epochs c
                       WHERE c.wiki=p_wiki AND c.closed AND c.connected_at<=to_timestamp(v_tx)
                         AND c.marker_at>to_timestamp(v_tx) AND c.recorded_at<v_ack.connected_at);
                v_archived := FOUND;
            END IF;""" if archive else ''
    age_guard = "v_now-v_ack.recorded_at > interval '120 seconds'"
    if archive:
        age_guard = f'(NOT v_archived AND {age_guard})'
    epoch_guard = 'e.closed=v_archived' if archive else 'NOT e.closed'
    return f'''
        DECLARE v_tx double precision; v_ack record; v_fence record; v_now timestamptz;
                v_count bigint; v_key text; v_value text; v_offset bigint;
                v_gap double precision; v_target double precision;{declarations}
        BEGIN
            IF p_wiki NOT IN ('enwiki','viwiki') THEN
                RAISE EXCEPTION 'invalid wiki' USING ERRCODE='22023';
            END IF;
            SELECT s.tx INTO v_tx FROM {schema}.state s WHERE s.wiki=p_wiki FOR UPDATE;
            IF NOT FOUND THEN RETURN QUERY SELECT 'unknown'::text, NULL::double precision; RETURN; END IF;
            IF EXISTS(SELECT 1 FROM {schema}.conflicts c WHERE c.wiki=p_wiki)
               OR EXISTS(SELECT 1 FROM {schema}.policy2_issues i WHERE i.wiki=p_wiki)
               OR EXISTS(SELECT 1 FROM {schema}.policy2_legacy_evidence e WHERE e.wiki=p_wiki)
               OR NOT EXISTS(SELECT 1 FROM {schema}.policy2_collector_source s
                             WHERE s.wiki=p_wiki AND s.identity=p_source)
               OR NOT EXISTS(SELECT 1 FROM {schema}.policy2_kafka_streams k WHERE k.wiki=p_wiki
                             AND (k.instance_id,k.cluster_id,k.topic_id,k.topic_name)=
                                 (p_instance,p_cluster,p_topic_id,p_topic)) THEN
                RETURN QUERY SELECT 'unknown'::text,v_tx; RETURN;
            END IF;
            SELECT * INTO v_ack FROM {schema}.policy2_collector_ack a WHERE a.wiki=p_wiki;
            v_now := clock_timestamp();{select_archive}
            IF NOT FOUND OR v_ack.status <> 'observed' OR v_ack.epoch IS NULL
               OR v_ack.connected_at IS NULL OR v_ack.marker_at IS NULL OR v_ack.recorded_at IS NULL
               OR v_ack.connected_at > to_timestamp(v_tx) OR v_ack.connected_at > v_ack.marker_at
               OR v_ack.marker_at > v_ack.recorded_at OR v_ack.recorded_at > v_now
               OR {age_guard}
               OR v_ack.imported_at > v_now OR v_now-v_ack.imported_at > interval '120 seconds'
               OR v_ack.vector IS NULL OR jsonb_typeof(v_ack.vector) <> 'object'
               OR NOT EXISTS(SELECT 1 FROM {schema}.policy2_collector_ack_epochs e
                             WHERE e.wiki=p_wiki AND e.epoch=v_ack.epoch AND {epoch_guard}
                               AND (e.connected_at,e.marker_at,e.recorded_at,e.vector)=
                                   (v_ack.connected_at,v_ack.marker_at,v_ack.recorded_at,v_ack.vector)) THEN
                RETURN QUERY SELECT 'unknown'::text,v_tx; RETURN;
            END IF;
            SELECT count(*) INTO v_count FROM {schema}.policy2_kafka_checkpoints k WHERE k.wiki=p_wiki;
            IF v_count=0 OR v_count<>(SELECT count(*) FROM jsonb_object_keys(v_ack.vector)) THEN
                RETURN QUERY SELECT 'unknown'::text,v_tx; RETURN;
            END IF;
            FOR v_key,v_value IN SELECT key,value FROM jsonb_each_text(v_ack.vector) LOOP
                IF v_key !~ '^(0|[1-9][0-9]*)$' OR length(v_key)>10 OR v_key::numeric>=2147483648
                   OR jsonb_typeof(v_ack.vector->v_key)<>'number' OR v_value !~ '^(0|[1-9][0-9]*)$'
                   OR length(v_value)>19 OR v_value::numeric>=9223372036854775808 THEN
                    RETURN QUERY SELECT 'unknown'::text,v_tx; RETURN;
                END IF;
                SELECT k.next_offset INTO v_offset FROM {schema}.policy2_kafka_checkpoints k
                  WHERE k.wiki=p_wiki AND k.partition=v_key::integer;
                IF NOT FOUND THEN RETURN QUERY SELECT 'unknown'::text,v_tx; RETURN; END IF;
                IF v_offset<v_value::bigint THEN RETURN QUERY SELECT 'backlog'::text,v_tx; RETURN; END IF;
            END LOOP;
            SELECT min(x.start_time) INTO v_gap FROM (
                SELECT g.start_time FROM {schema}.policy2_observed_gaps g
                  WHERE g.wiki=p_wiki AND g.end_time>v_tx
                UNION ALL SELECT g.start_time FROM {schema}.policy2_collector_open_gap g WHERE g.wiki=p_wiki
            ) x;
            IF v_gap IS NOT NULL AND v_gap<=v_tx THEN RETURN QUERY SELECT 'gap'::text,v_tx; RETURN; END IF;
            SELECT f.frontier,f.query_start,f.query_end INTO v_fence FROM {schema}.reconciliation_fences f
              WHERE f.wiki=p_wiki;
            IF FOUND AND (v_fence.frontier<>v_tx OR v_fence.query_start<v_tx
               OR v_fence.query_start>=v_fence.query_end OR NOT EXISTS (
                  SELECT 1 FROM {schema}.policy2_observed_gaps g WHERE g.wiki=p_wiki
                    AND g.start_time<=v_fence.query_start AND g.end_time>=v_fence.query_end)) THEN
                RETURN QUERY SELECT 'unknown'::text,v_tx; RETURN;
            END IF;
            v_target := least(extract(epoch FROM v_ack.marker_at)::double precision,
                              extract(epoch FROM {clock})::double precision, v_tx+300,
                              coalesce(v_gap,'Infinity'::double precision));
            IF v_target<=v_tx THEN RETURN QUERY SELECT 'wait'::text,v_tx; RETURN; END IF;
            UPDATE {schema}.state s SET tx=v_target,generation=generation+1 WHERE s.wiki=p_wiki;
            UPDATE {schema}.reconciliation_fences f SET frontier=v_target WHERE f.wiki=p_wiki;
            RETURN QUERY SELECT 'advanced'::text,v_target;
        END '''


def shadow_guard_is_valid(db, schema, guard):
    """Verify the restricted role, function body and guard before using a shadow schema."""
    if not re.fullmatch(r'wp_shadow_[a-z0-9_]{1,53}', schema):
        return False
    if db.execute("SELECT to_regclass('policy2_shadow_advancer')").fetchone() == (None,):
        return False
    row = db.execute('SELECT role_name FROM policy2_shadow_advancer WHERE singleton=true').fetchone()
    if not row or not re.fullmatch(r'wp_tx_[0-9a-f]{32}', row[0]):
        return False
    role = row[0]
    if guard != ('O', 27, 'policy2_guard_state', _guard_body(role)):
        return False
    flags = db.execute('''SELECT rolcanlogin,rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls
        FROM pg_roles WHERE rolname=%s''', (role,)).fetchone()
    if not flags or any(flags):
        return False
    if db.execute('''SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON (r.oid=m.roleid OR r.oid=m.member)
        WHERE r.rolname=%s LIMIT 1''', (role,)).fetchone():
        return False
    from psycopg import sql

    schema_name = sql.Identifier(schema).as_string(db)
    function = db.execute('''SELECT p.prosecdef,p.prosrc,p.proconfig,r.rolname,
        EXISTS(SELECT 1 FROM aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
               WHERE a.grantee=0 AND a.privilege_type='EXECUTE')
        FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_roles r ON r.oid=p.proowner
        WHERE n.nspname=current_schema() AND p.proname='policy2_shadow_advance'
          AND oidvectortypes(p.proargtypes)='text, text, text, text, text, text' ''').fetchone()
    if not function:
        return False
    allowed = {_advance_body(schema_name), _advance_body(schema_name, archived_ack=False)}
    if schema == VIWIKI_CUTOVER_SCHEMA:
        allowed.add(_advance_body(schema_name, runtime=False))
    return function[1] in allowed and function == (True, function[1], ['search_path=pg_catalog'], role, False)


def upgrade_runtime_shadow_advancer(db):
    """Update only the known runtime shadow function while keeping its restricted owner."""
    from psycopg import sql

    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

    with db.transaction():
        schema, = db.execute('SELECT current_schema()').fetchone()
        if not _is_runtime_schema(schema):
            raise ValueError('runtime shadow schema required')
        MonotonicCoordinator(db).initialize()
        schema_id = sql.Identifier(schema)
        schema_name = schema_id.as_string(db)
        source, = db.execute('''SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
            WHERE n.nspname=%s AND p.proname='policy2_shadow_advance'
              AND oidvectortypes(p.proargtypes)='text, text, text, text, text, text' ''', (schema,)).fetchone()
        if source == _advance_body(schema_name):
            return
        previous = {_advance_body(schema_name, archived_ack=False)}
        if schema == VIWIKI_CUTOVER_SCHEMA:
            previous.add(_advance_body(schema_name, runtime=False))
        if source not in previous:
            raise ValueError('unexpected shadow advancer')
        db.execute(sql.SQL('''CREATE OR REPLACE FUNCTION {}.policy2_shadow_advance(
            p_wiki text,p_source text,p_instance text,p_cluster text,p_topic_id text,p_topic text)
            RETURNS TABLE(status text,frontier double precision)
            LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS {}''')
            .format(schema_id, sql.Literal(_advance_body(schema_name))))
        MonotonicCoordinator(db).initialize()


def install_shadow_advancer(db, role):
    """Install offline in an explicitly named shadow schema; never modify production schema."""
    from psycopg import sql

    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator, _reader_body

    if not db.autocommit or not isinstance(role, str) or not re.fullmatch(r'wp_tx_[0-9a-f]{32}', role):
        raise ValueError('invalid shadow advancer role')
    with db.transaction():
        schema = db.execute('SELECT current_schema()').fetchone()[0]
        if not schema or not re.fullmatch(r'wp_shadow_[a-z0-9_]{1,53}', schema):
            raise ValueError('shadow schema required')
        MonotonicCoordinator(db).initialize()
        db.execute('LOCK TABLE state IN ACCESS EXCLUSIVE MODE')
        required = ('policy2_collector_ack', 'policy2_collector_ack_epochs', 'policy2_collector_open_gap', 'policy2_kafka_streams',
                    'policy2_kafka_checkpoints')
        if any(row[0] is None for row in db.execute('SELECT to_regclass(name) FROM unnest(%s::text[]) AS name',
                                                   (list(required),)).fetchall()):
            raise ValueError('shadow evidence tables unavailable')
        if db.execute('SELECT 1 FROM pg_roles WHERE rolname=%s', (role,)).fetchone():
            raise ValueError('shadow role already exists')
        role_id, schema_id = sql.Identifier(role), sql.Identifier(schema)
        db.execute(sql.SQL('CREATE ROLE {} NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS')
                   .format(role_id))
        db.execute('CREATE TABLE policy2_shadow_advancer (singleton BOOLEAN PRIMARY KEY CHECK(singleton), role_name TEXT NOT NULL)')
        db.execute('INSERT INTO policy2_shadow_advancer VALUES(true,%s)', (role,))
        db.execute('''CREATE TABLE IF NOT EXISTS policy2_shadow_gap_resolutions (
            wiki TEXT NOT NULL, start_time DOUBLE PRECISION NOT NULL, end_time DOUBLE PRECISION NOT NULL,
            resolved_until DOUBLE PRECISION NOT NULL, PRIMARY KEY(wiki,start_time),
            CHECK(start_time<end_time AND resolved_until>=start_time AND resolved_until<=end_time))''')
        db.execute('''CREATE TABLE IF NOT EXISTS policy2_shadow_gap_barriers (
            wiki TEXT NOT NULL, batch_id TEXT NOT NULL, frontier DOUBLE PRECISION NOT NULL,
            gap_end DOUBLE PRECISION NOT NULL, observation_start DOUBLE PRECISION NOT NULL,
            observation_end DOUBLE PRECISION NOT NULL, cause TEXT NOT NULL, source TEXT NOT NULL, instance TEXT NOT NULL,
            cluster TEXT NOT NULL, topic_id TEXT NOT NULL, topic TEXT NOT NULL,
            epoch TEXT NOT NULL, vector JSONB NOT NULL, PRIMARY KEY(wiki,batch_id))''')
        db.execute(sql.SQL('''CREATE OR REPLACE FUNCTION {}.policy2_read_observed(
            p_wiki text,p_start double precision,p_end double precision)
            RETURNS TABLE(scope_start double precision,tx double precision,generation bigint,observed_count bigint)
            LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS {}''')
                   .format(schema_id, sql.Literal(_reader_body(db, schema, shadow=True))))
        db.execute(sql.SQL('CREATE OR REPLACE FUNCTION policy2_guard_state() RETURNS trigger LANGUAGE plpgsql AS {}')
                   .format(sql.Literal(_guard_body(role))))
        function_id = sql.Identifier(schema, 'policy2_shadow_advance')
        db.execute(sql.SQL('''CREATE FUNCTION {}(p_wiki text,p_source text,p_instance text,p_cluster text,
            p_topic_id text,p_topic text) RETURNS TABLE(status text,frontier double precision)
            LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS {}''')
                   .format(function_id, sql.Literal(_advance_body(schema_id.as_string(db)))))
        db.execute(sql.SQL('GRANT USAGE,CREATE ON SCHEMA {} TO {}').format(schema_id, role_id))
        db.execute(sql.SQL('GRANT SELECT,UPDATE ON {}.state,{}.reconciliation_fences TO {}')
                   .format(schema_id, schema_id, role_id))
        db.execute(sql.SQL('GRANT DELETE ON {}.reconciliation_fences TO {}').format(schema_id, role_id))
        db.execute(sql.SQL('GRANT SELECT,INSERT,UPDATE ON {}.policy2_shadow_gap_resolutions TO {}')
                   .format(schema_id, role_id))
        for table in ('conflicts', 'policy2_issues', 'policy2_legacy_evidence', 'policy2_collector_source',
                      'policy2_kafka_streams', 'policy2_collector_ack', 'policy2_collector_ack_epochs', 'policy2_kafka_checkpoints',
                      'policy2_observed_gaps', 'policy2_collector_open_gap'):
            db.execute(sql.SQL('GRANT SELECT ON {}.{} TO {}').format(schema_id, sql.Identifier(table), role_id))
        signature = sql.SQL('{}.policy2_shadow_advance(text,text,text,text,text,text)').format(schema_id)
        db.execute(sql.SQL('ALTER FUNCTION {} OWNER TO {}').format(signature, role_id))
        db.execute(sql.SQL('REVOKE CREATE ON SCHEMA {} FROM {}').format(schema_id, role_id))
        db.execute(sql.SQL('REVOKE ALL ON FUNCTION {} FROM PUBLIC').format(signature))
        MonotonicCoordinator(db).initialize()
