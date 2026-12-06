"""Isolated policy-2 PostgreSQL schema; publication remains fail-closed.

This guard is an initial safety boundary, not a Kafka consumer or a committer.
Legacy v2 databases are never migrated or modified by initialization.
"""

import math
from datetime import datetime
from uuid import uuid4

from ingestion.collector.app.history_pg_jobs import (
    TABLES,
    Coordinator,
    Lease,
    SourceConflict,
    SourceIncomplete,
    StaleLease,
)

GUARD_BODY = '''
                BEGIN
                    IF TG_OP = 'DELETE' THEN
                        RAISE EXCEPTION 'policy 2 state deletion is disabled' USING ERRCODE='23514';
                    END IF;
                    IF NEW.tx IS DISTINCT FROM OLD.tx OR NEW.scope_start IS DISTINCT FROM OLD.scope_start THEN
                        RAISE EXCEPTION 'policy 2 frontier changes are not enabled' USING ERRCODE='23514';
                    END IF;
                    RETURN NEW;
                END '''


def has_frontier_rc(db):
    return db.execute("SELECT to_regclass('policy2_frontier_rc_windows') IS NOT NULL").fetchone()[0]


def frontier_rc_covers(db, wiki, start, end):
    return has_frontier_rc(db) and db.execute('SELECT policy2_frontier_rc_covers(%s,%s,%s)',
                                             (wiki,start,end)).fetchone()[0]


def _reader_body(db, schema, *, shadow=False):
    from psycopg import sql

    name = sql.Identifier(schema).as_string(db)
    resolution = (f''' AND NOT EXISTS(SELECT 1 FROM {name}.policy2_shadow_gap_resolutions x
                            WHERE x.wiki=g.wiki AND x.start_time=g.start_time AND x.end_time=g.end_time
                              AND x.resolved_until>=LEAST(g.end_time,v_tx))''' if shadow else '')
    return f'''
        DECLARE v_scope double precision; v_tx double precision; v_generation bigint;
        BEGIN
            IF p_wiki NOT IN ('enwiki','viwiki') OR p_start IS NULL OR p_end IS NULL
               OR p_start::text IN ('NaN','Infinity','-Infinity')
               OR p_end::text IN ('NaN','Infinity','-Infinity') OR p_start>=p_end THEN
                RAISE EXCEPTION 'invalid observation query' USING ERRCODE='22023';
            END IF;
            SELECT s.scope_start,s.tx,s.generation INTO v_scope,v_tx,v_generation
              FROM {name}.state s WHERE s.wiki=p_wiki FOR SHARE;
            IF NOT FOUND OR p_start<v_scope THEN
                RAISE EXCEPTION 'observation scope unavailable' USING ERRCODE='55000';
            END IF;
            IF EXISTS(SELECT 1 FROM {name}.reconciliation_fences f WHERE f.wiki=p_wiki)
               OR EXISTS(SELECT 1 FROM {name}.conflicts c WHERE c.wiki=p_wiki)
               OR EXISTS(SELECT 1 FROM {name}.policy2_issues i WHERE i.wiki=p_wiki)
               OR EXISTS(SELECT 1 FROM {name}.policy2_legacy_evidence e WHERE e.wiki=p_wiki)
               OR EXISTS(SELECT 1 FROM {name}.policy2_observed_gaps g WHERE g.wiki=p_wiki
                         AND g.start_time<v_tx AND g.end_time>v_scope{resolution}) THEN
                RAISE EXCEPTION 'continuity fenced' USING ERRCODE='55000';
            END IF;
            RETURN QUERY SELECT v_scope,v_tx,v_generation,count(*) FROM {name}.revisions r
              WHERE r.wiki=p_wiki AND r.event_time>=p_start AND r.event_time<p_end;
        END '''


def read_observed(db, wiki, start, end):
    """Return observed-only counts; this does not assert full coverage."""
    return db.execute('SELECT * FROM policy2_read_observed(%s,%s,%s)', (wiki, start, end)).fetchone()


def _create_page_id_stage(db):
    db.execute('''CREATE TABLE policy2_backfill_page_ids (
        job_id BIGINT NOT NULL REFERENCES backfill_jobs(id), revision_id BIGINT NOT NULL,
        page_id BIGINT, PRIMARY KEY(job_id,revision_id))''')
    db.execute('''CREATE TABLE policy2_backfill_page_conflicts (
        job_id BIGINT NOT NULL REFERENCES backfill_jobs(id), revision_id BIGINT NOT NULL,
        old_page_id BIGINT NOT NULL, new_page_id BIGINT NOT NULL,
        PRIMARY KEY(job_id,revision_id,old_page_id,new_page_id))''')


def upgrade_page_id_stage(db):
    """Offline upgrade after backup and stopping all writers; leaves T_x unchanged."""
    if not db.autocommit:
        raise ValueError('upgrade requires an autocommit connection')
    with db.transaction():
        schema = db.execute('SELECT current_schema()').fetchone()[0]
        if not schema or schema in {'public', 'pg_catalog', 'information_schema'}:
            raise ValueError('upgrade requires a dedicated schema')
        db.execute('LOCK TABLE state IN ACCESS EXCLUSIVE MODE')
        identity = db.execute('SELECT application,schema_version FROM continuity_schema_meta WHERE singleton=true').fetchone()
        if identity != ('wikipulse-continuity', 3):
            raise ValueError('upgrade requires policy 2 schema version 3')
        present = db.execute("SELECT to_regclass('policy2_backfill_page_ids'),"
                             "to_regclass('policy2_backfill_page_conflicts')").fetchone()
        if all(present):
            MonotonicCoordinator(db).initialize()
            return
        if any(present):
            raise ValueError('partial page ID stage requires investigation')
        _create_page_id_stage(db)
        MonotonicCoordinator(db).initialize()
        db.execute('''INSERT INTO policy2_backfill_page_ids(job_id,revision_id,page_id)
                      SELECT job_id,revision_id,NULL FROM backfill_observations''')


def import_collector_gaps(store, wiki, path, *, source, broker, topic, run_id):
    """Import closed gaps from an identity-checked local ledger, without asserting source completeness."""
    from ingestion.collector.app.history_live_observations import _identity, read_observed_gaps

    if not isinstance(store, MonotonicCoordinator) or wiki not in {'enwiki', 'viwiki'}:
        raise ValueError('invalid collector gap import')
    snapshot = read_observed_gaps(path, source=source, broker=broker, topic=topic, run_id=run_id)
    if any(gap['end'] is None for gap in snapshot['gaps']):
        raise ValueError('collector gap is still open')
    gaps = [(datetime.fromisoformat(gap['start']).timestamp(),
             datetime.fromisoformat(gap['end']).timestamp(), gap['cause']) for gap in snapshot['gaps']]
    identity = _identity(source, broker, topic, run_id)
    with store.db.transaction():
        store.initialize()
        state = store.db.execute('SELECT 1 FROM state WHERE wiki=%s FOR UPDATE', (wiki,)).fetchone()
        if not state:
            raise ValueError('wiki not bootstrapped')
        old_identity = store.db.execute('SELECT identity FROM policy2_collector_source WHERE wiki=%s',
                                        (wiki,)).fetchone()
        if old_identity and old_identity[0] != identity:
            raise ValueError('collector identity changed')
        existing = set(store.db.execute('SELECT start_time,end_time,cause FROM policy2_observed_gaps '
                                        'WHERE wiki=%s', (wiki,)).fetchall())
        if not existing.issubset(set(gaps)):
            raise ValueError('recorded collector gaps disappeared or changed')
        if not old_identity:
            store.db.execute('INSERT INTO policy2_collector_source VALUES(%s,%s)', (wiki, identity))
        return sum(store.record_observed_gap(wiki, start, end, cause=cause) for start, end, cause in gaps)


def import_collector_ack(store, wiki, path, *, source, broker, topic, run_id, gap_recovery_since=None):
    """Persist one collector observation; it does not authorize T_x advancement."""
    from psycopg.types.json import Jsonb

    from ingestion.collector.app.history_live_observations import (
        read_current_ack_snapshot,
        validate_ack_transition,
        validate_observation_transition,
    )

    if not isinstance(store, MonotonicCoordinator) or wiki not in {'enwiki', 'viwiki'}:
        raise ValueError('invalid collector ACK import')
    snapshot = read_current_ack_snapshot(path, source=source, broker=broker, topic=topic, run_id=run_id,
                                         gap_recovery_since=gap_recovery_since)
    with store.db.transaction():
        store.initialize()
        store.db.execute("SELECT pg_advisory_xact_lock(hashtextextended("
                         "'wikipulse-policy2-ack-init:' || current_schema(),0))")
        if not store.db.execute('SELECT 1 FROM state WHERE wiki=%s FOR UPDATE', (wiki,)).fetchone():
            raise ValueError('wiki not bootstrapped')
        if gap_recovery_since is not None:
            from ingestion.collector.app.history_pg_gap_commit import initialize_recovery_evidence, record_sse_resume

            initialize_recovery_evidence(store.db)
            store.db.execute('INSERT INTO policy2_gap_recovery_config VALUES(%s,%s) ON CONFLICT DO NOTHING',
                             (wiki, gap_recovery_since))
        if store.db.execute("SELECT to_regclass('policy2_gap_recovery_config')").fetchone()[0]:
            pinned = store.db.execute('SELECT since FROM policy2_gap_recovery_config WHERE wiki=%s', (wiki,)).fetchone()
            if pinned and pinned[0] != gap_recovery_since:
                raise ValueError('automatic gap recovery boundary changed')
        store.db.execute('''CREATE TABLE IF NOT EXISTS policy2_collector_ack (
            wiki TEXT PRIMARY KEY REFERENCES state(wiki), observation_id BIGINT NOT NULL,
            status TEXT NOT NULL, epoch TEXT, connected_at TIMESTAMPTZ, marker_at TIMESTAMPTZ,
            recorded_at TIMESTAMPTZ, vector JSONB, imported_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp())''')
        store.db.execute('''CREATE TABLE IF NOT EXISTS policy2_collector_ack_epochs (
            wiki TEXT NOT NULL REFERENCES state(wiki), epoch TEXT NOT NULL, connected_at TIMESTAMPTZ NOT NULL,
            ack_id BIGINT NOT NULL, marker TEXT NOT NULL, marker_at TIMESTAMPTZ NOT NULL,
            recorded_at TIMESTAMPTZ NOT NULL, vector JSONB NOT NULL, closed BOOLEAN NOT NULL DEFAULT false,
            PRIMARY KEY(wiki,epoch))''')
        store.db.execute('''CREATE TABLE IF NOT EXISTS policy2_collector_open_gap (
            wiki TEXT PRIMARY KEY REFERENCES state(wiki), start_time DOUBLE PRECISION NOT NULL,
            cause TEXT NOT NULL)''')
        source_row = store.db.execute('SELECT identity FROM policy2_collector_source WHERE wiki=%s',
                                      (wiki,)).fetchone()
        if source_row and source_row[0] != snapshot['identity']:
            raise ValueError('collector identity changed')
        if not source_row:
            store.db.execute('INSERT INTO policy2_collector_source VALUES(%s,%s)', (wiki, snapshot['identity']))
        current = store.db.execute('SELECT observation_id,epoch FROM policy2_collector_ack WHERE wiki=%s',
                                   (wiki,)).fetchone()
        if current:
            validate_observation_transition({'observation_id': current[0], 'epoch': current[1]},
                                            {'observation_id': snapshot['observation_id'],
                                             'epoch': snapshot.get('epoch')})
        gaps = [(gap['start'].timestamp(), gap['end'].timestamp(), gap['cause']) for gap in snapshot['gaps']]
        existing = set(store.db.execute('SELECT start_time,end_time,cause FROM policy2_observed_gaps WHERE wiki=%s',
                                        (wiki,)).fetchall())
        if not existing.issubset(set(gaps)):
            raise ValueError('recorded collector gaps disappeared or changed')
        open_gap = snapshot['open_gap']
        new_open = (open_gap['start'].timestamp(), open_gap['cause']) if open_gap else None
        old_open = store.db.execute('SELECT start_time,cause FROM policy2_collector_open_gap WHERE wiki=%s',
                                    (wiki,)).fetchone()
        if old_open and old_open != new_open and not any((start, cause) == old_open for start, _, cause in gaps):
            raise ValueError('recorded open gap disappeared or changed')
        for start, end, cause in sorted(set(gaps) - existing):
            store.record_observed_gap(wiki, start, end, cause=cause)
        if gap_recovery_since is not None and any(gap.get('resume_vector') for gap in snapshot['gaps']):
            partitions = {str(part) for part, in store.db.execute(
                'SELECT partition FROM policy2_kafka_checkpoints WHERE wiki=%s', (wiki,))}
            for gap, (start, end, _) in zip(snapshot['gaps'], gaps, strict=True):
                vector = gap.get('resume_vector')
                if vector and set(vector) == partitions:
                    record_sse_resume(store.db, wiki, start, end, vector)
        if old_open and old_open != new_open:
            store.db.execute('DELETE FROM policy2_collector_open_gap WHERE wiki=%s', (wiki,))
        if new_open and old_open != new_open:
            state = store.db.execute('SELECT scope_start,tx FROM state WHERE wiki=%s', (wiki,)).fetchone()
            if (new_open[0] < state[1] and state[0] < state[1]
                    and not frontier_rc_covers(store.db, wiki, max(new_open[0],state[0]), state[1])):
                store.record_pre_frontier_issue(wiki, max(new_open[0], state[0]), kind='gap_before_tx',
                                                revision_id=0, source='sse')
            store.db.execute('INSERT INTO policy2_collector_open_gap VALUES(%s,%s,%s)', (wiki, *new_open))
        epoch = snapshot.get('epoch')
        if current and current[1] and current[1] != epoch:
            store.db.execute('UPDATE policy2_collector_ack_epochs SET closed=true WHERE wiki=%s AND epoch=%s',
                             (wiki, current[1]))
        if epoch:
            old = store.db.execute('''SELECT connected_at,ack_id,marker,marker_at,recorded_at,vector,closed
                FROM policy2_collector_ack_epochs
                WHERE wiki=%s AND epoch=%s''', (wiki, epoch)).fetchone()
            vector = snapshot['vector']
            if old:
                previous = dict(zip(('connected_at', 'ack_id', 'marker', 'marker_at', 'recorded_at', 'vector',
                                     'closed'), old, strict=True))
                validate_ack_transition(previous, snapshot)
            store.db.execute('''INSERT INTO policy2_collector_ack_epochs
                (wiki,epoch,connected_at,ack_id,marker,marker_at,recorded_at,vector)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(wiki,epoch) DO UPDATE
                SET ack_id=excluded.ack_id,marker=excluded.marker,marker_at=excluded.marker_at,
                    recorded_at=excluded.recorded_at,vector=excluded.vector''',
                             (wiki, epoch, snapshot['connected_at'], snapshot['ack_id'], snapshot['marker'],
                              snapshot['marker_at'], snapshot['recorded_at'], Jsonb(vector)))
        store.db.execute('''INSERT INTO policy2_collector_ack
            (wiki,observation_id,status,epoch,connected_at,marker_at,recorded_at,vector)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(wiki) DO UPDATE SET
            observation_id=excluded.observation_id,status=excluded.status,epoch=excluded.epoch,
            connected_at=excluded.connected_at,marker_at=excluded.marker_at,recorded_at=excluded.recorded_at,
            vector=excluded.vector,imported_at=clock_timestamp()''',
                         (wiki, snapshot['observation_id'], snapshot['status'], epoch,
                          snapshot.get('connected_at'), snapshot.get('marker_at'), snapshot.get('recorded_at'),
                          Jsonb(snapshot['vector']) if epoch else None))
    return snapshot['status']


def grant_readonly(db, role):
    """Grant only the checked reader function; never grant direct table access."""
    from psycopg import sql

    if not db.autocommit or not isinstance(role, str) or not role:
        raise ValueError('invalid reader role')
    with db.transaction():
        schema = db.execute('SELECT current_schema()').fetchone()[0]
        if not schema or schema in {'public', 'pg_catalog', 'information_schema'}:
            raise ValueError('reader requires a dedicated policy 2 schema')
        exists = db.execute('''SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname=%s AND c.relname='continuity_schema_meta' AND c.relkind='r' ''',
                            (schema,)).fetchone()
        if not exists:
            raise ValueError('policy 2 schema must already exist')
        MonotonicCoordinator(db).initialize()
        flags = db.execute('''SELECT rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls
            FROM pg_roles WHERE rolname=%s''', (role,)).fetchone()
        if not flags or any(flags):
            raise ValueError('reader role has elevated privileges')
        if db.execute('''SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid=m.member
            WHERE r.rolname=%s LIMIT 1''', (role,)).fetchone():
            raise ValueError('reader role has inherited membership')
        if db.execute('''SELECT 1 FROM pg_namespace n JOIN pg_roles r ON r.oid=n.nspowner
            WHERE n.nspname=%s AND r.rolname=%s''', (schema, role)).fetchone():
            raise ValueError('reader owns schema')
        if db.execute('''SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            JOIN pg_roles r ON r.oid=c.relowner WHERE n.nspname=%s AND r.rolname=%s LIMIT 1''',
                      (schema, role)).fetchone():
            raise ValueError('reader owns schema objects')
        schema_id, role_id = sql.Identifier(schema), sql.Identifier(role)
        for principal in (sql.SQL('PUBLIC'), role_id):
            db.execute(sql.SQL('REVOKE ALL ON SCHEMA {} FROM {}').format(schema_id, principal))
            db.execute(sql.SQL('REVOKE ALL ON ALL TABLES IN SCHEMA {} FROM {}').format(schema_id, principal))
            db.execute(sql.SQL('REVOKE ALL ON ALL SEQUENCES IN SCHEMA {} FROM {}').format(schema_id, principal))
            db.execute(sql.SQL('REVOKE ALL ON ALL FUNCTIONS IN SCHEMA {} FROM {}').format(schema_id, principal))
        db.execute(sql.SQL('GRANT USAGE ON SCHEMA {} TO {}').format(schema_id, role_id))
        db.execute(sql.SQL('GRANT EXECUTE ON FUNCTION {}.policy2_read_observed(text,double precision,double precision) TO {}')
                   .format(schema_id, role_id))


class MonotonicCoordinator(Coordinator):
    """Create a fresh policy-2 schema without enabling legacy advancement."""

    def initialize(self):
        with self.db.transaction():
            schema = self.db.execute('SELECT current_schema()').fetchone()[0]
            if not schema or schema in {'public', 'pg_catalog', 'information_schema'}:
                raise ValueError('policy 2 requires a dedicated schema')
            meta = self.db.execute("SELECT to_regclass('continuity_schema_meta')").fetchone()[0]
            if meta is not None:
                # Hold a schema-stability lock without serializing workers on
                # different wikis; DDL changing the guard must wait.
                self.db.execute('LOCK TABLE state IN ACCESS SHARE MODE')
                identity = self.db.execute(
                    'SELECT application,schema_version FROM continuity_schema_meta WHERE singleton=true'
                ).fetchone()
                if identity != ('wikipulse-continuity', 3):
                    raise ValueError('legacy or unknown schema requires an explicit migration')
                present = {r[0] for r in self.db.execute('''SELECT c.relname FROM pg_class c
                    JOIN pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname=current_schema() AND c.relname=ANY(%s)''', (list(TABLES),))}
                trigger = self.db.execute('''SELECT t.tgenabled,t.tgtype,p.proname,p.prosrc FROM pg_trigger t
                    JOIN pg_class c ON c.oid=t.tgrelid
                    JOIN pg_namespace n ON n.oid=c.relnamespace
                    JOIN pg_proc p ON p.oid=t.tgfoid
                    WHERE n.nspname=current_schema() AND c.relname='state'
                    AND p.pronamespace=n.oid
                    AND t.tgname='policy2_state_guard' AND NOT t.tgisinternal''').fetchone()
                extra = self.db.execute("SELECT to_regclass('offsets_quarantine'),to_regclass('policy2_issues'),"
                                        "to_regclass('policy2_observations'),to_regclass('policy2_observed_gaps'),"
                                        "to_regclass('policy2_collector_source'),to_regclass('policy2_legacy_evidence'),"
                                        "to_regclass('policy2_backfill_page_ids'),to_regclass('policy2_backfill_page_conflicts')").fetchone()
                reader = self.db.execute('''SELECT p.prosecdef,p.prosrc,p.proconfig,p.proowner=c.relowner,
                    EXISTS (SELECT 1 FROM aclexplode(coalesce(p.proacl, acldefault('f',p.proowner))) a
                            WHERE a.grantee=0 AND a.privilege_type='EXECUTE')
                    FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
                    JOIN pg_class c ON c.relnamespace=n.oid AND c.relname='state'
                    WHERE n.nspname=current_schema() AND p.proname='policy2_read_observed'
                      AND oidvectortypes(p.proargtypes)='text, double precision, double precision' ''').fetchone()
                guard_ok = trigger == ('O', 27, 'policy2_guard_state', GUARD_BODY)
                if not guard_ok:
                    from ingestion.collector.app.history_pg_shadow_advance import (
                        shadow_guard_is_valid,
                    )
                    guard_ok = shadow_guard_is_valid(self.db, schema, trigger)
                shadow_reader = trigger != ('O', 27, 'policy2_guard_state', GUARD_BODY) and guard_ok
                if (present != set(TABLES) or not guard_ok
                        or any(value is None for value in extra)
                        or reader != (True, _reader_body(self.db, schema, shadow=shadow_reader),
                                      ['search_path=pg_catalog'], True, False)):
                    raise ValueError('incomplete or unprotected policy 2 schema')
                invalid = self.db.execute('''SELECT 1 FROM policy2_issues i
                    LEFT JOIN state s ON s.wiki=i.wiki
                    LEFT JOIN reconciliation_fences f ON f.wiki=i.wiki
                    WHERE s.wiki IS NULL OR f.wiki IS NULL OR f.batch_id IS NOT NULL
                       OR f.frontier<>s.tx OR f.query_start>i.event_time
                    LIMIT 1''').fetchone()
                if invalid:
                    raise ValueError('policy 2 issue is missing its safety fence')
                shadow_resolutions = (schema.startswith('wp_shadow_') and trigger != ('O', 27, 'policy2_guard_state', GUARD_BODY)
                                      and self.db.execute("SELECT to_regclass('policy2_shadow_gap_resolutions')").fetchone()[0] is not None)
                resolved_check = ('''AND NOT EXISTS (SELECT 1 FROM policy2_shadow_gap_resolutions r
                    WHERE r.wiki=g.wiki AND r.start_time=g.start_time AND r.end_time=g.end_time
                    AND r.resolved_until>=LEAST(g.end_time,s.tx))''' if shadow_resolutions else '')
                if has_frontier_rc(self.db):
                    resolved_check += ''' AND NOT policy2_frontier_rc_covers(g.wiki,GREATEST(g.start_time,s.scope_start),
                                                                            LEAST(g.end_time,s.tx))'''
                invalid_gap = self.db.execute('''SELECT 1 FROM policy2_observed_gaps g
                    JOIN state s ON s.wiki=g.wiki
                    WHERE g.start_time<s.tx AND g.end_time>s.scope_start AND NOT EXISTS (
                        SELECT 1 FROM policy2_issues i WHERE i.wiki=g.wiki AND i.kind='gap_before_tx'
                        AND i.revision_id=0 AND i.event_time=GREATEST(g.start_time,s.scope_start)
                        AND i.source='sse') ''' + resolved_check + ' LIMIT 1').fetchone()
                if invalid_gap:
                    raise ValueError('observed gap is missing its issue and safety fence')
                invalid_evidence = self.db.execute('''SELECT 1 FROM policy2_legacy_evidence e
                    LEFT JOIN reconciliation_fences f ON f.wiki=e.wiki WHERE f.wiki IS NULL LIMIT 1''').fetchone()
                if invalid_evidence:
                    raise ValueError('legacy evidence is missing its safety fence')
                return
            self.db.execute('SELECT pg_advisory_xact_lock(1464875860)')
            # Another initializer may have completed while this one waited.
            if self.db.execute("SELECT to_regclass('continuity_schema_meta')").fetchone()[0] is not None:
                return self.initialize()
            super().initialize()
            from psycopg import sql

            self.db.execute(sql.SQL('CREATE FUNCTION policy2_guard_state() RETURNS trigger LANGUAGE plpgsql AS {}')
                            .format(sql.Literal(GUARD_BODY)))
            self.db.execute('''CREATE TRIGGER policy2_state_guard BEFORE UPDATE OR DELETE ON state
                FOR EACH ROW EXECUTE FUNCTION policy2_guard_state()''')
            self.db.execute('''CREATE TABLE offsets_quarantine (
                wiki TEXT NOT NULL, source_cluster TEXT NOT NULL, topic TEXT NOT NULL,
                partition INTEGER NOT NULL, next_offset BIGINT NOT NULL,
                PRIMARY KEY(wiki,source_cluster,topic,partition))''')
            self.db.execute('''CREATE TABLE policy2_issues (
                wiki TEXT NOT NULL, kind TEXT NOT NULL, revision_id BIGINT NOT NULL,
                event_time DOUBLE PRECISION NOT NULL, source TEXT NOT NULL,
                PRIMARY KEY(wiki,kind,revision_id,event_time,source))''')
            self.db.execute('''CREATE TABLE policy2_observations (
                wiki TEXT NOT NULL, revision_id BIGINT NOT NULL, event_time DOUBLE PRECISION NOT NULL,
                page_id BIGINT, source TEXT NOT NULL,
                UNIQUE NULLS NOT DISTINCT (wiki,revision_id,event_time,page_id,source))''')
            self.db.execute('''CREATE TABLE policy2_observed_gaps (
                wiki TEXT NOT NULL REFERENCES state(wiki), start_time DOUBLE PRECISION NOT NULL,
                end_time DOUBLE PRECISION NOT NULL, cause TEXT NOT NULL, PRIMARY KEY(wiki,start_time))''')
            self.db.execute('''CREATE TABLE policy2_collector_source (
                wiki TEXT PRIMARY KEY REFERENCES state(wiki), identity TEXT NOT NULL)''')
            self.db.execute('''CREATE TABLE policy2_legacy_evidence (
                wiki TEXT NOT NULL REFERENCES state(wiki), source_table TEXT NOT NULL,
                ordinal BIGINT NOT NULL, row_data TEXT NOT NULL, PRIMARY KEY(wiki,source_table,ordinal))''')
            _create_page_id_stage(self.db)
            reader_id = sql.Identifier(schema, 'policy2_read_observed')
            self.db.execute(sql.SQL('''CREATE FUNCTION {}(p_wiki text,p_start double precision,p_end double precision)
                RETURNS TABLE(scope_start double precision,tx double precision,generation bigint,observed_count bigint)
                LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS {}''')
                            .format(reader_id, sql.Literal(_reader_body(self.db, schema))))
            self.db.execute(sql.SQL('REVOKE ALL ON FUNCTION {}(text,double precision,double precision) FROM PUBLIC')
                            .format(reader_id))
            self.db.execute('UPDATE continuity_schema_meta SET schema_version=3 WHERE singleton=true')

    def invalidate_after_rewind(self, wiki, tx):
        raise ValueError('policy 2 does not permit rewinding T_x')

    def create_batch(self, wiki, ends, *, overlap_seconds):
        raise ValueError('policy 2 gap evidence and dispatcher are not connected')

    def record_observed_gap(self, wiki, start, end, *, cause):
        """Store an unverified closed collector observation; never call a source."""
        if (wiki not in {'enwiki', 'viwiki'} or type(start) not in (int, float)
                or type(end) not in (int, float) or not math.isfinite(start) or not math.isfinite(end)
                or start >= end or cause not in {'sse_eof', 'sse_transport_error', 'collector_stopped'}):
            raise ValueError('invalid observed gap')
        with self.db.transaction():
            self.initialize()
            state = self.db.execute('SELECT scope_start,tx FROM state WHERE wiki=%s FOR UPDATE', (wiki,)).fetchone()
            if not state:
                raise ValueError('wiki not bootstrapped')
            old = self.db.execute('SELECT end_time,cause FROM policy2_observed_gaps '
                                  'WHERE wiki=%s AND start_time=%s', (wiki, start)).fetchone()
            if old:
                if old != (end, cause):
                    raise ValueError('recorded gap changed')
            schema = self.db.execute('SELECT current_schema()').fetchone()[0]
            shadow_resolved = (schema.startswith('wp_shadow_') and self.db.execute(
                "SELECT to_regclass('policy2_shadow_gap_resolutions')").fetchone()[0] is not None
                and self.db.execute('''SELECT 1 FROM policy2_shadow_gap_resolutions
                    WHERE wiki=%s AND start_time=%s AND end_time=%s AND resolved_until>=LEAST(%s,%s)''',
                                    (wiki, start, end, end, state[1])).fetchone())
            if (start < state[1] and end > state[0] and not shadow_resolved
                    and not frontier_rc_covers(self.db,wiki,max(start,state[0]),min(end,state[1]))):
                self.record_pre_frontier_issue(wiki, max(start, state[0]), kind='gap_before_tx',
                                               revision_id=0, source='sse')
            if not old:
                self.db.execute('INSERT INTO policy2_observed_gaps VALUES(%s,%s,%s,%s)', (wiki, start, end, cause))
                self.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=%s', (wiki,))
            return old is None

    def prepare_observed_gap(self, wiki, gap_start, ends):
        """Stage jobs only; caller's observation is not authenticated source proof."""
        if (wiki not in {'enwiki', 'viwiki'} or type(gap_start) not in (int, float)
                or not math.isfinite(gap_start) or not isinstance(ends, (tuple, list))
                or not 1 <= len(ends) <= 100
                or any(type(x) not in (int, float) or not math.isfinite(x) for x in ends)):
            raise ValueError('invalid gap batch')
        with self.db.transaction():
            self.initialize()
            state = self.db.execute('SELECT tx,coverage_epoch FROM state WHERE wiki=%s FOR UPDATE',
                                    (wiki,)).fetchone()
            gap = self.db.execute('SELECT end_time FROM policy2_observed_gaps WHERE wiki=%s AND start_time=%s',
                                  (wiki, gap_start)).fetchone()
            if not state or not gap:
                raise ValueError('observed gap not available')
            tx, epoch = state
            starts = [max(tx, gap_start), *ends[:-1]]
            if ends[-1] > gap[0] or any(start >= end for start, end in zip(starts, ends, strict=True)):
                raise ValueError('job bounds exceed observed gap')
            if (self.db.execute('SELECT 1 FROM reconciliation_fences WHERE wiki=%s', (wiki,)).fetchone()
                    or self.db.execute('SELECT 1 FROM conflicts WHERE wiki=%s', (wiki,)).fetchone()):
                raise ValueError('wiki already fenced or conflicted')
            batch_id = uuid4().hex
            self.db.execute('INSERT INTO reconciliation_fences VALUES(%s,%s,%s,%s,%s)',
                            (wiki, tx, starts[0], ends[-1], batch_id))
            self.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=%s', (wiki,))
            ids = []
            for start, end in zip(starts, ends, strict=True):
                row = self.db.execute('''INSERT INTO backfill_jobs
                    (wiki,start_time,end_time,query_start,coverage_epoch,batch_id,status)
                    VALUES(%s,%s,%s,%s,%s,%s,'queued') RETURNING id''',
                                      (wiki, start, end, start, epoch, batch_id)).fetchone()
                ids.append(row[0])
            return ids

    def record_pre_frontier_issue(self, wiki, event_time, *, kind, revision_id, source):
        """Record a pre-frontier problem and fence the wiki, never move T_x.

        Source labels are observations, not verification of upstream evidence.
        This method does not merge revisions or authorize source requests.
        """
        if (wiki not in {'enwiki', 'viwiki'} or type(event_time) not in (int, float)
                or not math.isfinite(event_time) or kind not in {'revision_conflict', 'late_revision', 'gap_before_tx'}
                or type(revision_id) is not int or revision_id < 0
                or (kind in {'revision_conflict', 'late_revision'} and revision_id == 0)
                or (kind == 'gap_before_tx' and revision_id != 0)
                or source not in {'kafka', 'sse', 'recentchanges', 'operator'}):
            raise ValueError('invalid issue')
        with self.db.transaction():
            self.initialize()
            state = self.db.execute('SELECT scope_start,tx FROM state WHERE wiki=%s FOR UPDATE', (wiki,)).fetchone()
            if not state or not state[0] <= event_time < state[1]:
                raise ValueError('issue is not before the current frontier')
            inserted = self.db.execute('''INSERT INTO policy2_issues(wiki,kind,revision_id,event_time,source)
                VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING wiki''',
                                       (wiki, kind, revision_id, event_time, source)).fetchone()
            if not inserted:
                return False
            self.db.execute('''UPDATE state SET coverage_epoch=coverage_epoch+1,generation=generation+1
                WHERE wiki=%s''', (wiki,))
            self.db.execute('''UPDATE backfill_jobs SET status='invalid'
                WHERE wiki=%s AND status IN ('queued','leased','complete')''', (wiki,))
            self.db.execute('''INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end,batch_id)
                VALUES(%s,%s,%s,%s,NULL) ON CONFLICT(wiki) DO UPDATE SET frontier=excluded.frontier,
                query_start=LEAST(reconciliation_fences.query_start,excluded.query_start),
                query_end=GREATEST(reconciliation_fences.query_end,excluded.query_end),batch_id=NULL''',
                            (wiki, state[1], event_time, state[1]))
            return True

    def observe_late_revision(self, wiki, revision_id, event_time, *, page_id, source):
        """Merge one unverified late observation and fence any changed result.

        This isolated method has no Kafka checkpoint or Wikimedia proof and is
        not connected to a LIVE worker; its source label is not an attestation.
        """
        if (wiki not in {'enwiki', 'viwiki'} or type(revision_id) is not int or revision_id <= 0
                or type(event_time) not in (int, float) or not math.isfinite(event_time)
                or (page_id is not None and (type(page_id) is not int or page_id <= 0))
                or source not in {'sse', 'recentchanges'}):
            raise ValueError('invalid late revision observation')
        mask = 4 if source == 'sse' else 2
        with self.db.transaction():
            self.initialize()
            state = self.db.execute('SELECT scope_start,tx FROM state WHERE wiki=%s FOR UPDATE', (wiki,)).fetchone()
            if not state or not state[0] <= event_time < state[1]:
                raise ValueError('revision is not before the current frontier')
            old = self.db.execute('''SELECT event_time,page_id,sources FROM revisions
                WHERE wiki=%s AND revision_id=%s FOR UPDATE''', (wiki, revision_id)).fetchone()
            observed = self.db.execute('''INSERT INTO policy2_observations(wiki,revision_id,event_time,page_id,source)
                VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING wiki''',
                                       (wiki, revision_id, event_time, page_id, source)).fetchone()
            if old and (old[0] != event_time or (old[1] is not None and page_id is not None and old[1] != page_id)):
                self.db.execute('''INSERT INTO conflicts(wiki,revision_id,event_time,incoming_time)
                    VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING''', (wiki, revision_id, old[0], event_time))
                issue = self.record_pre_frontier_issue(wiki, min(old[0], event_time), kind='revision_conflict',
                                                       revision_id=revision_id, source=source)
                if observed and not issue:
                    self.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=%s', (wiki,))
                return 'conflict'
            changed = old is None or (old[1] is None and page_id is not None)
            if old is None:
                self.db.execute('INSERT INTO revisions VALUES(%s,%s,%s,%s,%s)',
                                (wiki, revision_id, event_time, page_id, mask))
                minute = math.floor(event_time / 60) * 60
                self.db.execute('''INSERT INTO minutes VALUES(%s,%s,1)
                    ON CONFLICT(wiki,minute) DO UPDATE SET count=minutes.count+1''', (wiki, minute))
            else:
                self.db.execute('''UPDATE revisions SET sources=sources|%s,page_id=coalesce(page_id,%s)
                    WHERE wiki=%s AND revision_id=%s''', (mask, page_id, wiki, revision_id))
            if changed:
                self.db.execute('''INSERT INTO corrections(wiki,revision_id,event_time) VALUES(%s,%s,%s)
                    ON CONFLICT(wiki,revision_id) DO UPDATE SET event_time=excluded.event_time''',
                                (wiki, revision_id, event_time))
                issue = self.record_pre_frontier_issue(wiki, event_time, kind='late_revision',
                                                       revision_id=revision_id, source=source)
                if not issue:
                    self.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=%s', (wiki,))
            elif observed or old[2] | mask != old[2]:
                self.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=%s', (wiki,))
            return 'inserted' if old is None else 'duplicate'

    def _require_legacy_schema(self):
        # The parent page writer calls this hook inside its transaction.
        self.initialize()

    def claim(self, owner, *, lease_seconds):
        if not owner or type(lease_seconds) is not int or lease_seconds < 1:
            raise ValueError('invalid lease')
        with self.db.transaction():
            self.initialize()
            row = self.db.execute('''SELECT j.id FROM backfill_jobs j
                JOIN state s ON s.wiki=j.wiki AND s.coverage_epoch=j.coverage_epoch
                JOIN reconciliation_fences f ON f.wiki=j.wiki AND f.batch_id=j.batch_id
                WHERE (j.status='queued' OR (j.status='leased' AND j.lease_until<=clock_timestamp()))
                  AND f.frontier=s.tx AND f.query_start>=s.tx
                  AND j.query_start=j.start_time AND j.start_time>=f.query_start
                  AND j.end_time>j.start_time AND j.end_time<=f.query_end
                ORDER BY j.start_time,j.id FOR UPDATE OF s,j SKIP LOCKED LIMIT 1''').fetchone()
            if row is None:
                return None
            result = self.db.execute('''UPDATE backfill_jobs SET status='leased',token=token+1,
                lease_owner=%s,lease_until=clock_timestamp()+(%s * interval '1 second')
                WHERE id=%s RETURNING id,token,cursor''', (owner, lease_seconds, row[0])).fetchone()
            return Lease(*result)

    def save_page(self, job, token, owner, **kwargs):
        failure = None
        with self.db.transaction():
            self.initialize()
            row = self.db.execute('''SELECT 1 FROM backfill_jobs j
                JOIN state s ON s.wiki=j.wiki AND s.coverage_epoch=j.coverage_epoch
                JOIN reconciliation_fences f ON f.wiki=j.wiki AND f.batch_id=j.batch_id
                WHERE j.id=%s AND f.frontier=s.tx AND f.query_start>=s.tx
                  AND j.query_start=j.start_time AND j.start_time>=f.query_start
                  AND j.end_time>j.start_time AND j.end_time<=f.query_end
                FOR UPDATE OF s,j,f''', (job,)).fetchone()
            if not row:
                raise StaleLease('job bounds or fence are no longer valid')
            try:
                result = super().save_page(job, token, owner, **kwargs)
            except (SourceConflict, SourceIncomplete) as exc:
                # The parent persists these outcomes before raising; preserve
                # that evidence when this outer transaction commits.
                failure = exc
        if failure is not None:
            raise failure
        return result

    def save_page_with_ids(self, job, token, owner, *, observations, **kwargs):
        """Stage page IDs with a source page; never authorize or commit it to canonical."""
        if not isinstance(observations, (tuple, list)):
            raise ValueError('invalid source observations')
        triples, pages = [], []
        for row in observations:
            if not isinstance(row, (tuple, list)) or len(row) != 4:
                raise ValueError('invalid source observation')
            revision, stamp, kind, page_id = row
            if page_id is not None and (type(page_id) is not int or not 0 < page_id < 2**63):
                raise ValueError('invalid page id')
            triples.append((revision, stamp, kind))
            pages.append((revision, page_id))
        failure = None
        with self.db.transaction():
            try:
                self.save_page(job, token, owner, observations=triples, **kwargs)
            except (SourceConflict, SourceIncomplete) as exc:
                failure = exc
            if failure is None:
                for revision, page_id in pages:
                    old = self.db.execute('SELECT page_id FROM policy2_backfill_page_ids '
                                          'WHERE job_id=%s AND revision_id=%s', (job, revision)).fetchone()
                    if old and old[0] is not None and page_id is not None and old[0] != page_id:
                        self.db.execute('''INSERT INTO policy2_backfill_page_conflicts VALUES(%s,%s,%s,%s)
                            ON CONFLICT DO NOTHING''', (job, revision, old[0], page_id))
                        self.db.execute("UPDATE backfill_jobs SET status='blocked' WHERE id=%s", (job,))
                        failure = SourceConflict('conflicting page IDs; reconciliation required')
                        break
                    self.db.execute('''INSERT INTO policy2_backfill_page_ids VALUES(%s,%s,%s)
                        ON CONFLICT(job_id,revision_id) DO UPDATE SET page_id=coalesce(
                        policy2_backfill_page_ids.page_id,excluded.page_id)''', (job, revision, page_id))
        if failure is not None:
            raise failure
