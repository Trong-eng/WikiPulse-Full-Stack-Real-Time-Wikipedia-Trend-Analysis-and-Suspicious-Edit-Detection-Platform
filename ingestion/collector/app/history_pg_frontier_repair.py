"""Repair the Gap at the PostgreSQL frontier using RecentChanges receipts."""

from datetime import datetime, timezone

from psycopg import sql
from psycopg.types.json import Jsonb

from ingestion.collector.app.history_pg_retained_gap import merge_recentchanges_rows
from ingestion.collector.app.history_pg_shadow_advance import _advance_body, install_shadow_advancer
from ingestion.collector.app.history_pg_source import SourcePageError

COOLDOWN = 12
GAP_JOB = 'policy2_frontier_rc_job'
TAIL_JOB = 'policy2_frontier_tail_rc_job'


def _gap_body(s):
    return f'''
      SELECT CASE WHEN bound>x THEN least(bound,min(g.end_time)) END
      FROM {s}.policy2_observed_gaps g
      WHERE g.wiki=w AND g.start_time<=x AND g.end_time>x
        AND NOT EXISTS(SELECT 1 FROM {s}.policy2_frontier_rc_windows r
                       WHERE r.wiki=w AND r.start_time<=x AND r.end_time>=g.end_time)
      HAVING count(*)=1
    '''


def _barrier_body(s):
    return f'''
      SELECT CASE WHEN jsonb_typeof(v)='object' THEN coalesce((SELECT count(*)
        FROM {s}.policy2_kafka_checkpoints WHERE wiki=w)>0 AND
        (SELECT count(*) FROM jsonb_object_keys(v))=(SELECT count(*)
        FROM {s}.policy2_kafka_checkpoints WHERE wiki=w)
        AND NOT EXISTS(SELECT 1 FROM {s}.policy2_kafka_checkpoints k WHERE k.wiki=w
          AND (v->>k.partition::text IS NULL OR jsonb_typeof(v->k.partition::text)<>'number'
               OR CASE WHEN (v->>k.partition::text) ~ '^[0-9]{{1,19}}$'
                   THEN (v->>k.partition::text)::numeric>k.next_offset ELSE true END)),false) ELSE false END
    '''


def _commit_source_body(s):
    return f'''
      DECLARE current_tx double precision; proof record;
      BEGIN
        SELECT tx INTO current_tx FROM {s}.state WHERE wiki=w FOR UPDATE;
        SELECT * INTO proof FROM {s}.policy2_frontier_source_windows
          WHERE wiki=w AND start_time=current_tx;
        IF NOT FOUND OR proof.end_time>current_tx+300
          OR proof.end_time>extract(epoch FROM clock_timestamp())-120
          OR NOT {s}.policy2_frontier_barrier_met(w,proof.ack_vector)
          OR NOT EXISTS(SELECT 1 FROM {s}.policy2_collector_source WHERE wiki=w AND identity=proof.source)
          OR NOT EXISTS(SELECT 1 FROM {s}.policy2_kafka_streams k WHERE k.wiki=w
                        AND (k.instance_id,k.cluster_id,k.topic_id,k.topic_name)=
                            (proof.instance,proof.cluster,proof.topic_id,proof.topic))
          OR NOT EXISTS(SELECT 1 FROM {s}.policy2_collector_ack_epochs WHERE wiki=w AND closed
                        AND marker_at=to_timestamp(current_tx) AND recorded_at<=to_timestamp(proof.end_time))
          OR NOT EXISTS(SELECT 1 FROM {s}.policy2_observed_gaps WHERE wiki=w AND start_time=proof.end_time)
          OR EXISTS(SELECT 1 FROM {s}.policy2_observed_gaps WHERE wiki=w
                    AND start_time<proof.end_time AND end_time>current_tx)
          OR EXISTS(SELECT 1 FROM {s}.policy2_issues WHERE wiki=w)
          OR EXISTS(SELECT 1 FROM {s}.conflicts WHERE wiki=w)
          OR EXISTS(SELECT 1 FROM {s}.policy2_legacy_evidence WHERE wiki=w)
          OR EXISTS(SELECT 1 FROM {s}.reconciliation_fences WHERE wiki=w)
          OR EXISTS(SELECT 1 FROM {s}.policy2_frontier_rc_job WHERE wiki=w)
          OR EXISTS(SELECT 1 FROM {s}.policy2_frontier_tail_rc_job WHERE wiki=w)
        THEN RETURN current_tx; END IF;
        UPDATE {s}.state SET tx=proof.end_time,generation=generation+1 WHERE wiki=w;
        RETURN proof.end_time;
      END
    '''


def _check_tail_body(s):
    return f'''
      DECLARE current_tx double precision;
      BEGIN
        SELECT tx INTO current_tx FROM {s}.state WHERE wiki=w FOR UPDATE;
        IF NOT FOUND OR current_tx<>frontier OR disconnect<=current_tx OR disconnect>current_tx+300
          OR reconnect<=disconnect OR disconnect>extract(epoch FROM clock_timestamp())-120
          OR observed_start NOT IN (frontier,disconnect)
          OR NOT EXISTS(SELECT 1 FROM {s}.policy2_collector_source WHERE wiki=w AND identity=proof->>'source')
          OR NOT EXISTS(SELECT 1 FROM {s}.policy2_kafka_streams k WHERE k.wiki=w AND
                        jsonb_build_array(k.instance_id,k.cluster_id,k.topic_id,k.topic_name)=proof->'stream')
          OR NOT EXISTS(SELECT 1 FROM {s}.policy2_collector_ack_epochs e WHERE e.wiki=w AND e.closed
                        AND e.epoch=proof->>'epoch' AND e.marker_at=to_timestamp(current_tx)
                        AND e.recorded_at<=to_timestamp(disconnect) AND e.vector=proof->'ack')
          OR NOT EXISTS(SELECT 1 FROM {s}.policy2_observed_gaps g WHERE g.wiki=w
                        AND (g.start_time,g.end_time,g.cause)=(observed_start,reconnect,cause_value))
          OR EXISTS(SELECT 1 FROM {s}.policy2_observed_gaps g WHERE g.wiki=w
                    AND g.start_time<disconnect AND g.end_time>current_tx
                    AND (g.start_time,g.end_time,g.cause)<>(observed_start,reconnect,cause_value))
          OR ((proof->'anchors') ?& ARRAY['codfw.mediawiki.recentchange','eqiad.mediawiki.recentchange'])
             IS DISTINCT FROM true
          OR jsonb_typeof(proof->'anchors'->'codfw.mediawiki.recentchange'->0) IS DISTINCT FROM 'number'
          OR jsonb_typeof(proof->'anchors'->'codfw.mediawiki.recentchange'->1) IS DISTINCT FROM 'number'
          OR jsonb_typeof(proof->'anchors'->'eqiad.mediawiki.recentchange'->0) IS DISTINCT FROM 'number'
          OR (allow_rc AND (observed_start<>disconnect OR
              proof->'anchors'->'eqiad.mediawiki.recentchange'->1 IS DISTINCT FROM 'null'::jsonb))
          OR (NOT allow_rc AND (
              jsonb_typeof(proof->'anchors'->'eqiad.mediawiki.recentchange'->1) IS DISTINCT FROM 'number'
              OR EXISTS(SELECT 1 FROM {s}.policy2_frontier_tail_rc_job WHERE wiki=w)))
          OR jsonb_typeof(proof->'revisions') IS DISTINCT FROM 'array'
          OR EXISTS(SELECT 1 FROM {s}.policy2_issues WHERE wiki=w)
          OR EXISTS(SELECT 1 FROM {s}.conflicts WHERE wiki=w)
          OR EXISTS(SELECT 1 FROM {s}.policy2_legacy_evidence WHERE wiki=w)
          OR EXISTS(SELECT 1 FROM {s}.reconciliation_fences WHERE wiki=w)
          OR EXISTS(SELECT 1 FROM {s}.policy2_frontier_rc_job WHERE wiki=w)
        THEN RETURN 'tail_boundary_changed'; END IF;
        IF {s}.policy2_frontier_barrier_met(w,proof->'end_offsets') IS DISTINCT FROM true
           OR {s}.policy2_frontier_barrier_met(w,proof->'ack') IS DISTINCT FROM true
           OR EXISTS(SELECT 1 FROM jsonb_each_text(proof->'ack') p
                     WHERE (proof->'end_offsets'->>p.key)::numeric < p.value::numeric)
        THEN RETURN 'tail_waiting_kafka'; END IF;
        IF EXISTS(SELECT 1 FROM jsonb_to_recordset(proof->'revisions') AS p(
                          revision_id bigint,event_time double precision,event_type text,page_id bigint)
                  WHERE NOT EXISTS(SELECT 1 FROM {s}.revisions r
                    JOIN {s}.policy2_kafka_types t USING(wiki,revision_id)
                    WHERE r.wiki=w AND r.revision_id=p.revision_id AND r.event_time=p.event_time
                      AND t.event_type=p.event_type AND (r.sources & 4)=4
                      AND (p.page_id IS NULL OR r.page_id=p.page_id)))
        THEN RETURN 'tail_revision_mismatch'; END IF;
        RETURN 'ready';
      END
    '''


def _commit_verified_tail_body(s):
    return f'''
      DECLARE verdict text;
      BEGIN
        verdict := {s}.policy2_frontier_check_tail(w,frontier,disconnect,reconnect,observed_start,cause_value,proof,false);
        IF verdict<>'ready' THEN RETURN verdict; END IF;
        INSERT INTO {s}.policy2_frontier_auto_tails VALUES(w,frontier,disconnect,reconnect,proof);
        UPDATE {s}.state SET tx=disconnect,generation=generation+1 WHERE wiki=w;
        RETURN 'sse_source_tail_committed';
      END
    '''


def _commit_tail_rc_body(s):
    return f'''
      DECLARE work record; verdict text;
      BEGIN
        PERFORM 1 FROM {s}.state WHERE wiki=w FOR UPDATE;
        SELECT * INTO work FROM {s}.policy2_frontier_tail_rc_job WHERE wiki=w FOR UPDATE;
        IF NOT FOUND OR NOT work.complete OR work.cursor IS NOT NULL
          THEN RETURN 'tail_boundary_changed'; END IF;
        verdict := {s}.policy2_frontier_check_tail(w,work.start_time,work.end_time,work.reconnect_time,
                      work.end_time,work.cause,work.evidence,true);
        IF verdict<>'ready' THEN RETURN verdict; END IF;
        INSERT INTO {s}.policy2_frontier_auto_tails VALUES(w,work.start_time,work.end_time,work.reconnect_time,
          work.evidence||jsonb_build_object('method','recentchanges_eqiad_tail','pages',work.pages,
                    'recentchanges_count',jsonb_array_length(work.rows)));
        UPDATE {s}.state SET tx=work.end_time,generation=generation+1 WHERE wiki=w;
        DELETE FROM {s}.policy2_frontier_tail_rc_job WHERE wiki=w;
        RETURN 'sse_recentchanges_tail_committed';
      END
    '''


def _commit_body(s, wiki):
    return f'''
    DECLARE current_tx double precision; work record;
    BEGIN
      SELECT tx INTO STRICT current_tx FROM {s}.state WHERE wiki={wiki} FOR UPDATE;
      SELECT * INTO STRICT work FROM {s}.policy2_frontier_rc_job WHERE wiki={wiki} FOR UPDATE;
      IF current_tx<>work.start_time OR NOT work.complete OR work.cursor IS NOT NULL
        OR work.end_time>current_tx+300
        OR NOT {s}.policy2_frontier_barrier_met({wiki},work.ack_vector)
        OR {s}.policy2_frontier_gap_end({wiki},current_tx,work.end_time) IS DISTINCT FROM work.end_time
        OR work.end_time>extract(epoch FROM clock_timestamp())-120
        OR EXISTS(SELECT 1 FROM {s}.policy2_issues WHERE wiki={wiki})
        OR EXISTS(SELECT 1 FROM {s}.conflicts WHERE wiki={wiki})
        OR EXISTS(SELECT 1 FROM {s}.policy2_legacy_evidence WHERE wiki={wiki})
        OR EXISTS(SELECT 1 FROM {s}.policy2_frontier_tail_rc_job WHERE wiki={wiki})
        OR EXISTS(SELECT 1 FROM {s}.reconciliation_fences f JOIN {s}.state x USING(wiki)
                  WHERE f.wiki={wiki} AND (f.frontier,f.query_start,f.query_end,f.batch_id)
                  IS DISTINCT FROM (current_tx,x.scope_start,current_tx,NULL::text))
      THEN RAISE EXCEPTION 'incomplete or invalid frontier repair'; END IF;
      INSERT INTO {s}.policy2_frontier_rc_windows VALUES({wiki},current_tx,work.end_time);
      UPDATE {s}.state SET tx=work.end_time,generation=generation+1 WHERE wiki={wiki};
      DELETE FROM {s}.reconciliation_fences f USING {s}.state s
        WHERE f.wiki={wiki} AND s.wiki=f.wiki AND f.frontier=current_tx AND f.query_end=current_tx
          AND f.query_start=s.scope_start AND f.batch_id IS NULL;
      DELETE FROM {s}.policy2_frontier_rc_job WHERE wiki={wiki};
      RETURN work.end_time;
    END
    '''


def _live_body(s):
    original = _advance_body(s, runtime=True)
    # Keep all live ACK/identity checks and end the move at the current Data minute.
    original = original.replace('coalesce(v_gap,\'Infinity\'::double precision));',
                                'coalesce(v_gap,\'Infinity\'::double precision),floor(v_tx/60)*60+60);')
    return original.replace('SELECT min(x.start_time) INTO v_gap', f'''
        IF {s}.policy2_frontier_gap_end(p_wiki,v_tx,v_tx+300) IS NOT NULL
           OR EXISTS(SELECT 1 FROM {s}.policy2_frontier_rc_job WHERE wiki=p_wiki)
           OR EXISTS(SELECT 1 FROM {s}.policy2_frontier_tail_rc_job WHERE wiki=p_wiki) THEN
            RETURN QUERY SELECT 'gap'::text,v_tx; RETURN;
        END IF;
        SELECT min(x.start_time) INTO v_gap''').replace('WHERE g.wiki=p_wiki AND g.end_time>v_tx',
        f'WHERE g.wiki=p_wiki AND g.end_time>v_tx AND (g.start_time>=v_tx OR NOT '
        f'{s}.policy2_frontier_rc_covers(p_wiki,g.start_time,v_tx))')


def install_frontier_repair(db, wiki, role, *, worker=None, reader=None):
    """Run as the schema administrator on a single, already transferred wiki."""
    schema, = db.execute('SELECT current_schema()').fetchone()
    ident = sql.Identifier(schema)
    with db.transaction():
        if db.execute('SELECT wiki FROM state').fetchall() != [(wiki,)]:
            raise ValueError('one dedicated wiki schema required')
        if not db.execute("SELECT to_regclass('policy2_shadow_advancer')").fetchone()[0]:
            install_shadow_advancer(db, role)
        owner, = db.execute('SELECT role_name FROM policy2_shadow_advancer WHERE singleton').fetchone()
        owner_id = sql.Identifier(owner)
        db.execute('''CREATE TABLE IF NOT EXISTS policy2_frontier_rc_job (
          wiki text PRIMARY KEY REFERENCES state(wiki), start_time double precision NOT NULL,
          end_time double precision NOT NULL CHECK(end_time>start_time AND end_time<=start_time+300),
          cursor text, pages integer NOT NULL DEFAULT 0, seen jsonb NOT NULL DEFAULT '[]',
          rows jsonb NOT NULL DEFAULT '[]', complete boolean NOT NULL DEFAULT false,
          next_request timestamptz NOT NULL DEFAULT '-infinity')''')
        db.execute('ALTER TABLE policy2_frontier_rc_job ADD COLUMN IF NOT EXISTS ack_vector jsonb')
        db.execute('''CREATE TABLE IF NOT EXISTS policy2_frontier_tail_rc_job (
          LIKE policy2_frontier_rc_job INCLUDING DEFAULTS INCLUDING CONSTRAINTS,
          PRIMARY KEY(wiki), FOREIGN KEY(wiki) REFERENCES state(wiki),
          reconnect_time double precision NOT NULL CHECK(reconnect_time>end_time),
          cause text NOT NULL, evidence jsonb NOT NULL)''')
        db.execute('''CREATE TABLE IF NOT EXISTS policy2_frontier_rc_windows (
          wiki text NOT NULL, start_time double precision NOT NULL, end_time double precision NOT NULL,
          PRIMARY KEY(wiki,start_time), CHECK(end_time>start_time))''')
        db.execute('''CREATE TABLE IF NOT EXISTS policy2_frontier_source_windows (
          wiki text NOT NULL REFERENCES state(wiki), start_time double precision NOT NULL,
          end_time double precision NOT NULL CHECK(end_time>start_time AND end_time<=start_time+300),
          source text NOT NULL, instance text NOT NULL, cluster text NOT NULL, topic_id text NOT NULL,
          topic text NOT NULL, ack_vector jsonb NOT NULL, receipt_sha256 text NOT NULL
          CHECK(receipt_sha256 ~ '^[0-9a-f]{64}$'), PRIMARY KEY(wiki,start_time))''')
        db.execute('''CREATE TABLE IF NOT EXISTS policy2_frontier_auto_tails (
          wiki text NOT NULL REFERENCES state(wiki), start_time double precision NOT NULL,
          end_time double precision NOT NULL CHECK(end_time>start_time AND end_time<=start_time+300),
          reconnect_time double precision NOT NULL CHECK(reconnect_time>end_time),
          evidence jsonb NOT NULL, PRIMARY KEY(wiki,start_time))''')
        s = ident.as_string(db)
        functions = (
            ('policy2_frontier_gap_end', 'w text,x double precision,bound double precision',
             'text,double precision,double precision', 'double precision', 'sql', _gap_body(s)),
            ('policy2_frontier_barrier_met', 'w text,v jsonb',
             'text,jsonb', 'boolean', 'sql', _barrier_body(s)),
            ('policy2_frontier_rc_covers', 'w text,a double precision,b double precision',
             'text,double precision,double precision', 'boolean', 'sql', f'''
              SELECT b<=a OR coalesce((SELECT range_agg(tstzrange(to_timestamp(start_time),to_timestamp(end_time)))
                  @> tstzrange(to_timestamp(a),to_timestamp(b)) FROM (
                    SELECT start_time,end_time FROM {s}.policy2_frontier_rc_windows
                      WHERE wiki=w AND start_time<b AND end_time>a
                    UNION ALL SELECT start_time,end_time FROM {s}.policy2_frontier_auto_tails
                      WHERE wiki=w AND start_time<b AND end_time>a
                  ) coverage),false)'''),
            ('policy2_frontier_commit', '', '', 'double precision', 'plpgsql',
             _commit_body(s, sql.Literal(wiki).as_string(db))),
            ('policy2_frontier_commit_source', 'w text', 'text', 'double precision',
             'plpgsql', _commit_source_body(s)),
            ('policy2_frontier_check_tail',
             'w text,frontier double precision,disconnect double precision,reconnect double precision,'
             'observed_start double precision,cause_value text,proof jsonb,allow_rc boolean',
             'text,double precision,double precision,double precision,double precision,text,jsonb,boolean', 'text',
             'plpgsql', _check_tail_body(s)),
            ('policy2_frontier_commit_verified_tail',
             'w text,frontier double precision,disconnect double precision,reconnect double precision,'
             'observed_start double precision,cause_value text,proof jsonb',
             'text,double precision,double precision,double precision,double precision,text,jsonb', 'text',
             'plpgsql', _commit_verified_tail_body(s)),
            ('policy2_frontier_commit_tail_rc', 'w text', 'text', 'text', 'plpgsql', _commit_tail_rc_body(s)),
            ('policy2_frontier_live_advance', 'p_wiki text,p_source text,p_instance text,p_cluster text,p_topic_id text,p_topic text',
             'text,text,text,text,text,text', 'TABLE(status text,frontier double precision)', 'plpgsql', _live_body(s)),
        )
        for table in ('revisions','minutes',GAP_JOB,TAIL_JOB,'policy2_frontier_rc_windows','policy2_kafka_checkpoints',
                      'policy2_frontier_source_windows','policy2_frontier_auto_tails','policy2_kafka_types'):
            db.execute(sql.SQL('GRANT SELECT ON {} TO {}').format(sql.Identifier(schema,table),owner_id))
        for table in (GAP_JOB, TAIL_JOB):
            db.execute(sql.SQL('GRANT UPDATE,DELETE ON {} TO {}').format(sql.Identifier(schema,table),owner_id))
        db.execute(sql.SQL('GRANT INSERT ON {} TO {}').format(sql.Identifier(schema,'policy2_frontier_rc_windows'),owner_id))
        db.execute(sql.SQL('GRANT INSERT ON {} TO {}').format(sql.Identifier(schema,'policy2_frontier_auto_tails'),owner_id))
        for name, arguments, types, result, language, body in functions:
            fn = sql.Identifier(schema,name)
            signature = sql.SQL('{}({})').format(fn,sql.SQL(types))
            db.execute(sql.SQL('CREATE OR REPLACE FUNCTION {}({}) RETURNS {} LANGUAGE {} SECURITY DEFINER '
                               'SET search_path=pg_catalog AS {}').format(fn,sql.SQL(arguments),sql.SQL(result),
                               sql.SQL(language),sql.Literal(body)))
            db.execute(sql.SQL('REVOKE ALL ON FUNCTION {} FROM PUBLIC').format(signature))
            db.execute(sql.SQL('ALTER FUNCTION {} OWNER TO {}').format(signature,owner_id))
            if worker:
                db.execute(sql.SQL('GRANT EXECUTE ON FUNCTION {} TO {}').format(signature,sql.Identifier(worker)))
        if worker:
            db.execute(sql.SQL('GRANT SELECT ON {} TO {}').format(
                sql.Identifier(schema,'policy2_frontier_source_windows'),sql.Identifier(worker)))
            for table in (GAP_JOB, TAIL_JOB):
                db.execute(sql.SQL('GRANT SELECT,INSERT,UPDATE ON {} TO {}').format(
                    sql.Identifier(schema,table),sql.Identifier(worker)))
            db.execute(sql.SQL('REVOKE EXECUTE ON FUNCTION {}(text,text,text,text,text,text) FROM {}').format(
                sql.Identifier(schema,'policy2_shadow_advance'),sql.Identifier(worker)))
        if reader:
            from ingestion.collector.app.history_pg_serving import install_dashboard_views

            install_dashboard_views(db,wiki,reader)


class FrontierRepair:
    def __init__(self, db, wiki, client, *, confirm_gap=None, verify_tail=None):
        self.db, self.wiki, self.client = db, wiki, client
        self.confirm_gap = confirm_gap
        self.verify_tail = verify_tail

    def _reserve(self):
        db, wiki = self.db, self.wiki
        with db.transaction():
            tx, now = db.execute('SELECT tx,extract(epoch FROM clock_timestamp())::double precision '
                                 'FROM state WHERE wiki=%s FOR UPDATE',(wiki,)).fetchone()
            if any(db.execute(f'SELECT 1 FROM {table} WHERE wiki=%s LIMIT 1',(wiki,)).fetchone()
                   for table in ('policy2_issues','policy2_legacy_evidence','conflicts')):
                return 'fenced', None
            if db.execute('''SELECT 1 FROM reconciliation_fences f JOIN state s USING(wiki)
               WHERE f.wiki=%s AND (f.frontier,f.query_start,f.query_end,f.batch_id)
               IS DISTINCT FROM (s.tx,s.scope_start,s.tx,NULL::text)''',(wiki,)).fetchone():
                return 'fenced', None
            job = db.execute('''SELECT start_time,end_time,cursor,pages,seen,complete,next_request<=clock_timestamp(),ack_vector
                FROM policy2_frontier_rc_job WHERE wiki=%s FOR UPDATE''',(wiki,)).fetchone()
            if job is None:
                gap_end, = db.execute('SELECT policy2_frontier_gap_end(%s,%s,%s)',
                                      (wiki,tx,now-120)).fetchone()
                if gap_end is None:
                    return 'data_or_settling', None
                # Use an ACK from the epoch beginning at the recorded reconnect.
                # Keep the vector fixed for the entire paginated request.
                anchors = db.execute('''SELECT e.vector FROM policy2_collector_ack_epochs e
                    JOIN policy2_observed_gaps g ON g.wiki=e.wiki
                      AND e.connected_at=to_timestamp(g.end_time)
                    WHERE g.wiki=%s AND g.start_time<=%s AND g.end_time>%s
                      AND e.marker_at>=e.connected_at AND e.recorded_at>=e.marker_at
                    LIMIT 2''',(wiki,tx,tx)).fetchall()
                if len(anchors)!=1:
                    return 'waiting_for_gap_ack', None
                vector = anchors[0][0]
                if not self._barrier_met(vector):
                    return 'backlog', None
                if tx <= now - 29*86400:
                    return 'outside_recentchanges_retention', None
                end=min(gap_end,tx+300)
                if self.confirm_gap is not None and not self.confirm_gap(tx, end):
                    return 'waiting_for_confirmed_sse_gap', None
                db.execute('INSERT INTO policy2_frontier_rc_job(wiki,start_time,end_time,ack_vector) '
                           'VALUES(%s,%s,%s,%s)', (wiki,tx,end,Jsonb(vector)))
                job = (tx,end,None,0,[],False,True,vector)
            if job[0] != tx or not job[7]:
                return 'fenced', None
            if not self._barrier_met(job[7]):
                return 'backlog', None
            if job[5]:
                return 'complete',job
            if tx <= now - 29*86400:
                return 'outside_recentchanges_retention', None
            if not job[6]:
                return 'cooldown',None
            self._defer(45)
            return 'ready',job

    def _barrier_met(self, vector):
        result, = self.db.execute('SELECT policy2_frontier_barrier_met(%s,%s)',
                                  (self.wiki,Jsonb(vector))).fetchone()
        return result

    def _reserve_tail(self, proposal):
        db, wiki = self.db, self.wiki
        with db.transaction():
            tx, now = db.execute('SELECT tx,extract(epoch FROM clock_timestamp())::double precision '
                                 'FROM state WHERE wiki=%s FOR UPDATE', (wiki,)).fetchone()
            work = db.execute('''SELECT start_time,end_time,cursor,pages,seen,complete,next_request<=clock_timestamp(),
                                  ack_vector,reconnect_time,cause,evidence
                                  FROM policy2_frontier_tail_rc_job WHERE wiki=%s FOR UPDATE''', (wiki,)).fetchone()
            if work is None:
                if proposal is None:
                    return 'tail_boundary_changed', None
                stop, reconnect, observed_start, cause, evidence = proposal
                if observed_start != stop:
                    return 'tail_boundary_changed', None
                work = (tx, stop, None, 0, [], False, True, evidence['ack'], reconnect, cause, evidence)
            start, stop, _, _, _, complete, due, vector, reconnect, cause, evidence = work
            status, = db.execute('SELECT policy2_frontier_check_tail(%s,%s,%s,%s,%s,%s,%s,true)',
                                 (wiki,start,stop,reconnect,stop,cause,Jsonb(evidence))).fetchone()
            if status != 'ready':
                return status, None
            if complete:
                return 'complete', work
            if start <= now - 29*86400:
                return 'outside_recentchanges_retention', None
            if not due:
                return 'cooldown', None
            db.execute('''INSERT INTO policy2_frontier_tail_rc_job
              (wiki,start_time,end_time,reconnect_time,cause,ack_vector,evidence) VALUES(%s,%s,%s,%s,%s,%s,%s)
              ON CONFLICT(wiki) DO NOTHING''', (wiki,start,stop,reconnect,cause,Jsonb(vector),Jsonb(evidence)))
            self._defer(45, TAIL_JOB)
            return 'ready', work

    def _defer(self, seconds, table=GAP_JOB):
        self.db.execute(sql.SQL("""UPDATE {} SET next_request=clock_timestamp()+%s*interval '1 second'
                                   WHERE wiki=%s""").format(sql.Identifier(table)), (seconds,self.wiki))

    def _finish(self, table):
        db, wiki = self.db, self.wiki
        with db.transaction():
            db.execute('SELECT tx FROM state WHERE wiki=%s FOR UPDATE',(wiki,))
            rows, = db.execute(sql.SQL('SELECT rows FROM {} WHERE wiki=%s AND complete FOR UPDATE')
                               .format(sql.Identifier(table)), (wiki,)).fetchone()
            unique = {}
            for revision,stamp,kind,page_id in rows:
                item = (stamp,kind,page_id)
                if unique.setdefault(revision,item) != item:
                    raise ValueError('RecentChanges returned conflicting revisions')
            merge_recentchanges_rows(db,wiki,unique)
            if table == TAIL_JOB:
                status, = db.execute('SELECT policy2_frontier_commit_tail_rc(%s)', (wiki,)).fetchone()
                if status != 'sse_recentchanges_tail_committed':
                    raise ValueError(status)
                return status
            db.execute('SELECT policy2_frontier_commit()').fetchone()
        return 'gap_committed'

    def tick(self):
        db, wiki = self.db, self.wiki
        tx, = db.execute('SELECT tx FROM state WHERE wiki=%s', (wiki,)).fetchone()
        if db.execute('SELECT 1 FROM policy2_frontier_tail_rc_job WHERE wiki=%s', (wiki,)).fetchone():
            return self._run_job(*self._reserve_tail(None), TAIL_JOB)
        if self.verify_tail is not None:
            proposal = self.verify_tail(wiki, tx)
            if isinstance(proposal, str):
                return proposal
            if proposal is not None:
                disconnect, reconnect, observed_start, cause, proof = proposal
                if proof['anchors'].get('eqiad.mediawiki.recentchange', ())[-1:] == [None]:
                    return self._run_job(*self._reserve_tail(proposal), TAIL_JOB)
                return db.execute('SELECT policy2_frontier_commit_verified_tail(%s,%s,%s,%s,%s,%s,%s)',
                                  (wiki,tx,disconnect,reconnect,observed_start,cause,Jsonb(proof))).fetchone()[0]
        elif db.execute('SELECT 1 FROM policy2_frontier_source_windows WHERE wiki=%s AND start_time=%s',
                        (wiki,tx)).fetchone():
            advanced, = db.execute('SELECT policy2_frontier_commit_source(%s)', (wiki,)).fetchone()
            if advanced > tx:
                return 'sse_source_tail_committed'
        status,job = self._reserve()
        if status == 'data_or_settling':
            source = db.execute('SELECT identity FROM policy2_collector_source WHERE wiki=%s',(wiki,)).fetchone()
            kafka = db.execute('SELECT instance_id,cluster_id,topic_id,topic_name FROM policy2_kafka_streams WHERE wiki=%s',(wiki,)).fetchone()
            if source and kafka:
                return db.execute('SELECT status FROM policy2_frontier_live_advance(%s,%s,%s,%s,%s,%s)',
                                  (wiki,source[0],*kafka)).fetchone()[0]
        return self._run_job(status, job, GAP_JOB)

    def _run_job(self, status, job, table):
        db, wiki = self.db, self.wiki
        tail = table == TAIL_JOB
        if status == 'complete':
            return self._finish_or_fence(table)
        if status != 'ready':
            return status
        start,end,cursor,pages,seen = job[:5]
        gap_start, gap_end = (end, job[8]) if tail else (start, end)
        if self.confirm_gap is not None and not self.confirm_gap(gap_start, gap_end):
            return 'waiting_for_confirmed_sse_gap'
        try:
            kind = 'eqiad_tail' if tail else 'gap'
            print(f'frontier_recentchanges wiki={wiki} start={start:.6f} end={end:.6f} page={pages+1} kind={kind}',flush=True)
            page = self.client.fetch_with_page_ids(wiki,datetime.fromtimestamp(start,timezone.utc),
                                                   datetime.fromtimestamp(end,timezone.utc),cursor)
            next_cursor = page['cursor']
            if (page['missing'] or page['complete'] != (next_cursor is None) or next_cursor in seen
                    or pages >= 100 or any(not start <= row[1] < end for row in page['observations'])):
                raise SourcePageError('incomplete or conflicting RecentChanges page')
        except SourcePageError as error:
            self._defer(max(60,error.retry_after or 0), table)
            return 'source_error'
        result = db.execute(sql.SQL('''UPDATE {} SET rows=rows || %s,seen=seen || %s,
             cursor=%s,pages=pages+1,complete=%s,next_request=clock_timestamp()+%s*interval '1 second'
             WHERE wiki=%s AND start_time=%s AND end_time=%s AND pages=%s AND NOT complete''').format(sql.Identifier(table)),
             (Jsonb(page['observations']),Jsonb([next_cursor] if next_cursor is not None else []),next_cursor,
              page['complete'],COOLDOWN,wiki,start,end,pages))
        if result.rowcount != 1:
            raise ValueError('RecentChanges page lost its reservation')
        return self._finish_or_fence(table) if page['complete'] else 'tail_rc_page' if tail else 'gap_page'

    def _finish_or_fence(self, table):
        try:
            return self._finish(table)
        except ValueError:
            return 'fenced'
