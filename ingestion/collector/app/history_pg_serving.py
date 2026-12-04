"""Read-only policy-2 snapshots for the dashboard's history API."""

import math
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime

from psycopg import sql

from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator, grant_readonly


def install_dashboard_views(db, wiki, role):
    """Install named projections for one wiki in its dedicated canonical schema."""
    if wiki not in {'enwiki', 'viwiki'}:
        raise ValueError('unsupported wiki')
    MonotonicCoordinator(db).initialize()
    wiki_sql = sql.Literal(wiki)
    history = f'{wiki}_retained_gap'
    with db.transaction():
        schema, = db.execute('SELECT current_schema()').fetchone()
        schema_id, role_id = sql.Identifier(schema), sql.Identifier(role)
        grant_readonly(db, role)
        has_resolutions, = db.execute(
            "SELECT to_regclass('policy2_shadow_gap_resolutions') IS NOT NULL").fetchone()
        retained, = db.execute('SELECT to_regclass(%s) IS NOT NULL', (history,)).fetchone()
        frontier_rc, = db.execute(
            "SELECT to_regclass('policy2_frontier_rc_windows') IS NOT NULL"
        ).fetchone()
        historical_column, historical_join, historical_fence = sql.SQL('f.query_end'), sql.SQL(''), sql.SQL('')
        if retained:
            historical_column = sql.SQL('coalesce(h.end_time,f.query_end)')
            historical_join = sql.SQL('LEFT JOIN {} h ON h.wiki=s.wiki').format(sql.Identifier(history))
            historical_fence = sql.SQL('''OR (h.start_time=s.tx AND f.frontier=s.tx
                AND f.query_start=s.scope_start AND f.query_end=s.tx AND f.batch_id IS NULL)''')
        if frontier_rc:
            end = sql.SQL('CASE WHEN s.tx<h.end_time THEN h.end_time END') if retained else sql.SQL('NULL')
            historical_column = sql.SQL('greatest({},f.query_end,j.end_time)').format(end)
            historical_join += sql.SQL(' LEFT JOIN policy2_frontier_rc_job j ON j.wiki=s.wiki AND j.start_time=s.tx')
        observed_gaps = sql.SQL('SELECT start_time,end_time FROM policy2_observed_gaps WHERE wiki={wiki}')
        if has_resolutions:
            observed_gaps = sql.SQL('''SELECT coalesce(x.resolved_until,g.start_time) AS start_time,g.end_time
                FROM policy2_observed_gaps g LEFT JOIN policy2_shadow_gap_resolutions x
                ON (x.wiki,x.start_time,x.end_time)=(g.wiki,g.start_time,g.end_time)
                WHERE g.wiki={wiki} AND coalesce(x.resolved_until,g.start_time)<g.end_time''')
        resolved = sql.SQL('''AND NOT EXISTS (
            SELECT 1 FROM policy2_shadow_gap_resolutions AS x
            WHERE x.wiki=g.wiki AND x.start_time=g.start_time AND x.end_time=g.end_time
              AND x.resolved_until>=least(g.end_time,s.tx))''') if has_resolutions else sql.SQL('')
        open_check = sql.SQL('')
        if frontier_rc:
            covers = sql.Identifier(schema,'policy2_frontier_rc_covers')
            resolved += sql.SQL(' AND NOT {}(g.wiki,greatest(g.start_time,s.scope_start),least(g.end_time,s.tx))').format(covers)
            open_check = sql.SQL(' AND NOT {}(g.wiki,greatest(g.start_time,s.scope_start),s.tx)').format(covers)
            db.execute(sql.SQL('GRANT EXECUTE ON FUNCTION {}(text,double precision,double precision) TO {}')
                       .format(covers,role_id))
        views = {
            'dashboard_state': sql.SQL('''
                SELECT s.wiki,s.scope_start,s.tx,s.generation,{historical_column} AS query_end,
                       a.imported_at,transaction_timestamp() AS as_of
                FROM state AS s
                LEFT JOIN reconciliation_fences AS f ON f.wiki=s.wiki
                LEFT JOIN policy2_collector_ack AS a ON a.wiki=s.wiki
                {historical_join}
                WHERE s.wiki={wiki}
                  AND NOT EXISTS (SELECT 1 FROM conflicts AS c WHERE c.wiki=s.wiki)
                  AND NOT EXISTS (SELECT 1 FROM policy2_issues AS i WHERE i.wiki=s.wiki)
                  AND NOT EXISTS (SELECT 1 FROM policy2_legacy_evidence AS e WHERE e.wiki=s.wiki)
                  AND NOT EXISTS (
                      SELECT 1 FROM policy2_observed_gaps AS g WHERE g.wiki=s.wiki
                        AND g.start_time<s.tx AND g.end_time>s.scope_start {resolved})
                  AND NOT EXISTS (
                      SELECT 1 FROM policy2_collector_open_gap AS g WHERE g.wiki=s.wiki
                        AND g.start_time<s.tx {open_check})
                  AND (f.wiki IS NULL OR (
                      f.frontier=s.tx AND f.query_start=s.tx AND f.query_end>s.tx
                      AND EXISTS (SELECT 1 FROM policy2_observed_gaps AS g WHERE g.wiki=s.wiki
                                   AND g.start_time<=f.query_start AND g.end_time>=f.query_end))
                      {historical_fence})
            ''').format(wiki=wiki_sql, resolved=resolved, historical_column=historical_column,
                        historical_join=historical_join, historical_fence=historical_fence, open_check=open_check),
            'dashboard_revisions': sql.SQL(
                'SELECT event_time,page_id FROM revisions WHERE wiki={}').format(wiki_sql),
            'dashboard_minutes': sql.SQL(
                'SELECT minute,count AS revision_count FROM minutes WHERE wiki={} AND count>0').format(wiki_sql),
            'dashboard_gaps': sql.SQL('''
                {observed_gaps}
                UNION ALL
                SELECT start_time,NULL::double precision FROM policy2_collector_open_gap WHERE wiki={wiki}
            ''').format(wiki=wiki_sql, observed_gaps=observed_gaps.format(wiki=wiki_sql)),
        }
        for name, query in views.items():
            view = sql.Identifier(schema, name)
            db.execute(sql.SQL('CREATE OR REPLACE VIEW {} WITH (security_barrier=true) AS {}').format(view, query))
            db.execute(sql.SQL('REVOKE ALL ON {} FROM PUBLIC').format(view))
            db.execute(sql.SQL('GRANT SELECT ON {} TO {}').format(view, role_id))
        db.execute(sql.SQL(
            'REVOKE EXECUTE ON FUNCTION {}.policy2_read_observed(text,double precision,double precision) FROM {}'
        ).format(schema_id, role_id))


@dataclass(frozen=True)
class DashboardSnapshot:
    db: object
    schema: str
    scope_start: float
    tx: float
    generation: int
    as_of: datetime
    fence_end: float | None
    ledger_fresh: bool

    def count(self, start, end):
        first, last = math.ceil(start / 60) * 60, math.floor(end / 60) * 60
        raw_count = sql.SQL(
            'SELECT count(*) FROM {} WHERE event_time>=%s AND event_time<%s'
        ).format(sql.Identifier(self.schema, 'dashboard_revisions'))
        if first >= last:
            return self.db.execute(raw_count, (start, end)).fetchone()[0]
        total, = self.db.execute(sql.SQL(
            'SELECT coalesce(sum(revision_count),0)::bigint FROM {} WHERE minute>=%s AND minute<%s'
        ).format(sql.Identifier(self.schema, 'dashboard_minutes')), (first, last)).fetchone()
        for left, right in ((start, first), (last, end)):
            if left < right:
                total += self.db.execute(raw_count, (left, right)).fetchone()[0]
        return total

    def minutes(self, start, end):
        return [minute for (minute,) in self.db.execute(sql.SQL(
            'SELECT minute FROM {} WHERE minute>=%s AND minute<%s ORDER BY minute'
        ).format(sql.Identifier(self.schema, 'dashboard_minutes')), (start, end))]

    def gaps(self, start, end):
        return self.db.execute(sql.SQL('''
            SELECT start_time,end_time FROM {}
            WHERE start_time<%s AND (end_time IS NULL OR end_time>%s) ORDER BY start_time
        ''').format(sql.Identifier(self.schema, 'dashboard_gaps')), (end, start)).fetchall()

    def pages(self, start, end, limit):
        self.db.execute("SET LOCAL statement_timeout='60s'")
        rows = self.db.execute(sql.SQL('''
            WITH counts AS (SELECT page_id,count(*) AS n FROM {} WHERE event_time>=%s
                            AND event_time<%s GROUP BY page_id),
            totals AS (SELECT coalesce(sum(n),0)::bigint AS observed,
                              coalesce(sum(n) FILTER (WHERE page_id>0),0)::bigint AS indexed,
                              count(*) FILTER (WHERE page_id<=0) AS invalid FROM counts)
            SELECT observed,indexed,invalid,page_id,n FROM totals LEFT JOIN counts ON page_id>0
            ORDER BY n DESC,page_id LIMIT %s
        ''').format(sql.Identifier(self.schema, 'dashboard_revisions')), (start, end, limit)).fetchall()
        observed, indexed, invalid = rows[0][:3]
        if invalid:
            raise ValueError('invalid page metadata')
        return observed, indexed, [(page_id, count) for _, _, _, page_id, count in rows if page_id is not None]


@contextmanager
def open_dashboard_snapshot(db, schema, wiki):
    """Read state and query results from one committed generation."""
    with db.transaction():
        db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        db.execute("SET LOCAL statement_timeout='5s'")
        row = db.execute(sql.SQL('''
            SELECT scope_start,tx,generation,query_end,imported_at,as_of FROM {} WHERE wiki=%s
        ''').format(sql.Identifier(schema, 'dashboard_state')), (wiki,)).fetchone()
        if row is None:
            raise ValueError('continuity state is unavailable or fenced')
        scope, tx, generation, fence, imported_at, as_of = row
        if (not math.isfinite(scope) or not math.isfinite(tx) or not scope <= tx <= as_of.timestamp()
                or generation < 1 or fence is not None and not math.isfinite(fence)):
            raise ValueError('invalid continuity state')
        fresh = imported_at is not None and 0 <= (as_of - imported_at).total_seconds() <= 120
        yield DashboardSnapshot(db, schema, scope, tx, generation, as_of, fence, fresh)
