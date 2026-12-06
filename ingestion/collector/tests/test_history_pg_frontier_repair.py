"""Exercise the same start-at-T_x repair on both Ohio schemas."""

import os
from datetime import datetime, timedelta, timezone

import pytest
from psycopg import sql
from psycopg.types.json import Jsonb

from ingestion.collector.app.history_pg_frontier_repair import FrontierRepair, install_frontier_repair
from ingestion.collector.app.history_pg_retained_gap import configure_retained_gap
from ingestion.collector.app.history_pg_serving import open_dashboard_snapshot
from ingestion.collector.app.history_pg_source import SourcePageError
from ingestion.collector.tests.test_history_pg_shadow_advance import context  # noqa: F401

pytestmark = pytest.mark.skipif(not os.environ.get('WIKIPULSE_TEST_PG_DSN'), reason='isolated PostgreSQL required')


@pytest.fixture(params=['viwiki', 'enwiki'])
def history_wiki(request):
    return request.param


@pytest.mark.parametrize('retained', [True, False])
def test_unknown_or_retained_interval_never_queries_recentchanges(context, history_wiki, retained):
    db, _, start, role = context
    wiki = history_wiki
    if retained:
        db.execute('INSERT INTO reconciliation_fences VALUES(%s,%s,%s,%s,NULL)',
                   (wiki, start, start-86400, start))
        configure_retained_gap(db, live_start=start+20, wiki=wiki)
    install_frontier_repair(db, wiki, role)

    class Source:
        def fetch_with_page_ids(self, *args):
            pytest.fail('unproven interval called RecentChanges')

    worker = FrontierRepair(db, wiki, Source())
    worker.tick()
    assert db.execute('SELECT 1 FROM policy2_frontier_rc_job').fetchone() is None
    if retained:
        assert db.execute('SELECT tx FROM state').fetchone() == (start,)


def pin_gap_ack(db, wiki, time, offset=10):
    db.execute('''INSERT INTO policy2_collector_ack_epochs
       VALUES(%s,%s,to_timestamp(%s),2,%s,to_timestamp(%s),to_timestamp(%s),%s,true)''',
               (wiki, 'b'*32, time, 'c'*32, time+1, time+2, Jsonb({'0': offset})))


@pytest.mark.parametrize('domain,expected', [('id.wikiquote.org', 'outside_scope'),
                                             ('en.wikipedia.org', 'recovered')])
def test_invalid_json_advances_checkpoint_and_waits_for_repair(context, history_wiki, domain, expected):
    import json

    from ingestion.collector.app.history_live_observations import _identity
    from ingestion.collector.app.history_pg_invalid import InvalidRecordRepair, install_invalid_records, resolved_invalid
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore
    from ingestion.collector.tests.test_history_pg_shadow_advance import KAFKA, SOURCE
    from ingestion.collector.tests.test_history_pg_policy2_kafka import event

    db, _, start, role = context
    wiki = history_wiki
    install_frontier_repair(db, wiki, role)
    install_invalid_records(db)
    meta_time = datetime.fromtimestamp(start+1, timezone.utc).isoformat()
    meta = {'domain': domain, 'uri': f'https://{domain}/fixture',
            'dt': meta_time, 'topic': 'codfw.mediawiki.recentchange', 'partition': 0, 'offset': 12,
            'stream': 'mediawiki.recentchange'}
    prefix = {'$schema': '/mediawiki/recentchange/1.0.1', 'meta': meta, 'type': 'new',
              'id': 33, 'namespace': 0, 'title': 'Fixture page'}
    broken = (json.dumps(prefix)[:-1]+', "comment": "unterminated').encode()
    batch = [(10, event(wiki, 90, int(start)+2)), (11, broken), (12, event(wiki, 91, int(start)+3))]
    worker = Policy2KafkaStore(db, wiki, KAFKA, quarantine_invalid=True)

    db.execute('ALTER TABLE policy2_invalid_kafka_records ADD CONSTRAINT reject_fixture CHECK (false)')
    with pytest.raises(Exception, match='reject_fixture'):
        worker.apply_records(0, batch, low=0, high=13)
    assert worker.checkpoints() == {0: 10}
    assert not db.execute('SELECT 1 FROM revisions').fetchone()
    db.execute('ALTER TABLE policy2_invalid_kafka_records DROP CONSTRAINT reject_fixture')
    worker.apply_records(0, batch, low=0, high=13)
    assert worker.checkpoints() == {0: 13}
    assert db.execute('SELECT revision_id FROM revisions ORDER BY revision_id').fetchall() == [(90,), (91,)]
    assert db.execute('SELECT count(*) FROM policy2_invalid_kafka_records').fetchone() == (1,)
    assert db.execute('SELECT status FROM policy2_invalid_kafka_records').fetchone() == ('pending',)
    assert resolved_invalid(db, wiki, KAFKA[2], 0, 11, broken) is None
    args = (wiki, _identity(**SOURCE), *KAFKA)
    db.execute("UPDATE policy2_collector_ack SET vector='{\"0\":13}'")
    db.execute("UPDATE policy2_collector_ack_epochs SET vector='{\"0\":13}'")
    with pytest.raises(Exception, match='unresolved invalid Kafka record'):
        db.execute('SELECT * FROM policy2_frontier_live_advance(%s,%s,%s,%s,%s,%s)', args)
    assert db.execute('SELECT tx FROM state').fetchone() == (start,)

    calls = []

    class Source:
        def fetch_invalid_record(self, selected, left, right, cursor, fingerprint):
            assert left.timestamp() <= int(start)+1 < right.timestamp()
            calls.append(selected)
            if len(calls) == 2:
                raise SourcePageError('retry')
            matches = [(93, int(start)+1, 'new', 7)] if selected == 'enwiki' and domain == 'en.wikipedia.org' else []
            if cursor is None:
                return {'complete': False, 'cursor': 'next', 'missing': 0, 'matches': []}
            return {'complete': True, 'cursor': None, 'missing': 0, 'matches': matches}

    assert InvalidRecordRepair(db, wiki).tick(Source()) == 'invalid_record_source_error'
    assert db.execute('SELECT status FROM policy2_invalid_kafka_records').fetchone() == ('pending',)
    assert InvalidRecordRepair(db, wiki).tick(Source()) == 'invalid_record_resolved'
    assert calls == ['viwiki', 'viwiki', 'viwiki', 'viwiki', 'enwiki', 'enwiki']
    actual = 'recovered' if wiki == 'enwiki' and expected == 'recovered' else 'outside_scope'
    assert db.execute('SELECT status FROM policy2_invalid_kafka_records').fetchone() == (actual,)
    source, resolved = resolved_invalid(db, wiki, KAFKA[2], 0, 11, broken)
    assert source['offset'] == 12
    assert resolved == ((93, int(start)+1, 'new', 7) if actual == 'recovered' else None)
    assert resolved_invalid(db, wiki, KAFKA[2], 0, 11, broken+b'x') is None
    assert InvalidRecordRepair(db,wiki).tick(Source()) is None
    assert db.execute('SELECT tx FROM state').fetchone() == (start,)
    assert bool(db.execute('SELECT 1 FROM revisions WHERE revision_id=93').fetchone()) == (actual == 'recovered')


def test_restart_preserves_page_and_gap_until_atomic_commit(context, history_wiki):
    db, store, start, role = context
    wiki = history_wiki
    reader = role + '_reader'
    schema, = db.execute('SELECT current_schema()').fetchone()
    db.execute(sql.SQL('CREATE ROLE {}').format(sql.Identifier(reader)))
    stop = start + 22
    try:
        db.execute('INSERT INTO reconciliation_fences VALUES(%s,%s,%s,%s,NULL)',(wiki,start,start-86400,start))
        configure_retained_gap(db,live_start=stop,wiki=wiki)
        install_frontier_repair(db,wiki,role,reader=reader)
        store.record_observed_gap(wiki,start,stop,cause='sse_eof')
        pin_gap_ack(db,wiki,stop)
        event = int(start)+1
        db.execute('INSERT INTO revisions VALUES(%s,42,%s,7,4)',(wiki,event))
        db.execute('INSERT INTO minutes VALUES(%s,%s,1)',(wiki,event//60*60))
        stamp = datetime.fromtimestamp(start,timezone.utc)
        calls = []

        class Source:
            def fetch_with_page_ids(self, selected,left,right,cursor):
                calls.append((selected,left,cursor))
                assert right.timestamp() == stop
                if cursor is None:
                    return {'cursor':'resume','complete':False,'missing':0,'observations':[(42,event,'edit',7)]}
                if len(calls)==2:
                    raise SourcePageError('temporary source error')
                return {'cursor':None,'complete':True,'missing':0,'observations':[(42,event,'edit',7)]}

        def check_view(expected, fence):
            from psycopg import connect
            with connect(os.environ['WIKIPULSE_TEST_PG_DSN'],autocommit=True) as client:
                client.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(reader)))
                with open_dashboard_snapshot(client,schema,wiki) as view:
                    assert (view.tx,view.fence_end,view.count(start,stop))==(expected,fence,1)

        assert FrontierRepair(db,wiki,Source()).tick() == 'gap_page'
        assert FrontierRepair(db,wiki,Source()).tick() == 'cooldown'
        check_view(start,stop)
        db.execute("UPDATE policy2_frontier_rc_job SET next_request='-infinity'")
        assert FrontierRepair(db,wiki,Source()).tick() == 'source_error'
        assert db.execute('SELECT cursor,pages FROM policy2_frontier_rc_job').fetchone() == ('resume',1)
        check_view(start,stop)
        db.execute("UPDATE policy2_frontier_rc_job SET next_request='-infinity'")
        assert FrontierRepair(db,wiki,Source()).tick() == 'gap_committed'
        check_view(stop,None)
        assert calls == [(wiki,stamp,None),(wiki,stamp,'resume'),(wiki,stamp,'resume')]
        assert db.execute('SELECT sources FROM revisions').fetchone() == (6,)
        store.initialize()
        # An SSE observation can arrive after the same interval was verified by RecentChanges.
        store.record_observed_gap(wiki,start,stop,cause='sse_eof')
        assert not db.execute('SELECT 1 FROM policy2_issues').fetchone()
        check_view(stop,None)
    finally:
        db.execute(sql.SQL('DROP OWNED BY {}').format(sql.Identifier(reader)))
        db.execute(sql.SQL('DROP ROLE {}').format(sql.Identifier(reader)))


def test_live_commit_stops_at_next_minute_gap(context, history_wiki):
    db, _, start, role = context
    wiki = history_wiki
    install_frontier_repair(db,wiki,role)
    minute = int(start)//60*60
    db.execute('INSERT INTO revisions VALUES(%s,42,%s,7,4)',(wiki,start))
    db.execute('INSERT INTO minutes VALUES(%s,%s,1)',(wiki,minute))
    worker = FrontierRepair(db,wiki,None)
    assert worker.tick() == 'advanced'
    assert db.execute('SELECT tx FROM state').fetchone() == (minute+60,)
    status,job = worker._reserve()
    assert status == 'data_or_settling' and job is None

def test_import_closed_epoch_and_wait_for_all_three_kafka_partitions(context, history_wiki, tmp_path):
    import json
    from datetime import timedelta

    from ingestion.collector.app.history_live_observations import LiveObservations
    from ingestion.collector.app.history_pg_historical_ack import import_historical_ack_at_frontier
    from ingestion.collector.tests.test_history_pg_shadow_advance import SOURCE

    db, _, start, role = context
    wiki = history_wiki
    dt = datetime.fromtimestamp(start, timezone.utc)
    marker = dt + timedelta(seconds=2)
    path = tmp_path / 'closed.sqlite'
    for part in (1, 2):
        db.execute('INSERT INTO policy2_kafka_checkpoints(wiki,partition,next_offset) VALUES(%s,%s,%s)',
                   (wiki, part, 10))
    db.execute("UPDATE policy2_collector_ack SET connected_at=to_timestamp(%s), vector=%s WHERE wiki=%s",
               (start+20, Jsonb({'0': 10, '1': 10, '2': 12}), wiki))
    with LiveObservations(path, **SOURCE, ack_telemetry=True) as ledger:
        epoch = ledger.begin_epoch()
        with ledger.db:
            ledger.db.execute('DELETE FROM observations')
            ledger.db.executemany('INSERT INTO observations(kind,observed_at) VALUES(?,?)', [
                ('sse_connected',dt.isoformat()), ('sse_eof',(dt+timedelta(seconds=3)).isoformat()),
                ('sse_connected',(dt+timedelta(seconds=20)).isoformat()),
            ])
            ledger.db.execute('INSERT INTO ack_prefix VALUES(?,?,?,?,NULL,?)',
                              (epoch,'c'*32,marker.isoformat(),marker.isoformat(),
                               json.dumps({'0': 10, '1': 10, '2': 12})))
    assert import_historical_ack_at_frontier(db, wiki, path, **{**SOURCE, 'run_id': 'wrong'}) == 'historical_ack_unavailable'
    assert import_historical_ack_at_frontier(db, wiki, path, **SOURCE) == 'historical_ack_imported'
    assert import_historical_ack_at_frontier(db, wiki, path, **SOURCE) == 'historical_ack_ready'
    assert db.execute('SELECT count(*) FROM policy2_collector_ack_epochs WHERE closed').fetchone() == (1,)
    install_frontier_repair(db, wiki, role)
    worker = FrontierRepair(db, wiki, None)
    assert worker.tick() == 'backlog'
    assert db.execute('SELECT tx FROM state').fetchone() == (start,)
    db.execute('UPDATE policy2_kafka_checkpoints SET next_offset=12 WHERE wiki=%s AND partition=2',(wiki,))
    assert worker.tick() == 'advanced'
    assert db.execute('SELECT tx FROM state').fetchone() == (min(marker.timestamp(), int(start)//60*60+60),)


def test_source_tail_requires_pinned_checkpoint_and_exact_observed_gap_start(context, history_wiki):
    db, store, start, role = context
    wiki = history_wiki
    install_frontier_repair(db,wiki,role)
    end = start+0.2
    db.execute('''INSERT INTO policy2_collector_ack_epochs
       VALUES(%s,%s,to_timestamp(%s),2,%s,to_timestamp(%s),to_timestamp(%s),%s,true)''',
               (wiki,'b'*32,start-1,'c'*32,start,start,Jsonb({'0':10})))
    db.execute('''INSERT INTO policy2_frontier_source_windows
      SELECT s.wiki,s.tx,%s,c.identity,k.instance_id,k.cluster_id,k.topic_id,k.topic_name,%s,%s
      FROM state s JOIN policy2_collector_source c USING(wiki) JOIN policy2_kafka_streams k USING(wiki)''',
               (end,Jsonb({'0':11}),'a'*64))
    def advance():
        return db.execute('SELECT policy2_frontier_commit_source(%s)',(wiki,)).fetchone()[0]
    assert advance() == start
    store.record_observed_gap(wiki,end,end+1,cause='sse_eof')
    assert advance() == start
    db.execute('UPDATE policy2_kafka_checkpoints SET next_offset=11 WHERE wiki=%s',(wiki,))
    assert advance() == end
    assert advance() == end


@pytest.mark.parametrize('padded', [False, True])
def test_auto_tail_checks_canonical_atomically_then_repairs_only_the_actual_gap(context, history_wiki, padded):
    db, store, start, role = context
    wiki = history_wiki
    stop, reconnect = start + 1, start + 4
    observed_start = start if padded else stop
    install_frontier_repair(db, wiki, role)
    db.execute('''INSERT INTO policy2_collector_ack_epochs
       VALUES(%s,%s,to_timestamp(%s),2,%s,to_timestamp(%s),to_timestamp(%s),%s,true)''',
               (wiki, 'e'*32, start-2, 'a'*32, start, start, Jsonb({'0': 10})))
    store.record_observed_gap(wiki, observed_start, reconnect, cause='sse_eof')
    pin_gap_ack(db, wiki, reconnect)
    stamp = int(start)
    evidence = {
        'epoch': 'e'*32, 'ack': {'0': 10}, 'end_offsets': {'0': 11},
        'source': db.execute('SELECT identity FROM policy2_collector_source').fetchone()[0],
        'stream': db.execute('SELECT instance_id,cluster_id,topic_id,topic_name FROM policy2_kafka_streams').fetchone(),
        'anchors': {'codfw.mediawiki.recentchange': [10, 12], 'eqiad.mediawiki.recentchange': [20, 22]},
        'revisions': [{'revision_id': 42, 'event_time': stamp, 'event_type': 'edit', 'page_id': 7}],
    }
    calls = []

    class Source:
        def fetch_with_page_ids(self, selected, left, right, cursor):
            calls.append((selected, left.timestamp(), right.timestamp()))
            return {'cursor': None, 'complete': True, 'missing': 0, 'observations': []}

    def verify(wiki, frontier):
        if frontier != start:
            return None
        return stop, reconnect, observed_start, 'sse_eof', evidence

    worker = FrontierRepair(db, wiki, Source(), confirm_gap=lambda a,b: stop<=a<b<=reconnect, verify_tail=verify)
    assert worker.tick() == 'tail_waiting_kafka'
    db.execute('UPDATE policy2_kafka_checkpoints SET next_offset=11 WHERE wiki=%s', (wiki,))
    assert worker.tick() == 'tail_revision_mismatch'
    assert db.execute('SELECT tx FROM state').fetchone() == (start,)
    assert not calls
    db.execute('INSERT INTO revisions VALUES(%s,42,%s,7,4)', (wiki, stamp))
    db.execute('INSERT INTO policy2_kafka_types VALUES(%s,42,\'edit\')', (wiki,))
    assert worker.tick() == 'sse_source_tail_committed'
    assert db.execute('SELECT tx FROM state').fetchone() == (stop,)
    restarted = FrontierRepair(db, wiki, Source(), confirm_gap=lambda a,b: stop<=a<b<=reconnect, verify_tail=verify)
    assert restarted.tick() == 'gap_committed'
    assert calls == [(wiki, stop, reconnect)]
    assert db.execute('SELECT tx FROM state').fetchone() == (reconnect,)
    assert db.execute('SELECT count(*) FROM revisions').fetchone() == (1,)
    store.initialize()


def test_eqiad_repair_resumes_then_commits_tail_and_gap_separately(context, history_wiki):
    db, store, start, role = context
    wiki = history_wiki
    at = datetime.fromtimestamp(start, timezone.utc)
    stop = (at + timedelta(microseconds=1_019_773)).timestamp()
    reconnect = (at + timedelta(microseconds=2_305_723)).timestamp()
    install_frontier_repair(db, wiki, role)
    store.record_observed_gap(wiki, stop, reconnect, cause='sse_eof')
    pin_gap_ack(db, wiki, reconnect)
    evidence = {
        'epoch': 'e'*32, 'ack': {'0': 10}, 'end_offsets': {'0': 11},
        'source': db.execute('SELECT identity FROM policy2_collector_source').fetchone()[0],
        'stream': db.execute('SELECT instance_id,cluster_id,topic_id,topic_name FROM policy2_kafka_streams').fetchone(),
        'anchors': {'codfw.mediawiki.recentchange': [10, 12], 'eqiad.mediawiki.recentchange': [20, None]},
        'revisions': [],
    }
    event = int(start) + 1
    db.execute('INSERT INTO revisions VALUES(%s,42,%s,NULL,4)', (wiki, event))
    db.execute('INSERT INTO minutes VALUES(%s,%s,1)', (wiki, event//60*60))
    calls = []

    class Source:
        def fetch_with_page_ids(self, selected, left, right, cursor):
            bounds = selected, left.timestamp(), right.timestamp(), cursor
            calls.append(bounds)
            if bounds == (wiki, stop, reconnect, None):
                return {'cursor': None, 'complete': True, 'missing': 0, 'observations': []}
            assert bounds[:3] == (wiki, start, stop)
            if cursor is None:
                return {'cursor': 'resume', 'complete': False, 'missing': 0,
                        'observations': [(43, event, 'edit', 8), (42, event, 'edit', 7)]}
            if len(calls) == 2:
                raise SourcePageError('source retry', retry_after=75)
            return {'cursor': None, 'complete': True, 'missing': 0, 'observations': [(42, event, 'edit', 7)]}

    source = Source()
    def proof(selected, frontier):
        return (stop, reconnect, stop, 'sse_eof', evidence) if frontier == start else None

    def worker():
        return FrontierRepair(db, wiki, source, confirm_gap=lambda a,b: stop<=a<b<=reconnect, verify_tail=proof)

    assert worker().tick() == 'tail_boundary_changed'
    db.execute('''INSERT INTO policy2_collector_ack_epochs
       VALUES(%s,%s,to_timestamp(%s),2,%s,to_timestamp(%s),to_timestamp(%s),%s,true)''',
               (wiki, 'e'*32, start-2, 'a'*32, start, start, Jsonb({'0': 10})))
    assert worker().tick() == 'tail_waiting_kafka' and not calls
    db.execute('UPDATE policy2_kafka_checkpoints SET next_offset=11 WHERE wiki=%s', (wiki,))
    assert worker().tick() == 'tail_rc_page'
    assert db.execute('SELECT cursor,pages FROM policy2_frontier_tail_rc_job').fetchone() == ('resume', 1)
    assert db.execute('SELECT 1 FROM policy2_frontier_rc_job').fetchone() is None
    db.execute("UPDATE policy2_frontier_tail_rc_job SET next_request='-infinity'")
    assert worker().tick() == 'source_error'
    assert db.execute('SELECT tx FROM state').fetchone() == (start,)
    assert db.execute('SELECT sources,page_id FROM revisions').fetchone() == (4, None)
    db.execute("UPDATE policy2_frontier_tail_rc_job SET next_request='-infinity'")
    db.execute('UPDATE revisions SET page_id=9 WHERE revision_id=42')
    assert worker().tick() == 'fenced'
    assert db.execute('SELECT tx FROM state').fetchone() == (start,)
    assert db.execute('SELECT revision_id FROM revisions').fetchall() == [(42,)]
    assert db.execute('SELECT 1 FROM policy2_frontier_auto_tails').fetchone() is None
    db.execute('UPDATE revisions SET page_id=NULL WHERE revision_id=42')
    assert worker().tick() == 'sse_recentchanges_tail_committed'
    assert db.execute('SELECT tx FROM state').fetchone() == (stop,)
    assert db.execute("SELECT evidence->>'method' FROM policy2_frontier_auto_tails").fetchone() == ('recentchanges_eqiad_tail',)
    assert db.execute('SELECT sources,page_id FROM revisions ORDER BY revision_id').fetchall() == [(6, 7), (2, 8)]
    assert db.execute('SELECT count FROM minutes').fetchone() == (2,)
    assert worker().tick() == 'gap_committed'
    assert db.execute('SELECT tx FROM state').fetchone() == (reconnect,)
    assert db.execute('SELECT start_time,end_time FROM policy2_frontier_rc_windows').fetchone() == (stop, reconnect)
    assert calls == [(wiki, start, stop, None), (wiki, start, stop, 'resume'),
                     (wiki, start, stop, 'resume'), (wiki, stop, reconnect, None)]
    store.initialize()



def test_common_repair_crosses_codfw_hole_and_short_epoch_without_ack(context, history_wiki):
    db, store, start, role = context
    wiki = history_wiki
    gap, reconnect = start + 0.5, start + 1.7
    install_frontier_repair(db, wiki, role)
    store.record_observed_gap(wiki, gap, reconnect, cause='sse_transport_error')
    db.execute('UPDATE policy2_collector_ack SET connected_at=to_timestamp(%s) WHERE wiki=%s',
               (reconnect, wiki))
    calls = []

    class Source:
        def fetch_with_page_ids(self, selected, lower, upper, cursor):
            calls.append((selected, lower.timestamp(), upper.timestamp(), cursor))
            if len(calls) == 1:
                return {'cursor': 'next', 'complete': False, 'missing': 0, 'observations': []}
            if len(calls) == 2:
                raise SourcePageError('rate limited', retry_after=90)
            return {'cursor': None, 'complete': True, 'missing': 0, 'observations': []}

    def worker():
        return FrontierRepair(db, wiki, Source(), common_recentchanges=True)

    assert worker().tick() == 'frontier_rc_page'
    assert db.execute('SELECT tx FROM state').fetchone() == (start,)
    row = db.execute('SELECT start_time,end_time,cursor,blocker FROM policy2_frontier_rc_job').fetchone()
    assert row[0] == start and row[1] > reconnect and row[2] == 'next'
    assert calls == [(wiki, row[0], row[1], None)]
    db.execute("UPDATE policy2_frontier_rc_job SET next_request='-infinity'")
    assert worker().tick() == 'source_error'
    assert db.execute('SELECT tx FROM state').fetchone() == (start,)
    db.execute("UPDATE policy2_frontier_rc_job SET next_request='-infinity'")
    assert worker().tick() == 'frontier_rc_committed'
    assert db.execute('SELECT tx FROM state').fetchone() == (row[1],)
    assert calls[1:] == [(wiki, row[0], row[1], 'next')]*2
    assert db.execute('SELECT start_time,end_time FROM policy2_frontier_rc_windows').fetchone() == row[:2]
    assert db.execute('SELECT start_time,end_time FROM policy2_observed_gaps').fetchone() == (gap, reconnect)
    store.initialize()


def test_common_repair_uses_live_before_requesting_source(context, history_wiki):
    db, _, start, role = context
    install_frontier_repair(db, history_wiki, role)

    class Source:
        def fetch_with_page_ids(self, *args):
            pytest.fail('LIVE evidence should advance without RecentChanges')

    assert FrontierRepair(db, history_wiki, Source(), common_recentchanges=True).tick() == 'advanced'
    assert db.execute('SELECT tx FROM state').fetchone()[0] > start
    assert db.execute('SELECT 1 FROM policy2_frontier_rc_job').fetchone() is None


def test_common_repair_conflict_rolls_back_and_safe_kafka_enrichment_does_not_fence(context, history_wiki):
    from ingestion.collector.app.history_pg_kafka import Policy2KafkaStore
    from ingestion.collector.tests.test_history_pg_policy2_kafka import event
    from ingestion.collector.tests.test_history_pg_shadow_advance import KAFKA

    db, _, start, role = context
    wiki = history_wiki
    stamp = int(start) + 1
    kafka = Policy2KafkaStore(db, wiki, KAFKA)
    install_frontier_repair(db, wiki, role)
    db.execute('UPDATE policy2_collector_ack SET connected_at=to_timestamp(%s) WHERE wiki=%s', (start+1, wiki))
    kafka.apply_records(0, [(10, event(wiki, 41, stamp, page=99))], low=0, high=11)

    class Source:
        def fetch_with_page_ids(self, *args):
            return {'cursor': None, 'complete': True, 'missing': 0,
                    'observations': [(40, stamp, 'edit', None), (41, stamp, 'edit', 7)]}

    worker = FrontierRepair(db, wiki, Source(), common_recentchanges=True)
    assert worker.tick() == 'fenced'
    assert db.execute('SELECT tx FROM state').fetchone() == (start,)
    assert db.execute('SELECT revision_id,page_id,sources FROM revisions').fetchall() == [(41, 99, 4)]
    assert db.execute('SELECT count FROM minutes').fetchone() == (1,)
    assert db.execute('SELECT 1 FROM policy2_frontier_rc_windows').fetchone() is None
    assert db.execute('SELECT complete FROM policy2_frontier_rc_job').fetchone() == (True,)

    db.execute('UPDATE revisions SET page_id=NULL WHERE revision_id=41')
    assert worker.tick() == 'frontier_rc_committed'
    tx, = db.execute('SELECT tx FROM state').fetchone()
    assert tx > stamp
    kafka.apply_records(0, [(11, event(wiki, 40, stamp, page=8))], low=0, high=12)
    assert db.execute('SELECT revision_id,page_id,sources FROM revisions ORDER BY revision_id').fetchall() == [
        (40, 8, 6), (41, 7, 6)]
    assert db.execute('SELECT 1 FROM policy2_issues').fetchone() is None
    assert db.execute('SELECT count FROM minutes').fetchone() == (2,)

    kafka.apply_records(0, [(12, event(wiki, 42, stamp, page=8))], low=0, high=13)
    assert kafka.checkpoints() == {0: 13}
    assert db.execute('SELECT revision_id,kind FROM policy2_issues').fetchone() == (42, 'late_revision')
    assert db.execute('SELECT tx FROM state').fetchone() == (tx,)
    assert worker.tick() == 'fenced'


def test_common_migration_archives_pending_jobs_without_changing_tx(context, history_wiki):
    db, _, start, role = context
    wiki = history_wiki
    install_frontier_repair(db, wiki, role)
    db.execute("INSERT INTO policy2_frontier_rc_job(wiki,start_time,end_time,cursor) VALUES(%s,%s,%s,'old')",
               (wiki, start, start+1))
    db.execute('SELECT policy2_frontier_archive_jobs(%s,false)', (wiki,))
    assert db.execute('SELECT 1 FROM policy2_frontier_rc_job').fetchone() is None
    db.execute("INSERT INTO policy2_frontier_rc_job(wiki,start_time,end_time,blocker) VALUES(%s,%s,%s,'backlog')",
               (wiki, start, start+1))
    db.execute('SELECT policy2_frontier_archive_jobs(%s,true)', (wiki,))
    assert db.execute('SELECT 1 FROM policy2_frontier_rc_job').fetchone() is None
    assert db.execute("SELECT job_kind,payload->>'cursor' FROM policy2_frontier_rc_archive ORDER BY archived_at"
                      ).fetchall() == [('gap', 'old'), ('common', None)]
    assert db.execute('SELECT tx FROM state').fetchone() == (start,)
