"""Import a verified closed collector epoch needed at the PostgreSQL frontier."""

from datetime import datetime, timezone

from psycopg.types.json import Jsonb

from ingestion.collector.app.checkpoint import CheckpointError
from ingestion.collector.app.history_live_observations import (
    read_historical_ack_snapshot,
    validate_ack_transition,
)

CONTEXT = '''SELECT s.tx,src.identity,k.instance_id,k.cluster_id,k.topic_id,k.topic_name,a.connected_at
    FROM state s JOIN policy2_collector_source src USING(wiki)
    JOIN policy2_kafka_streams k USING(wiki) JOIN policy2_collector_ack a USING(wiki)
    WHERE s.wiki=%s AND a.status='observed' AND a.connected_at>to_timestamp(s.tx)'''
EPOCH = '''SELECT connected_at,ack_id,marker,marker_at,recorded_at,vector,closed
    FROM policy2_collector_ack_epochs WHERE wiki=%s AND epoch=%s'''
ACK_FIELDS = ('connected_at', 'ack_id', 'marker', 'marker_at', 'recorded_at', 'vector', 'closed')


def import_historical_ack_at_frontier(db, wiki, path, *, gap_end=None, **source):
    """Persist closed evidence without moving T_x or updating the current ACK."""
    context = db.execute(CONTEXT, (wiki,)).fetchone()
    if not context:
        return 'historical_ack_not_needed'
    tx, identity, _, _, _, topic, active_at = context
    if gap_end is not None and not db.execute('''SELECT 1 FROM policy2_observed_gaps
        WHERE wiki=%s AND start_time<=%s AND end_time=%s AND end_time>%s''',
                                            (wiki, tx, gap_end, tx)).fetchone():
        return 'historical_ack_retry'
    frontier = datetime.fromtimestamp(tx if gap_end is None else gap_end, timezone.utc)
    existing = db.execute('''SELECT epoch FROM policy2_collector_ack_epochs
        WHERE wiki=%s AND closed AND connected_at<=%s AND marker_at>%s AND recorded_at<%s
        LIMIT 2''', (wiki, frontier, frontier, active_at)).fetchall()
    if existing:
        return 'historical_ack_ready' if len(existing) == 1 else 'historical_ack_conflict'
    if gap_end is not None and active_at == frontier:
        return 'historical_ack_not_needed'
    try:
        evidence = read_historical_ack_snapshot(path, after=frontier.isoformat(), **source)
    except CheckpointError:
        return 'historical_ack_unavailable'
    if not evidence:
        return 'historical_ack_missing'

    start, marker_at, recorded, end = (
        datetime.fromisoformat(evidence[name].replace('Z', '+00:00'))
        for name in ('connected_at', 'marker_at', 'recorded_at', 'disconnect_at')
    )
    if not (identity == evidence['identity'] and topic == source['topic']
            and start <= frontier < marker_at <= recorded < end <= active_at
            and (gap_end is None or start == frontier)):
        return 'historical_ack_conflict'

    vector = {str(part): offset for part, offset in evidence['offsets'].items()}
    ack = (start, evidence['ack_id'], evidence['marker'], marker_at, recorded, vector, True)
    with db.transaction():
        if db.execute(CONTEXT + ' FOR UPDATE OF s', (wiki,)).fetchone() != context:
            return 'historical_ack_retry'
        partitions = {str(part) for part, in db.execute(
            'SELECT partition FROM policy2_kafka_checkpoints WHERE wiki=%s', (wiki,),
        )}
        if partitions != vector.keys():
            return 'historical_ack_conflict'
        epoch = evidence['epoch']
        prior = db.execute(EPOCH + ' FOR UPDATE', (wiki, epoch)).fetchone()
        if prior == ack:
            return 'historical_ack_ready'
        if prior is not None:
            old = dict(zip(ACK_FIELDS, prior, strict=True))
            current = dict(zip(ACK_FIELDS, ack, strict=True))
            try:
                # A prior snapshot from the same epoch can be extended by the
                # terminal ledger entry once both are proved to share one chain.
                if old['closed'] and old['ack_id'] == current['ack_id']:
                    return 'historical_ack_conflict'
                validate_ack_transition({**old, 'closed': False}, current)
            except ValueError:
                return 'historical_ack_conflict'
        db.execute('''INSERT INTO policy2_collector_ack_epochs
            (wiki,epoch,connected_at,ack_id,marker,marker_at,recorded_at,vector,closed)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,true)
            ON CONFLICT(wiki,epoch) DO UPDATE SET ack_id=excluded.ack_id,marker=excluded.marker,
                marker_at=excluded.marker_at,recorded_at=excluded.recorded_at,vector=excluded.vector,closed=true''',
                   (wiki, epoch, start, evidence['ack_id'], evidence['marker'], marker_at, recorded, Jsonb(vector)))
    return 'historical_ack_imported'

