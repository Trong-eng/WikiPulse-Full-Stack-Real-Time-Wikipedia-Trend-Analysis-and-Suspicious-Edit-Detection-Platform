"""Find time bounds for an observed SSE interruption from the durable ledger."""

import json
from datetime import datetime, timedelta


def exact_resume(previous, first):
    """Only an explicit, adjacent offset in the same single source can prove resume."""
    def position(value):
        items = json.loads(value, object_pairs_hook=tuple)
        if (not isinstance(items, list) or len(items) != 1
                or type(items[0]) is not tuple or len(items[0]) != 3):
            raise ValueError('ambiguous SSE cursor')
        item = dict(items[0])
        if (set(item) != {'topic', 'partition', 'offset'}
                or not isinstance(item['topic'], str) or not item['topic']
                or any(type(item[key]) is not int or not 0 <= item[key] < 2**63
                       for key in ('partition', 'offset'))):
            raise ValueError('SSE cursor has no exact position')
        return item['topic'], item['partition'], item['offset']

    try:
        topic, partition, offset = position(previous)
        return position(first) == (topic, partition, offset + 1)
    except (TypeError, ValueError, RecursionError):
        return False


def recovery_gaps(db, observations, since):
    """Keep old observations and add a bounded uncertain tail to new interruptions."""
    activation = datetime.fromisoformat(since) if isinstance(since, str) else since
    if activation.utcoffset() != timedelta(0):
        raise ValueError('gap recovery activation must be UTC')
    has_resumes = db.execute("SELECT 1 FROM sqlite_master WHERE name='sse_resume_proofs'").fetchone()
    intervals, connected, pending = [], None, None
    for kind, stamp in observations:
        if kind == 'sse_connected':
            if pending is not None:
                gap, previous = pending
                if stamp <= gap['start']:
                    raise ValueError('invalid reconnect time')
                intervals.append(({**gap, 'end': stamp}, previous))
                pending = None
            connected = stamp
        elif (kind in {'sse_eof', 'sse_transport_error', 'collector_stopped'}
              or kind == 'restart' and connected is not None and stamp >= activation):
            if connected is not None:
                ack = None
                if stamp >= activation:
                    ack = _ack_at_disconnect(db, max(connected, activation), stamp)
                gap = {'cause': 'collector_stopped' if kind == 'restart' else kind,
                       'start': datetime.fromisoformat(ack[1]) if ack else stamp}
                pending = gap, ack
                connected = None
        elif kind in {'start', 'restart', 'sse_reader_error', 'kafka_publish_failed', 'collector_error'}:
            connected = None

    gaps = []
    for gap, previous in intervals:
        if previous and previous[2] and has_resumes:
            rows = db.execute('''SELECT a.marker_at,a.vector FROM sse_resume_proofs r
                JOIN ack_prefix a ON a.epoch=r.epoch AND a.marker=r.marker
                WHERE r.previous_hash=? AND a.epoch<>? AND a.marker_at>=? ORDER BY a.rowid LIMIT 1''',
                              (previous[2], previous[0], gap['end'].isoformat())).fetchone()
            if rows:
                resume_at = datetime.fromisoformat(rows[0])
                following = next((at for kind, at in observations if at > gap['end']
                                  and kind != 'sse_connect_error'), None)
                if resume_at >= gap['end'] and (following is None or resume_at < following):
                    vector = json.loads(previous[3])
                    for partition, offset in json.loads(rows[1]).items():
                        vector[partition] = max(offset, vector.get(partition, 0))
                    gap['resume_vector'] = vector
        gaps.append(gap)
    return gaps, pending[0] if pending else None


def _ack_at_disconnect(db, connected, disconnected):
    # Follow the timestamp index backwards. A rowid-only sort can spill to
    # disk on a read-only worker when the connection has a large ACK prefix.
    rows = db.execute('''SELECT epoch,marker_at,cursor_hash,vector,recorded_at FROM ack_prefix
        WHERE marker_at>=? AND marker_at<? ORDER BY marker_at DESC,rowid DESC''',
                      (connected.strftime('%Y-%m-%dT%H:%M:%S'),
                       (disconnected + timedelta(seconds=1)).strftime('%Y-%m-%dT%H:%M:%S')))
    return next((row for row in rows if connected <= datetime.fromisoformat(row[1])
                 <= datetime.fromisoformat(row[4]) <= disconnected), None)
