"""Verify the interval between a closed SSE ACK and its actual disconnect."""

import json
import time
from datetime import datetime, timezone

from ingestion.collector.app.checkpoint import CheckpointError
from ingestion.collector.app.history_continuity_kafka import KafkaContinuityError, parse_revision
from ingestion.collector.app.history_live_observations import _identity, read_observed_gaps

ORIGINS = ('codfw.mediawiki.recentchange', 'eqiad.mediawiki.recentchange')
LOOKAROUND = 15 * 60
SETTLE_SECONDS = 120
MAX_RECORDS = 150_000


class SourceTailError(ValueError):
    """Use a fixed status without logging a record or a broker credential."""


class SourceTailRecords:
    def __init__(self, wiki):
        self.wiki = wiki
        self.positions = {origin: {} for origin in ORIGINS}

    def add(self, payload):
        try:
            event = json.loads(payload)
            meta = event['meta']
            origin, offset = meta['topic'], meta['offset']
            stamp = datetime.fromisoformat(meta['dt'].replace('Z', '+00:00'))
            if (origin not in self.positions or type(meta['partition']) is not int or meta['partition'] != 0
                    or type(offset) is not int or offset < 0 or stamp.utcoffset() != timezone.utc.utcoffset(None)):
                raise SourceTailError('tail_source_layout')
            revision = None
            if event.get('wiki') == self.wiki and event.get('type') in ('edit', 'new'):
                row = parse_revision(payload, self.wiki)
                revision = (row['revision_id'], int(row['event_time'].timestamp()), event['type'], row['page_id'])
        except SourceTailError:
            raise
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError, KafkaContinuityError):
            raise SourceTailError('tail_invalid_event') from None
        self.add_position(origin, offset, stamp.timestamp(), revision)

    def add_position(self, origin, offset, stamp, revision):
        item = (stamp, revision)
        if self.positions[origin].setdefault(offset, item) != item:
            raise SourceTailError('tail_conflicting_source_offset')

    def prove(self, start, end, *, allow_eqiad_tail=False):
        anchors, revisions = {}, {}
        for name, records in self.positions.items():
            left = max((offset for offset, (at, _) in records.items() if at < start), default=-1)
            right = min((offset for offset, (at, _) in records.items() if at >= end), default=-1)
            missing_right = allow_eqiad_tail and name == ORIGINS[1] and right == -1
            if left < 0 or (not missing_right and right <= left):
                return None
            limit = max(records) if missing_right else right
            covered = 0
            for offset, (at, revision) in records.items():
                if left <= offset <= limit:
                    covered += 1
                if start <= at < end:
                    if not left < offset <= limit or offset == right:
                        return None
                    if revision and revisions.setdefault(revision[0], revision) != revision:
                        raise SourceTailError('tail_conflicting_revision')
            if covered != limit - left + 1:
                return None
            anchors[name] = [left, None if missing_right else right]
        keys = ('revision_id', 'event_time', 'event_type', 'page_id')
        return anchors, [dict(zip(keys, revisions[rid], strict=True)) for rid in sorted(revisions)]


class KafkaTailReader:
    def __init__(self, broker, wiki, identity, probe, resolve_invalid=None):
        self.broker, self.wiki, self.identity, self.probe = broker, wiki, identity, probe
        self.resolve_invalid = resolve_invalid
        self.snapshot = None

    def verify(self, start, end, now, terminal, checkpoints):
        from confluent_kafka import Consumer, KafkaException, TopicPartition

        try:
            if self.probe() != self.identity:
                return 'tail_source_identity'
            if self.snapshot is not None:
                left, right, deadline, records = self.snapshot
                if (deadline >= end + SETTLE_SECONDS
                        and all(left[p] <= terminal[p] <= right[p] <= checkpoints[p] for p in checkpoints)):
                    result = records.prove(start, end, allow_eqiad_tail=True)
                    if result is not None:
                        return self.result(right, result)
            upper_time = min(end + LOOKAROUND, now - SETTLE_SECONDS)
            if upper_time < end:
                return 'tail_waiting_settle'
            topic = self.identity[3]
            consumer = Consumer({'bootstrap.servers': self.broker, 'group.id': 'wikipulse-repair-tail-readonly',
                                 'enable.auto.commit': False, 'enable.auto.offset.store': False,
                                 'auto.offset.reset': 'error'})
            try:
                watermarks = {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=4)
                              for p in checkpoints}
                lower = consumer.offsets_for_times(
                    [TopicPartition(topic, p, int((start-LOOKAROUND)*1000)) for p in checkpoints], timeout=5)
                upper = consumer.offsets_for_times(
                    [TopicPartition(topic, p, int(upper_time*1000)) for p in checkpoints], timeout=5)
                left = {tp.partition: tp.offset for tp in lower if tp.error is None}
                right = {tp.partition: watermarks[tp.partition][1] if tp.offset == -1 else tp.offset
                         for tp in upper if tp.error is None}
                if left.keys() != checkpoints.keys() or right.keys() != checkpoints.keys():
                    return 'tail_broker_unavailable'
                if any(not watermarks[p][0] <= left[p] <= terminal[p] <= right[p] <= watermarks[p][1]
                       for p in checkpoints):
                    return 'tail_outside_retention'
                if any(checkpoints[p] < right[p] for p in checkpoints):
                    return 'tail_waiting_kafka'
                if sum(right[p] - left[p] for p in checkpoints) > MAX_RECORDS:
                    return 'tail_scan_limit'
                records = SourceTailRecords(self.wiki)
                positions = left.copy()
                consumer.assign([TopicPartition(topic, p, left[p]) for p in checkpoints if left[p] < right[p]])
                deadline = time.monotonic() + 30
                while positions != right:
                    if time.monotonic() >= deadline:
                        return 'tail_broker_timeout'
                    for message in consumer.consume(num_messages=2000, timeout=1):
                        if message.error():
                            return 'tail_broker_unavailable'
                        part, offset = message.partition(), message.offset()
                        if offset >= right[part]:
                            continue
                        if positions[part] != offset:
                            return 'tail_missing_kafka_offset'
                        payload = message.value()
                        try:
                            records.add(payload)
                        except SourceTailError as error:
                            if str(error) != 'tail_invalid_event' or self.resolve_invalid is None:
                                raise
                            resolved = self.resolve_invalid(part, offset, payload)
                            if resolved is None:
                                raise
                            source, revision = resolved
                            records.add_position(source['topic'], source['offset'],
                                                 datetime.fromisoformat(source['time']).timestamp(), revision)
                        positions[part] += 1
                        if positions[part] == right[part]:
                            consumer.pause([TopicPartition(topic, part)])
            finally:
                consumer.close()
            if self.probe() != self.identity:
                return 'tail_source_identity'
            self.snapshot = (left, right, upper_time, records)
            result = records.prove(start, end, allow_eqiad_tail=True)
            return self.result(right, result) if result is not None else 'tail_unproven_source_offsets'
        except SourceTailError as error:
            return str(error)
        except (KafkaException, ValueError, OSError, TimeoutError):
            return 'tail_broker_unavailable'

    @staticmethod
    def result(right, result):
        anchors, revisions = result
        return {'end_offsets': {str(p): offset for p, offset in right.items()},
                'anchors': anchors, 'revisions': revisions}


class SourceTailVerifier:
    def __init__(self, db, wiki, ledger, source, reader):
        self.db, self.wiki, self.ledger, self.source, self.reader = db, wiki, ledger, source, reader
        self.retry = {}

    def __call__(self, wiki, frontier):
        if wiki != self.wiki:
            return 'tail_source_identity'
        rows = self.db.execute('''SELECT e.epoch,e.recorded_at,e.vector,c.identity,
             extract(epoch FROM clock_timestamp())::double precision
             FROM policy2_collector_ack_epochs e JOIN policy2_collector_source c USING(wiki)
             WHERE e.wiki=%s AND e.closed AND e.marker_at=to_timestamp(%s) LIMIT 2''',
                               (wiki, frontier)).fetchall()
        if not rows:
            return None
        if len(rows) != 1:
            return 'tail_ambiguous_ack'
        epoch, recorded, vector, identity, now = rows[0]
        previous = self.retry.get(frontier)
        if previous and now < previous[0]:
            return previous[1]
        result = self._verify(frontier, epoch, recorded.timestamp(), vector, identity, now)
        self.retry = {frontier: (now + 20, result)} if isinstance(result, str) else {}
        return result

    def _verify(self, frontier, epoch, recorded, vector, identity, now):
        try:
            if identity != _identity(**self.source):
                return 'tail_source_identity'
            observed = read_observed_gaps(self.ledger, **self.source)['gaps']
        except CheckpointError:
            return 'tail_ledger_unavailable'
        for gap in observed:
            disconnect = datetime.fromisoformat(gap['start']).timestamp()
            reconnect = datetime.fromisoformat(gap['end']).timestamp() if gap['end'] is not None else None
            if reconnect is not None and reconnect <= frontier:
                continue
            if disconnect <= frontier:
                return None
            break
        else:
            return 'tail_waiting_sse_reconnect'
        if reconnect is None:
            return 'tail_waiting_sse_reconnect'
        if recorded > disconnect or disconnect - frontier > 300:
            return 'tail_ack_boundary_mismatch'
        matches = self.db.execute('''SELECT start_time FROM policy2_observed_gaps WHERE wiki=%s
            AND start_time IN (%s,%s) AND end_time=%s AND cause=%s LIMIT 2''',
                                  (self.wiki, frontier, disconnect, reconnect, gap['cause'])).fetchall()
        if len(matches) != 1:
            return 'tail_waiting_observed_gap'
        checkpoints = dict(self.db.execute('SELECT partition,next_offset FROM policy2_kafka_checkpoints WHERE wiki=%s',
                                          (self.wiki,)))
        if (type(vector) is not dict or not checkpoints or vector.keys() != {str(p) for p in checkpoints}
                or any(type(o) is not int or o < 0 for o in vector.values())):
            return 'tail_ack_partition_mismatch'
        terminal = {int(p): offset for p, offset in vector.items()}
        result = self.reader.verify(frontier, disconnect, now, terminal, checkpoints)
        if isinstance(result, str):
            return result
        evidence = {**result, 'epoch': epoch, 'ack': vector, 'source': identity, 'stream': self.reader.identity}
        return disconnect, reconnect, matches[0][0], gap['cause'], evidence
