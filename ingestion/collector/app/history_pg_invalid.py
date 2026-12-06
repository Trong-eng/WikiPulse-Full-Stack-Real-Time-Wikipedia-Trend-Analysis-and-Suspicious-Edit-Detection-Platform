"""Quarantine undecodable Kafka values and resolve their continuity impact."""

import hashlib
import json
import re
import time
import unicodedata
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

from psycopg import sql
from psycopg.types.json import Jsonb

from ingestion.collector.app.history_pg_source import SourcePageError, _unique

WIKIS = {'viwiki': 'vi.wikipedia.org', 'enwiki': 'en.wikipedia.org'}
ORIGINS = {'codfw.mediawiki.recentchange', 'eqiad.mediawiki.recentchange'}


def title_hash(title):
    normalized = unicodedata.normalize('NFC', title.replace('_', ' '))
    return hashlib.sha256(normalized.encode('utf-8')).hexdigest()


def _json_prefix(text):
    """Keep only complete top-level fields followed by a JSON delimiter."""
    decoder = json.JSONDecoder(object_pairs_hook=_unique)
    remaining = text.lstrip()
    fields = {}
    if not remaining.startswith('{'):
        return fields
    remaining = remaining[1:].lstrip()
    while remaining:
        try:
            key, length = decoder.raw_decode(remaining)
            rest = remaining[length:].lstrip()
            if not isinstance(key, str) or not rest.startswith(':'):
                break
            if key in fields:
                return {}
            rest = rest[1:].lstrip()
            value, length = decoder.raw_decode(rest)
            remaining = rest[length:].lstrip()
            if remaining[:1] not in {',', '}'}:
                break
            fields[key] = value
            if remaining[0] == '}':
                break
            remaining = remaining[1:].lstrip()
        except ValueError:
            break
    return fields


def invalid_record_evidence(payload, error):
    raw = payload if isinstance(payload, bytes) else payload.encode('utf-8')
    evidence = {'sha256': hashlib.sha256(raw).hexdigest(), 'size': len(raw),
                'error': 'invalid_utf8' if isinstance(error, UnicodeDecodeError) else 'invalid_json',
                'position': error.start if isinstance(error, UnicodeDecodeError) else error.pos}
    try:
        frame = _json_prefix(raw.decode('utf-8'))
        meta = frame['meta']
        domain = meta['domain']
        uri = urlsplit(meta['uri'])
        stamp = datetime.fromisoformat(meta['dt'].replace('Z', '+00:00'))
        if (frame['$schema'] not in {'/mediawiki/recentchange/1.0.0', '/mediawiki/recentchange/1.0.1'}
                or not re.fullmatch(r'[a-z0-9.-]{1,100}', domain)
                or uri.scheme != 'https' or uri.netloc != domain or uri.hostname != domain
                or meta['stream'] != 'mediawiki.recentchange' or meta['topic'] not in ORIGINS
                or type(meta['partition']) is not int or meta['partition'] != 0
                or type(meta['offset']) is not int or not 0 <= meta['offset'] < 2**63
                or stamp.utcoffset() != timedelta(0)):
            return evidence
        evidence['source'] = {'domain': domain, 'time': stamp.isoformat(), 'topic': meta['topic'],
                              'offset': meta['offset']}
        if (frame.get('type') in {'edit', 'new'} and type(frame.get('id')) is int
                and 0 < frame['id'] < 2**63 and type(frame.get('namespace')) is int
                and isinstance(frame.get('title'), str)):
            evidence['change'] = {'rcid': frame['id'], 'kind': frame['type'], 'namespace': frame['namespace'],
                                  'title_hash': title_hash(frame['title'])}
    except (AttributeError, KeyError, TypeError, ValueError, UnicodeError, OverflowError):
        pass
    return evidence


def install_invalid_records(db, worker=None):
    schema, = db.execute('SELECT current_schema()').fetchone()
    table = sql.Identifier(schema, 'policy2_invalid_kafka_records')
    guard = sql.Identifier(schema, 'policy2_invalid_record_guard')
    db.execute('''CREATE TABLE IF NOT EXISTS policy2_invalid_kafka_records (
       wiki text NOT NULL REFERENCES state(wiki), topic_id text NOT NULL,
       partition integer NOT NULL, kafka_offset bigint NOT NULL, evidence jsonb NOT NULL,
       status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','outside_scope','recovered')),
       result jsonb, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
       PRIMARY KEY(wiki,topic_id,partition,kafka_offset),
       CHECK((status='pending')=(result IS NULL))
    )''')
    db.execute("""CREATE INDEX IF NOT EXISTS policy2_invalid_kafka_pending
                  ON policy2_invalid_kafka_records(wiki,recorded_at) WHERE status='pending'""")
    body = sql.SQL('''BEGIN
      IF OLD.tx IS DISTINCT FROM NEW.tx AND EXISTS(
          SELECT 1 FROM {} WHERE wiki=NEW.wiki AND status='pending'
      ) THEN RAISE EXCEPTION 'unresolved invalid Kafka record' USING ERRCODE='23514'; END IF;
      RETURN NEW;
    END''').format(table).as_string(db)
    db.execute(sql.SQL('''CREATE OR REPLACE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql
        SECURITY DEFINER SET search_path=pg_catalog AS {}''').format(guard, sql.Literal(body)))
    db.execute(sql.SQL('REVOKE ALL ON FUNCTION {}() FROM PUBLIC').format(guard))
    db.execute(sql.SQL('''CREATE OR REPLACE TRIGGER policy2_invalid_record_guard BEFORE UPDATE OF tx ON {}
        FOR EACH ROW EXECUTE FUNCTION {}()''').format(sql.Identifier(schema, 'state'), guard))
    if worker:
        db.execute(sql.SQL('GRANT SELECT,INSERT,UPDATE(status,result) ON {} TO {}')
                   .format(table, sql.Identifier(worker)))


def quarantine_record(db, wiki, topic_id, partition, offset, evidence):
    key = (wiki, topic_id, partition, offset)
    db.execute('''INSERT INTO policy2_invalid_kafka_records(wiki,topic_id,partition,kafka_offset,evidence)
                  VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING''', (*key, Jsonb(evidence)))
    found, = db.execute('''SELECT evidence FROM policy2_invalid_kafka_records
                        WHERE (wiki,topic_id,partition,kafka_offset)=(%s,%s,%s,%s)''', key).fetchone()
    if found != evidence:
        raise ValueError('invalid Kafka record evidence changed')


def resolved_invalid(db, wiki, topic_id, partition, offset, payload):
    raw = payload if isinstance(payload, bytes) else payload.encode('utf-8')
    record = db.execute('''SELECT evidence,result FROM policy2_invalid_kafka_records
          WHERE (wiki,topic_id,partition,kafka_offset)=(%s,%s,%s,%s) AND status<>'pending' ''',
                        (wiki, topic_id, partition, offset)).fetchone()
    if record is None:
        return None
    evidence, result = record
    source = evidence.get('source')
    if not source or evidence['sha256'] != hashlib.sha256(raw).hexdigest():
        return None
    row = result['revision']
    return source, tuple(row) if row is not None else None


def _source_wiki(domain):
    for wiki, host in WIKIS.items():
        if domain == host:
            return wiki
    if re.fullmatch(r'[a-z0-9-]+\.(?:wikipedia|wiktionary|wikiquote|wikisource|wikibooks|wikinews|wikiversity|wikivoyage)\.org',
                    domain):
        return 'outside_scope'
    return None


class InvalidRecordRepair:
    def __init__(self, db, wiki):
        self.db, self.wiki = db, wiki
        self.retry_at = 0

    def tick(self, client):
        db, wiki = self.db, self.wiki
        item = db.execute('''SELECT topic_id,partition,kafka_offset,evidence
          FROM policy2_invalid_kafka_records WHERE wiki=%s AND status='pending'
          ORDER BY recorded_at,partition,kafka_offset LIMIT 1''', (wiki,)).fetchone()
        if item is None:
            return None
        if time.monotonic() < self.retry_at:
            return 'invalid_record_waiting'
        topic_id, partition, offset, evidence = item
        source, change = evidence.get('source'), evidence.get('change')
        source_wiki = _source_wiki(source['domain']) if source else None
        if not source_wiki or not change:
            self.retry_at = time.monotonic()+60
            return 'invalid_record_missing_identity'
        center = datetime.fromisoformat(source['time']).astimezone(timezone.utc).replace(microsecond=0)
        start, end = center-timedelta(seconds=120), center+timedelta(seconds=121)
        try:
            matches = {name: self._matches(client, name, start, end, change) for name in WIKIS}
        except SourcePageError as error:
            self.retry_at = time.monotonic()+max(60, error.retry_after or 0)
            return 'invalid_record_source_error'
        rows = matches.get(source_wiki)
        if (rows is not None and len(rows) != 1) or any(found for name, found in matches.items()
                                                       if name != source_wiki):
            self.retry_at = time.monotonic()+60
            return 'invalid_record_unconfirmed'
        row = rows[0] if source_wiki == wiki else None
        status = 'recovered' if row else 'outside_scope'
        result = {'source_wiki': source_wiki, 'start': start.isoformat(), 'end': end.isoformat(),
                  'matches': {name: len(found) for name, found in matches.items()}, 'revision': row}
        with db.transaction():
            scope, tx = db.execute('SELECT scope_start,tx FROM state WHERE wiki=%s FOR UPDATE',
                                   (wiki,)).fetchone()
            key = (wiki, topic_id, partition, offset)
            if db.execute('''SELECT evidence,status FROM policy2_invalid_kafka_records
                     WHERE (wiki,topic_id,partition,kafka_offset)=(%s,%s,%s,%s) FOR UPDATE''',
                          key).fetchone() != (evidence, 'pending'):
                return 'invalid_record_retry'
            done = db.execute('''SELECT 1 FROM policy2_kafka_streams s JOIN policy2_kafka_checkpoints c USING(wiki)
                                 WHERE s.wiki=%s AND s.topic_id=%s AND c.partition=%s AND c.next_offset>%s''',
                              key).fetchone()
            if not done or row and row[1] < scope:
                self.retry_at = time.monotonic()+60
                return 'invalid_record_unconfirmed'
            if row:
                try:
                    with db.transaction():
                        self._merge(row, tx)
                except ValueError:
                    self.retry_at = time.monotonic()+60
                    return 'invalid_record_conflict'
            db.execute('''UPDATE policy2_invalid_kafka_records SET status=%s,result=%s
                          WHERE (wiki,topic_id,partition,kafka_offset)=(%s,%s,%s,%s)''',
                       (status, Jsonb(result), *key))
        return 'invalid_record_resolved'

    def _merge(self, row, tx):
        from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator
        from ingestion.collector.app.history_pg_retained_gap import merge_recentchanges_rows

        revision, stamp, kind, page = row
        known = self.db.execute('SELECT page_id FROM revisions WHERE wiki=%s AND revision_id=%s',
                                (self.wiki, revision)).fetchone()
        merge_recentchanges_rows(self.db, self.wiki, {revision: (stamp, kind, page)})
        # Exact source identity and the matching RecentChanges row jointly prove this Kafka revision.
        self.db.execute('UPDATE revisions SET sources=sources|4 WHERE wiki=%s AND revision_id=%s',
                        (self.wiki, revision))
        if stamp < tx and (known is None or known[0] is None and page is not None):
            self.db.execute('INSERT INTO corrections VALUES(%s,%s,%s) ON CONFLICT DO NOTHING',
                            (self.wiki, revision, stamp))
            MonotonicCoordinator(self.db).record_pre_frontier_issue(
                self.wiki, stamp, kind='late_revision', revision_id=revision, source='recentchanges')
        self.db.execute('UPDATE state SET generation=generation+1 WHERE wiki=%s', (self.wiki,))

    @staticmethod
    def _matches(client, wiki, start, end, change):
        cursor, seen, matches = None, set(), []
        for _ in range(12):
            page = client.fetch_invalid_record(wiki, start, end, cursor, change)
            matches.extend(page['matches'])
            cursor = page['cursor']
            if page['missing'] or page['complete'] != (cursor is None) or cursor in seen:
                raise SourcePageError('incomplete invalid record reconciliation')
            if cursor is None:
                return matches
            seen.add(cursor)
        raise SourcePageError('invalid record reconciliation page limit')
