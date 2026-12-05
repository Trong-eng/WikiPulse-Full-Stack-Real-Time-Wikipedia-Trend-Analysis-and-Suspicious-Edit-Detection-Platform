"""Bound ledger maintenance by the committed PostgreSQL state of both Ohio wikis."""

import logging
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from time import monotonic

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class RetentionBoundary:
    before: datetime
    offsets: dict[str, int]
    pinned: frozenset[int]


def combine_proofs(enwiki, viwiki, *, expected_identity):
    if not enwiki or not viwiki:
        return None
    start_en, source_en, kafka_en, offsets_en, pinned_en = enwiki
    start_vi, source_vi, kafka_vi, offsets_vi, pinned_vi = viwiki
    # Each wiki has its own worker instance ID for the same broker/topic.
    kafka_sources = (kafka_en, kafka_vi)
    if (source_en != expected_identity or source_vi != expected_identity
            or not all(isinstance(source, (list, tuple)) and len(source) == 4
                       and all(isinstance(part, str) and part for part in source) for source in kafka_sources)
            or kafka_en[1:] != kafka_vi[1:]
            or not all(isinstance(stamp, (int, float)) and math.isfinite(stamp) for stamp in (start_en, start_vi))
            or not isinstance(offsets_en, dict) or not isinstance(offsets_vi, dict)
            or not offsets_en or offsets_en.keys() != offsets_vi.keys()
            or not all(type(value) is int and value >= 0 for offsets in (offsets_en, offsets_vi)
                       for value in offsets.values())
            or not all(type(row_id) is int and row_id > 0 for row_id in (*pinned_en, *pinned_vi))):
        return None
    return RetentionBoundary(
        datetime.fromtimestamp(min(start_en, start_vi), timezone.utc),
        {part: min(offsets_en[part], offsets_vi[part]) for part in offsets_en},
        frozenset((*pinned_en, *pinned_vi)),
    )


def _read_proof(config, wiki):
    import psycopg
    from psycopg import sql

    selected = config[wiki]
    with psycopg.connect(selected['dsn'], connect_timeout=3,
                         options='-c default_transaction_read_only=on -c statement_timeout=2000') as db:
        return db.execute(sql.SQL('SELECT safe_before, source_identity, kafka_identity, offsets, pinned '
                                  'FROM {}.collector_ack_prune WHERE wiki=%s')
                          .format(sql.Identifier(selected['schema'])), (wiki,)).fetchone()


class AckRetention:
    """Run in the collector reporter thread, using the same SQLite writer."""

    def __init__(self, ledger, enwiki, viwiki):
        self.ledger = ledger
        self.enwiki = enwiki
        self.viwiki = viwiki
        self.after = 0
        self.next_run = 0

    def tick(self):
        now = monotonic()
        if now < self.next_run:
            return
        self.next_run = now + 60
        try:
            enwiki = _read_proof(self.enwiki, 'enwiki')
            viwiki = _read_proof(self.viwiki, 'viwiki')
            boundary = combine_proofs(enwiki, viwiki, expected_identity=self.ledger.identity)
            if boundary is None:
                LOGGER.info('ack_prune skipped=missing_or_incompatible_proof')
                return
            cursor, scanned, removed = self.ledger.prune_ack_prefix(boundary, after=self.after)
            self.after = cursor if scanned == 5000 else 0
            LOGGER.info('ack_prune scanned=%d removed=%d safe_before=%s',
                        scanned, removed, boundary.before.isoformat())
        except Exception as exc:
            # The optional cleanup never interrupts ingestion or logs connection values.
            LOGGER.warning('ack_prune skipped=%s', type(exc).__name__)
