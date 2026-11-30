"""Pure raw Kafka batch classifier; never a source proof or writer.

Callers supply all records for a single half-open offset range. A contiguous
list is only a local shape check: caller-supplied payloads/offsets do not prove
broker origin, retention, complete fetch, or safe cutover.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import math
import re


MAX_RECORDS = 1000
MAX_RECORD_BYTES = 1024 * 1024
MAX_BATCH_BYTES = 16 * 1024 * 1024
MAX_OFFSET = 2**63 - 1


class BatchClassificationError(ValueError):
    """Generic failure; payloads and user identifiers are never included."""


@dataclass(frozen=True)
class ClassifiedRevision:
    offset: int
    wiki: str
    revision_id: int
    event_time: datetime
    page_id: int | None
    event_type: str


@dataclass(frozen=True)
class ClassifiedBatch:
    wiki: str
    start_offset: int
    end_offset: int
    records_seen: int
    ignored_count: int
    revisions: tuple[ClassifiedRevision, ...]
    record_proof: bool = field(default=False, init=False)
    cutover_allowed: bool = field(default=False, init=False)


def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _constant(_value):
    raise ValueError("nonfinite JSON number")


def _float(value):
    result = float(value)
    if not math.isfinite(result):
        raise ValueError("nonfinite JSON number")
    return result


def _live_version(value):
    return isinstance(value, str) and value.startswith("live-") and bool(value[5:].strip())


def _classify_record(payload, wiki, offset):
    event = json.loads(payload.decode("utf-8"), object_pairs_hook=_object,
                       parse_constant=_constant, parse_float=_float)
    if not isinstance(event, dict):
        raise ValueError("event must be an object")
    meta = event.get("meta")
    version = event.get("collector_version")
    if isinstance(meta, dict) and meta.get("domain") == "canary":
        if (meta.get("stream") == "mediawiki.recentchange"
                and event.get("$schema") == "/mediawiki/recentchange/1.0.1"
                and _live_version(version)
                and {"wiki", "type", "revision"}.isdisjoint(event)):
            return None
        raise ValueError("invalid canary envelope")
    event_wiki, event_type = event.get("wiki"), event.get("type")
    if (not isinstance(event_wiki, str) or not re.fullmatch(r"[a-z][a-z0-9_]{1,63}", event_wiki)
            or not isinstance(event_type, str) or not event_type.strip()):
        raise ValueError("event identity missing")
    if not _live_version(version):
        raise ValueError("event is not LIVE")
    seconds = event.get("timestamp")
    if type(seconds) is not int or seconds <= 0:
        raise ValueError("invalid event timestamp")
    event_time = datetime.fromtimestamp(seconds, tz=timezone.utc)
    if event_type not in {"edit", "new"}:
        # This is a conservative prototype allowlist, not a claim that these
        # are all Wikimedia types. The checked project fixture has log and
        # categorize; unknown types must not silently advance a batch.
        if event_type not in {"log", "categorize"}:
            raise ValueError("unknown event type")
        return None
    revision = event.get("revision")
    revision_id = revision.get("new") if isinstance(revision, dict) else None
    if type(revision_id) is not int or not 0 < revision_id < 2**63:
        raise ValueError("invalid revision")
    page = event.get("page_id")
    if type(page) is int and page >= 2**63:
        raise ValueError("page ID exceeds storage bounds")
    if type(page) is not int or page <= 0:
        page = None
    # Validate edit/new on every wiki before deciding this wiki can ignore it.
    if event_wiki != wiki:
        return None
    return ClassifiedRevision(offset, wiki, revision_id, event_time, page, event_type)


def classify_batch(wiki, start_offset, end_offset, records):
    """Classify bounded bytes while strictly checking [start_offset, end_offset)."""
    try:
        if (type(wiki) is not str or wiki not in {"enwiki", "viwiki"}
                or type(start_offset) is not int or type(end_offset) is not int
                or not 0 <= start_offset <= end_offset <= MAX_OFFSET
                or end_offset - start_offset > MAX_RECORDS
                or type(records) not in (list, tuple)
                or len(records) != end_offset - start_offset):
            raise ValueError("invalid batch envelope")
        captured = []
        size = 0
        for index, record in enumerate(records):
            if (type(record) not in (tuple, list) or len(record) != 2
                    or type(record[0]) is not int or record[0] != start_offset + index
                    or type(record[1]) is not bytes or len(record[1]) > MAX_RECORD_BYTES):
                raise ValueError("invalid batch record")
            size += len(record[1])
            if size > MAX_BATCH_BYTES:
                raise ValueError("batch exceeds byte limit")
            captured.append((record[0], record[1]))
        if len(captured) != end_offset - start_offset:
            raise ValueError("batch changed during capture")
        revisions = []
        for offset, payload in captured:
            revision = _classify_record(payload, wiki, offset)
            if revision is not None:
                revisions.append(revision)
        return ClassifiedBatch(wiki, start_offset, end_offset, len(captured),
                               len(captured) - len(revisions), tuple(revisions))
    except (TypeError, ValueError, AttributeError, OverflowError, OSError, RecursionError):
        pass
    # Raise after leaving the exception handler so the returned error does not
    # retain JSONDecodeError/UnicodeDecodeError context containing raw payload.
    raise BatchClassificationError("invalid raw Kafka batch; classification refused")
