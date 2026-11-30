"""Experimental logical identity for an opt-in bridge v2 SQLite snapshot.

This receipt is not evidence of Wikimedia provenance, coverage or permission to
publish. Verification is point-in-time: consumers must bind verification and
use to the same database snapshot; this module is not connected to any writer.
"""

import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import datetime
from pathlib import Path

from ingestion.collector.app.history_bridge import _iso, _utc

_COLUMNS = ['wiki', 'revision_id', 'event_time', 'event_type', 'page_id']
_FIELDS = {'receipt_version', 'wiki', 'start', 'end', 'rows', 'logical_sha256'}


def _timestamp(value):
    if not isinstance(value, str) or len(value) > 64:
        raise ValueError('invalid bridge timestamp')
    try:
        return _utc(datetime.fromisoformat(value.replace('Z', '+00:00')))
    except (ValueError, OverflowError):
        raise ValueError('invalid bridge timestamp') from None


def _add(digest, value):
    encoded = json.dumps(value, ensure_ascii=True, separators=(',', ':')).encode('ascii')
    digest.update(len(encoded).to_bytes(8, 'big'))
    digest.update(encoded)


def create_receipt(path):
    """Hash a complete, conflict-free v2 stage; output contains no raw rows."""
    path = Path(path).resolve()
    if not path.is_file():
        raise ValueError('bridge source unavailable')
    try:
        with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            columns = [r[1] for r in db.execute('PRAGMA table_info(revisions)')]
            if db.execute('PRAGMA user_version').fetchone()[0] != 2 or columns != _COLUMNS:
                raise ValueError('unsupported bridge schema')
            runs = db.execute('SELECT id,wiki,start,end,cursor,complete,missing FROM run LIMIT 2').fetchall()
            if len(runs) != 1:
                raise ValueError('invalid bridge identity')
            identity, wiki, start_text, end_text, cursor, complete, missing = runs[0]
            start, end = _timestamp(start_text), _timestamp(end_text)
            if (identity != 1 or wiki not in {'enwiki', 'viwiki'} or start >= end
                    or cursor is not None or type(complete) is not int or complete != 1
                    or type(missing) is not int or missing != 0):
                raise ValueError('incomplete bridge stage')
            if db.execute('SELECT 1 FROM bridge_conflict LIMIT 1').fetchone():
                raise ValueError('conflicted bridge stage')
            header = [2, wiki, _iso(start), _iso(end)]
            digest = hashlib.sha256(b'WikiPulse bridge receipt v2\0')
            _add(digest, header)
            previous, count = None, 0
            rows = db.execute('SELECT wiki,revision_id,event_time,event_type,page_id '
                              'FROM revisions ORDER BY wiki,revision_id')
            for row_wiki, revision, time_text, event_type, page in rows:
                timestamp = _timestamp(time_text)
                if (row_wiki != wiki or type(revision) is not int or not 0 < revision < 2**63
                        or (previous is not None and revision <= previous)
                        or not start <= timestamp < end or event_type not in {'edit', 'new'}
                        or (page is not None and (type(page) is not int or not 0 < page < 2**63))):
                    raise ValueError('invalid bridge row')
                _add(digest, [wiki, revision, _iso(timestamp), event_type, page])
                previous, count = revision, count + 1
            _add(digest, count)
            return {'receipt_version': 2, 'wiki': wiki, 'start': _iso(start), 'end': _iso(end),
                    'rows': count, 'logical_sha256': digest.hexdigest()}
    except sqlite3.Error:
        raise ValueError('invalid bridge database') from None


def verify_receipt(path, receipt):
    """Compare against a separately pinned receipt; never authorizes a cutover."""
    if (not isinstance(receipt, dict) or set(receipt) != _FIELDS
            or type(receipt['receipt_version']) is not int or receipt['receipt_version'] != 2
            or type(receipt['rows']) is not int or receipt['rows'] < 0):
        raise ValueError('invalid bridge receipt')
    if create_receipt(path) != receipt:
        raise ValueError('bridge receipt mismatch')
    return True
