"""Isolated prototype: resolve revision IDs without mutating canonical data.

Results are observations, not permission to change the canonical store or T_x.
The caller must control the HTTP session and the queue path.
"""
import hashlib
import json
import os
import re
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

import requests

from ingestion.collector.app.history_bridge import (
    BridgeError,
    _iso,
    _lock_writer,
    acquire_api_lock,
    defer_api,
    retry_delay,
    utc_now,
)

APPLICATION_ID = 1464877148


class LookupError(ValueError):
    """The input, source, or queue could not be safely verified."""


def _id(value):
    return type(value) is int and 0 < value < 2**63


class LookupQueue:
    """One wiki and one writer per queue; no canonical database access."""

    def __init__(self, path, wiki, api_lock_dir, session, *, clock=utc_now):
        if wiki not in {"enwiki", "viwiki"}:
            raise LookupError("unsupported wiki")
        self.path = Path(path)
        self.wiki, self.session, self.clock = wiki, session, clock
        self.api_lock = Path(api_lock_dir) / ".wikipulse-wikimedia-api"
        self.db = self.lock = None
        try:
            self.lock = _lock_writer(self.path)
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                fresh = False
            else:
                os.close(fd)
                fresh = True
            self.db = sqlite3.connect(self.path, timeout=10)
            if fresh:
                self.db.executescript(f"""
                    PRAGMA application_id={APPLICATION_ID};
                    PRAGMA user_version=1;
                    CREATE TABLE metadata (wiki TEXT PRIMARY KEY);
                    CREATE TABLE revisions (revision_id INTEGER PRIMARY KEY, page_id INTEGER,
                        status TEXT NOT NULL CHECK(status IN ('pending','resolved')),
                        attempts INTEGER NOT NULL DEFAULT 0);
                    CREATE INDEX revisions_pending ON revisions(status,attempts,revision_id);
                """)
                self.db.execute("INSERT INTO metadata VALUES (?)", (wiki,))
                self.db.commit()
            if (self.db.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
                    or self.db.execute("PRAGMA user_version").fetchone()[0] != 1
                    or self.db.execute("SELECT wiki FROM metadata").fetchall() != [(wiki,)]):
                raise LookupError("queue identity mismatch")
            # A linked legacy checkpoint cannot authenticate its receipt pin.
            # Validate it before creating any auxiliary tables in that database.
            self._snapshot_identity()
            with self.db:
                self.db.execute("CREATE TABLE IF NOT EXISTS lookup_receipts (digest TEXT PRIMARY KEY, payload TEXT NOT NULL)")
                self.db.execute("CREATE TABLE IF NOT EXISTS lookup_proofs (revision_id INTEGER PRIMARY KEY, "
                                "page_id INTEGER NOT NULL, digest TEXT NOT NULL)")
                if ([row[1] for row in self.db.execute('PRAGMA table_info(lookup_receipts)')] != ['digest', 'payload']
                        or [row[1] for row in self.db.execute('PRAGMA table_info(lookup_proofs)')]
                        != ['revision_id', 'page_id', 'digest']):
                    raise LookupError('invalid lookup receipt schema')
        except (OSError, sqlite3.Error, BridgeError, LookupError) as exc:
            self.close()
            raise LookupError("queue unavailable or invalid") from exc

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db = None
        if self.lock is not None:
            self.lock.close()
            self.lock = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def add(self, revision_ids):
        if self._snapshot_linked():
            raise LookupError("snapshot-linked queue is restricted")
        with self.db:
            self._add_rows(revision_ids)

    def _snapshot_linked(self):
        return bool(self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                    "AND name='snapshot_scan_checkpoint'").fetchone())

    def _snapshot_identity(self):
        if not self._snapshot_linked():
            return None
        columns = [row[1] for row in self.db.execute('PRAGMA table_info(snapshot_scan_checkpoint)')]
        if columns != ['id', 'wiki', 'snapshot_sha256', 'snapshot_receipt_sha256',
                       'cursor', 'scanned', 'missing', 'complete']:
            raise LookupError('invalid snapshot checkpoint schema')
        row = self.db.execute('SELECT wiki,snapshot_sha256,snapshot_receipt_sha256 '
                              'FROM snapshot_scan_checkpoint WHERE id=1').fetchone()
        if (not row or row[0] != self.wiki
                or not all(isinstance(value, str) and re.fullmatch(r'[0-9a-f]{64}', value)
                           for value in row[1:])):
            raise LookupError('snapshot identity mismatch')
        return row[1:]

    def _add_rows(self, revision_ids):
        if (not isinstance(revision_ids, (list, tuple)) or len(revision_ids) > 1000
                or any(not _id(rid) for rid in revision_ids)):
            raise LookupError("invalid revision IDs")
        self.db.executemany("INSERT OR IGNORE INTO revisions(revision_id,page_id,status) VALUES (?,NULL,'pending')",
                            ((rid,) for rid in revision_ids))

    def results(self, *, after=0, limit=500):
        if type(after) is not int or not 0 <= after < 2**63 or type(limit) is not int or not 1 <= limit <= 500:
            raise LookupError("invalid result range")
        return self.db.execute("SELECT revision_id,page_id,status FROM revisions WHERE revision_id>? "
                               "ORDER BY revision_id LIMIT ?", (after, limit)).fetchall()

    def checked_results(self, *, after=0, limit=500):
        """Check saved batch integrity, not origin authenticity or canonical eligibility."""
        snapshot_identity = self._snapshot_identity()
        rows = self.results(after=after, limit=limit)
        checked = []
        for rid, page, status in rows:
            if status == 'pending':
                checked.append((rid, None, 'pending'))
                continue
            proof = self.db.execute('SELECT page_id,digest FROM lookup_proofs WHERE revision_id=?', (rid,)).fetchone()
            if proof is None:
                checked.append((rid, None, 'no_receipt'))
                continue
            proof_page, digest = proof
            receipt = self.db.execute('SELECT payload FROM lookup_receipts WHERE digest=?', (digest,)).fetchone()
            if (not receipt or not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest)
                    or not _id(page) or proof_page != page):
                raise LookupError('lookup receipt mismatch')
            try:
                payload = json.loads(receipt[0])
                canonical = json.dumps(payload, sort_keys=True, separators=(',', ':'), ensure_ascii=True)
                requested = payload['requested']
                resolved = payload['resolved']
                if (receipt[0] != canonical or hashlib.sha256(b'WikiPulse lookup receipt v1\0' + canonical.encode('ascii')).hexdigest() != digest
                        or set(payload) != {'format', 'wiki', 'source', 'snapshot_sha256', 'snapshot_receipt_sha256',
                                           'observed_at', 'requested', 'resolved'}
                        or type(payload['format']) is not int or payload['format'] != 1 or payload['wiki'] != self.wiki
                        or payload['source'] != 'mediawiki-revisions'
                        or not isinstance(requested, list) or not 1 <= len(requested) <= 50
                        or any(not _id(item) for item in requested) or len(set(requested)) != len(requested)
                        or not isinstance(resolved, list) or any(not isinstance(pair, list) or len(pair) != 2
                            or not _id(pair[0]) or not _id(pair[1]) or pair[0] not in requested for pair in resolved)
                        or len({pair[0] for pair in resolved}) != len(resolved)
                        or rid not in requested or [rid, page] not in resolved):
                    raise ValueError('receipt mismatch')
                _iso(datetime.fromisoformat(payload['observed_at'].replace('Z', '+00:00')))
                pinned = (payload['snapshot_sha256'], payload['snapshot_receipt_sha256'])
                if pinned != (None, None) and not all(isinstance(value, str) and re.fullmatch(r'[0-9a-f]{64}', value)
                                                       for value in pinned):
                    raise ValueError('invalid snapshot identity')
                if snapshot_identity is not None:
                    if snapshot_identity != pinned:
                        raise ValueError('snapshot identity mismatch')
                elif pinned != (None, None):
                    raise ValueError('unexpected snapshot identity')
            except (ValueError, TypeError, KeyError, AttributeError, UnicodeError):
                raise LookupError('lookup receipt mismatch') from None
            checked.append((rid, page, 'integrity_checked'))
        return checked

    def step(self, *, limit=50):
        # Snapshot scans have no released trust/provenance gate yet, even after
        # the scan completes; never fetch a linked queue through this prototype.
        if self._snapshot_linked():
            raise LookupError("snapshot-linked queue is restricted")
        if type(limit) is not int or not 1 <= limit <= 50:
            raise LookupError("invalid batch size")
        ids = [r[0] for r in self.db.execute(
            "SELECT revision_id FROM revisions WHERE status='pending' ORDER BY attempts,revision_id LIMIT ?", (limit,))]
        if not ids:
            return "empty"
        result = self._request(ids)
        if result is None:
            return "retry"
        with self.db:
            self._apply_results(ids, result)
        return "complete" if len(result) == len(ids) else "partial"

    def _request(self, ids):
        """Perform one bounded request under the shared API lock/cooldown."""
        now = self.clock()
        try:
            lock = acquire_api_lock(self.api_lock, now=now)
        except BridgeError:
            return None
        with lock:
            delay = 12
            response = None
            try:
                response = self.session.get(
                    f"https://{self.wiki[:-4]}.wikipedia.org/w/api.php",
                    params={"action": "query", "prop": "revisions", "rvprop": "ids", "format": "json",
                            "formatversion": 2, "revids": "|".join(map(str, ids)), "maxlag": 5},
                    timeout=30, allow_redirects=False,
                    headers={"User-Agent": "WikiPulse/0.1 (https://github.com/Trong-eng/"
                             "WikiPulse-Full-Stack-Real-Time-Wikipedia-Trend-Analysis-and-Suspicious-Edit-Detection-Platform)"})
                response.raise_for_status()
                if getattr(response, "status_code", 200) != 200:
                    raise LookupError("source response status invalid")
                result = self._parse(response.json(), ids)
            except (requests.RequestException, ValueError, TypeError, KeyError) as exc:
                delay = max(12, retry_delay(exc))
                if response is not None:
                    header = getattr(response, "headers", {}).get("Retry-After")
                    if header:
                        delay = max(delay, retry_delay(BridgeError("retry", header)))
                raise LookupError("source unavailable or invalid; batch unchanged") from None
            finally:
                defer_api(lock, self.clock() + timedelta(seconds=delay))
        return result

    def _apply_results(self, ids, result, *, snapshot_sha256=None, snapshot_receipt_sha256=None):
        if (not isinstance(ids, list) or not 1 <= len(ids) <= 50 or any(not _id(rid) for rid in ids)
                or len(set(ids)) != len(ids) or not isinstance(result, dict)
                or any(not _id(rid) or rid not in ids or not _id(page) for rid, page in result.items())):
            raise LookupError('invalid lookup batch')
        pinned = (snapshot_sha256, snapshot_receipt_sha256)
        if pinned != (None, None) and not all(isinstance(value, str) and re.fullmatch(r'[0-9a-f]{64}', value)
                                               for value in pinned):
            raise LookupError('invalid snapshot identity')
        snapshot_identity = self._snapshot_identity()
        if snapshot_identity is not None:
            if snapshot_identity != pinned:
                raise LookupError('snapshot identity mismatch')
        elif pinned != (None, None):
            raise LookupError('unexpected snapshot identity')
        if result:
            payload = {'format': 1, 'wiki': self.wiki, 'source': 'mediawiki-revisions',
                       'snapshot_sha256': snapshot_sha256, 'snapshot_receipt_sha256': snapshot_receipt_sha256,
                       'observed_at': _iso(self.clock()), 'requested': list(ids),
                       'resolved': [[rid, result[rid]] for rid in sorted(result)]}
            encoded = json.dumps(payload, sort_keys=True, separators=(',', ':'), ensure_ascii=True)
            digest = hashlib.sha256(b'WikiPulse lookup receipt v1\0' + encoded.encode('ascii')).hexdigest()
            self.db.execute('INSERT OR IGNORE INTO lookup_receipts VALUES (?,?)', (digest, encoded))
            saved = self.db.execute('SELECT payload FROM lookup_receipts WHERE digest=?', (digest,)).fetchone()
            if saved != (encoded,):
                raise LookupError('lookup receipt collision')
            self.db.executemany('INSERT INTO lookup_proofs VALUES (?,?,?)',
                                ((rid, page, digest) for rid, page in result.items()))
        self.db.executemany("UPDATE revisions SET page_id=?,status=? WHERE revision_id=? AND status='pending'",
                            ((page_id, "resolved", rid) for rid, page_id in result.items()))
        self.db.executemany("UPDATE revisions SET attempts=MIN(attempts+1,1000000000) "
                            "WHERE revision_id=? AND status='pending'", ((rid,) for rid in ids if rid not in result))

    @staticmethod
    def _parse(payload, ids):
        if (not isinstance(payload, dict) or "error" in payload or "warnings" in payload
                or "continue" in payload or not (payload.get("batchcomplete") is True
                    or type(payload.get("batchcomplete")) is str and payload["batchcomplete"] == "")):
            raise LookupError("invalid source response")
        query = payload.get("query")
        if not isinstance(query, dict) or not isinstance(query.get("pages"), list):
            raise LookupError("invalid source response")
        expected, found = set(ids), {}
        expected_strings = {str(rid) for rid in expected}
        bad = query.get("badrevids", {})
        if (not isinstance(bad, dict) or any(
                not isinstance(key, str) or key not in expected_strings
                or not isinstance(value, dict)
                or ('revid' in value and (not _id(value['revid']) or str(value['revid']) != key))
                for key, value in bad.items())):
            raise LookupError("invalid bad revision IDs")
        for page in query["pages"]:
            if not isinstance(page, dict) or not _id(page.get("pageid")) or not isinstance(page.get("revisions"), list):
                raise LookupError("invalid page")
            for revision in page["revisions"]:
                rid = revision.get("revid") if isinstance(revision, dict) else None
                if not _id(rid) or rid not in expected or rid in found:
                    raise LookupError("unexpected revision")
                found[rid] = page["pageid"]
        if any(str(rid) in bad for rid in found):
            raise LookupError("conflicting revision IDs")
        return found
