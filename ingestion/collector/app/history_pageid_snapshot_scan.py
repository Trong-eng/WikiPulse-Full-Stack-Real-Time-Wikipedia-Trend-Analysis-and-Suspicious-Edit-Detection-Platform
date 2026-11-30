"""Bounded read-only candidate scan over an independently captured snapshot.

The snapshot and its parent must be privately controlled and immutable for the
whole scan. This produces candidates only; it never changes canonical or T_x.
"""
import hashlib
import sqlite3
from pathlib import Path

from ingestion.collector.app.history_continuity import APPLICATION_ID
from ingestion.collector.app.history_eks_snapshot import validate_capture_receipt


class ScanError(ValueError):
    """Snapshot or scan cannot be verified safely."""


def _id(value):
    return type(value) is int and 0 < value < 2**63


class SnapshotScan:
    def __init__(self, path, *, wiki, receipt, receipt_sha256, snapshot_sha256):
        self.path = Path(path).absolute()
        self.wiki = wiki
        self.db = None
        try:
            if any(part.is_symlink() for part in (self.path, *self.path.parents)):
                raise ScanError("symlink path")
            self._no_sidecars()
            validate_capture_receipt(receipt, expected_sha256=receipt_sha256,
                                     expected_wiki=wiki, expected_snapshot_sha256=snapshot_sha256)
            before = self._fingerprint()
            if before[2] != receipt["snapshot_bytes"]:
                raise ScanError("snapshot size mismatch")
            with self.path.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            if digest != snapshot_sha256 or before != self._fingerprint():
                raise ScanError("snapshot hash or identity mismatch")
            self.snapshot_sha256 = snapshot_sha256
            self.receipt_sha256 = receipt_sha256
            self._no_sidecars()
            self.fingerprint = before
            self.db = sqlite3.connect(self.path.as_uri() + "?mode=ro&immutable=1", uri=True, timeout=3)
            self.db.execute("PRAGMA query_only=ON")
            if (self.db.execute("PRAGMA application_id").fetchone() != (APPLICATION_ID,)
                    or self.db.execute("PRAGMA user_version").fetchone() != (2,)
                    or self.db.execute("SELECT wiki,scope_start,tx,generation FROM state").fetchall()
                    != [(wiki, receipt["scope_start"], receipt["tx"], receipt["generation"])]
                    or self.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone()[0] != receipt["fence_count"]
                    or self.db.execute("SELECT count(*) FROM conflicts").fetchone()[0] != receipt["conflict_count"]):
                raise ScanError("snapshot state mismatch")
            # The primary key is (wiki, revision_id); checking its boundaries
            # catches other wiki keys and IDs excluded by the initial cursor.
            first = self.db.execute("SELECT wiki,revision_id FROM revisions ORDER BY wiki,revision_id LIMIT 1").fetchone()
            last = self.db.execute("SELECT wiki,revision_id FROM revisions ORDER BY wiki DESC,revision_id DESC LIMIT 1").fetchone()
            if any(row is not None and (row[0] != wiki or not _id(row[1])) for row in (first, last)):
                raise ScanError("invalid revision boundaries")
            self._unchanged()
        except (OSError, sqlite3.Error, ValueError, TypeError) as exc:
            self.close()
            raise ScanError("invalid snapshot") from exc

    def _fingerprint(self):
        stat = self.path.stat()
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns

    def _no_sidecars(self):
        if any(Path(str(self.path) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
            raise ScanError("snapshot sidecar present")

    def _unchanged(self):
        self._no_sidecars()
        if self._fingerprint() != self.fingerprint:
            raise ScanError("snapshot changed")

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def batch(self, *, after=0, limit=1000):
        if type(after) is not int or not 0 <= after < 2**63 or type(limit) is not int or not 1 <= limit <= 1000:
            raise ScanError("invalid bounds")
        self._unchanged()
        rows = self.db.execute("SELECT revision_id,page_id FROM revisions WHERE wiki=? AND revision_id>? "
                               "ORDER BY revision_id LIMIT ?", (self.wiki, after, limit)).fetchall()
        self._unchanged()
        if any(not _id(rid) or (page is not None and not _id(page)) for rid, page in rows):
            raise ScanError("invalid revision or page ID")
        missing = [rid for rid, page in rows if page is None]
        return {"scanned": len(rows), "missing": len(missing), "ids": missing,
                "after": rows[-1][0] if rows else after, "end": len(rows) < limit,
                "coverage_proven": False}
