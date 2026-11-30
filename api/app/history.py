"""Bounded, frozen history publications and a separate read-only recovery reader."""

import calendar
import json
import os
import re
import sqlite3
import tempfile
import time
import uuid
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import HTTPException

MAX_HISTORY_MONTHS = 24
MAX_PARQUET_BYTES = 32 * 1024 * 1024 * 1024
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_COUNTS_BYTES = 4 * 1024 * 1024
MAX_REVISION_ROWS = 180_000_000
MAX_OBSERVATION_ROWS = 360_000_000
MAX_DAILY_ROWS = 800
REGISTRY_BUDGET = 2.0
EVIDENCE_FIELDS = ("start_utc", "end_utc", "status", "source", "snapshot", "method",
                   "checked_at", "evidence_sha256")
JOB_FIELDS = ("id", "wiki", "start", "end", "kind", "coverage", "route", "status",
              "failures", "next_attempt", "checked_at", "error_code", "rows", "snapshot_id")
JOB_ENUMS = {
    "kind": {"candidate", "heartbeat", "checkpoint", "offset", "resume_rejected"},
    "coverage": {"unverified", "gap"},
    "route": {"kafka", "sse", "recentchanges", "snapshot"},
    "status": {"queued", "running", "retry", "waiting", "completed", "failed"},
    "error_code": {None, "collector_resume_required", "downstream_resume_required",
                   "snapshot_required", "interrupted", "api_busy", "source_error"},
}


def error(status, code, source="revision_batch"):
    messages = {"INVALID_QUERY": "Invalid history query or UTC bounds",
                "HISTORY_NOT_FOUND": "No publication selected for this wiki",
                "DEPENDENCY_UNAVAILABLE": "History source unavailable or invalid",
                "CAPACITY_EXCEEDED": "History demo capacity exceeded"}
    return HTTPException(status, {"code": code, "message": messages[code], "source": source})


def utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timezone required")
    return value.astimezone(timezone.utc)


def iso(value):
    return utc(value).isoformat().replace("+00:00", "Z")


def window(start, end, max_months=MAX_HISTORY_MONTHS):
    try:
        start, end = utc(start), utc(end)
        target_year = start.year + max_months // 12
        anniversary = start.replace(year=target_year, day=min(
            start.day, calendar.monthrange(target_year, start.month)[1]))
        if not start < end <= anniversary:
            raise ValueError("empty or excessive window")
        return start, end
    except (TypeError, ValueError, OverflowError):
        raise error(422, "INVALID_QUERY") from None


def bucket(stamp, period):
    stamp = stamp.replace(hour=0, minute=0, second=0, microsecond=0)
    if period == "week":
        return stamp - timedelta(days=stamp.weekday())
    return stamp.replace(day=1) if period == "month" else stamp


def next_bucket(stamp, period):
    if period == "month":
        return stamp.replace(year=stamp.year + stamp.month // 12, month=stamp.month % 12 + 1)
    return stamp + timedelta(days=7 if period == "week" else 1)


class Publication:
    def __init__(self, wiki, selection):
        if (set(selection) != {"directory", "version_id", "dataset_kind"}
                or selection["dataset_kind"] not in {"observed", "replay_fixture"}
                or not re.fullmatch(r"[0-9a-f]{64}", selection["version_id"])):
            raise ValueError("invalid selection")
        directory = Path(selection["directory"])
        names = ("_manifest.json", "counts.parquet", "revisions.parquet", "observations.parquet")
        if {path.name for path in directory.iterdir()} != set(names):
            raise ValueError("unexpected publication files")

        def fingerprint():
            return [(stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
                    for stat in ((directory / name).stat() for name in names)]

        before = fingerprint()
        if (before[0][2] > MAX_MANIFEST_BYTES or before[1][2] > MAX_COUNTS_BYTES
                or sum(stat[2] for stat in before[1:]) > MAX_PARQUET_BYTES):
            raise error(503, "CAPACITY_EXCEEDED")
        drop_cache = (os.environ.get("HISTORY_COPY_DROP_CACHE") == "1"
                      and hasattr(os, "posix_fadvise") and hasattr(os, "POSIX_FADV_DONTNEED"))
        with tempfile.TemporaryDirectory(prefix="wikipulse-history-") as temporary:
            snapshot = Path(temporary)
            for name, stat in zip(names, before):
                with (directory / name).open("rb") as source, (snapshot / name).open("xb") as target:
                    remaining = stat[2]
                    while remaining:
                        block = source.read(min(remaining, 1024 * 1024))
                        if not block:
                            raise ValueError("publication shrank during snapshot")
                        target.write(block)
                        if drop_cache:
                            try:
                                os.posix_fadvise(source.fileno(), stat[2] - remaining, len(block),
                                                 os.POSIX_FADV_DONTNEED)
                            except OSError:
                                pass  # Advisory only; never weaken snapshot verification.
                        remaining -= len(block)
                    if source.read(1):
                        raise ValueError("publication grew during snapshot")
            self._load(snapshot, wiki, selection)
            if before != fingerprint():
                raise ValueError("publication changed while loading")

    def _load(self, directory, wiki, selection):
        import pyarrow.parquet as pq

        from ingestion.collector.app.history_merge import SCHEMAS, _coverage, verify_publication

        manifest = json.loads((directory / "_manifest.json").read_text(encoding="utf-8"))
        request = manifest["request"]
        if len(request["sources"]) > 32:
            raise error(503, "CAPACITY_EXCEEDED")
        for name, cap in (("revisions.parquet", MAX_REVISION_ROWS),
                          ("observations.parquet", MAX_OBSERVATION_ROWS)):
            if pq.ParquetFile(directory / name).metadata.num_rows > cap:
                raise error(503, "CAPACITY_EXCEEDED")
        with pq.ParquetFile(directory / "counts.parquet") as counts_file:
            if counts_file.metadata.num_rows > MAX_DAILY_ROWS * 3:
                raise error(503, "CAPACITY_EXCEEDED")
            if counts_file.schema_arrow != SCHEMAS["counts.parquet"]:
                raise ValueError("invalid counts schema")
            counts = counts_file.read().to_pylist()
        self.days = [row for row in counts if row["period"] == "day"]
        if len(self.days) > MAX_DAILY_ROWS:
            raise error(503, "CAPACITY_EXCEEDED")
        verify_publication(directory, expected_version=selection["version_id"])
        if request["wiki"] != wiki:
            raise ValueError("wiki mismatch")
        self.start, self.end = window(request["start_utc"], request["end_utc"])
        self.evidence = [{key: record[key] for key in EVIDENCE_FIELDS}
                         for record in _coverage(request["coverage_evidence"], wiki)]
        self.evidence.sort(key=lambda row: tuple(row[key] or "" for key in EVIDENCE_FIELDS))
        sources = []
        for source in request["sources"]:
            metadata = source["manifest"]
            source_id, kind = source["source_id"], metadata.get("source_kind")
            snapshot = metadata.get("snapshot")
            if (not re.fullmatch(r"[0-9a-f]{64}", source_id)
                    or kind not in {None, "snapshot", "bridge", "live"}
                    or (snapshot is not None and not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", snapshot))):
                raise ValueError("invalid provenance")
            sources.append({"source_id": source_id, "source_kind": kind, "snapshot": snapshot,
                            **{key: iso(metadata[key]) if metadata.get(key) else None
                               for key in ("start_utc", "end_utc")}})
        self.metadata = {"wiki": wiki, "dataset_version": selection["version_id"],
                         "dataset_kind": selection["dataset_kind"],
                         "publication_start": iso(self.start), "publication_end": iso(self.end),
                         "t0": iso(request["t0_utc"]), "policy_version": request["policy_version"],
                         "provenance": {"sources": sources,
                                        "correction_count": len(request["corrections"])},
                         "source": "revision_batch"}

    def scope(self, start, end):
        if start is None and end is None:
            return self.start, self.end
        start, end = window(start, end)
        def midnight(value):
            return value == value.replace(hour=0, minute=0, second=0, microsecond=0)

        if (not self.start <= start < end <= self.end
                or not (midnight(start) or start == self.start)
                or not (midnight(end) or end == self.end)):
            raise error(422, "INVALID_QUERY")
        return start, end

    def segments(self, start, end):
        boundaries = {start, end}
        for row in self.evidence:
            lower, upper = utc(row["start_utc"]), utc(row["end_utc"])
            if lower < end and start < upper:
                boundaries.update((max(start, lower), min(end, upper)))
        points = sorted(boundaries)
        segments = []
        for lower, upper in zip(points, points[1:]):
            evidence = [row for row in self.evidence
                        if utc(row["start_utc"]) <= lower and upper <= utc(row["end_utc"])]
            status = "gap" if any(row["status"] == "gap" for row in evidence) else "unverified"
            if segments and segments[-1]["status"] == status and segments[-1]["evidence"] == evidence:
                segments[-1]["end"] = iso(upper)
            else:
                segments.append({"start": iso(lower), "end": iso(upper), "status": status,
                                 "evidence": evidence})
        if len(segments) > 200:
            raise error(503, "CAPACITY_EXCEEDED")
        return segments

    def response(self, start=None, end=None, period=None):
        start, end = self.scope(start, end)
        segments = self.segments(start, end)

        def coverage(lower, upper):
            return "gap" if any(row["status"] == "gap" and utc(row["start"]) < upper
                                and lower < utc(row["end"]) for row in segments) else "unverified"

        data = segments
        if period is not None:
            data = []
            lower = bucket(start, period)
            while lower < end:
                upper = next_bucket(lower, period)
                left, right = max(lower, start), min(upper, end)
                count = sum(row["revision_count"] for row in self.days
                            if row["interval_start"] < right and left < row["interval_end"])
                data.append({"bucket_start": iso(lower), "bucket_end": iso(upper),
                             "interval_start": iso(left), "interval_end": iso(right),
                             "partial": left != lower or right != upper,
                             "revision_count": count, "coverage": coverage(left, right)})
                lower = upper
            if len(data) > MAX_DAILY_ROWS:
                raise error(503, "CAPACITY_EXCEEDED")
        return {**self.metadata, "start": iso(start), "end": iso(end), "data": data,
                "coverage": coverage(start, end), "generated_at": iso(datetime.now(timezone.utc)),
                **({"period": period} if period is not None else {})}


class HistoryStore:
    def __init__(self):
        self.publications = {}
        self.invalid_config = False
        self.rollups = {}
        self.invalid_rollup_config = False
        self.registry = os.environ.get("HISTORY_RECOVERY_DB")
        try:
            selections = json.loads(os.environ.get("HISTORY_PUBLICATIONS", "{}"))
            if not isinstance(selections, dict):
                raise ValueError("invalid history config")
        except (TypeError, ValueError):
            self.invalid_config = True
            return
        for wiki, selection in selections.items():
            try:
                self.publications[wiki] = Publication(wiki, selection)
            except HTTPException as exc:
                self.publications[wiki] = (exc if exc.status_code == 503
                                          else error(503, "DEPENDENCY_UNAVAILABLE"))
            except Exception:
                self.publications[wiki] = error(503, "DEPENDENCY_UNAVAILABLE")
        self._load_rollups()

    def _load_rollups(self):
        """Verify explicitly selected sidecars once; leave unconfigured wikis unchanged."""
        try:
            selections = json.loads(os.environ.get("HISTORY_PAGE_ROLLUPS", "{}"))
            indexes = json.loads(os.environ.get("HISTORY_PAGE_INDEXES", "{}"))
            if not isinstance(selections, dict) or not isinstance(indexes, dict):
                raise ValueError("invalid rollup configuration")
            for wiki, selection in selections.items():
                if (not isinstance(wiki, str) or not isinstance(selection, dict)
                        or set(selection) != {"path", "source_sha256", "rollup_sha256"}
                        or not all(isinstance(selection[key], str) for key in selection)
                        or not isinstance(indexes.get(wiki), str)):
                    raise ValueError("invalid rollup configuration")
                publication = self.publications.get(wiki)
                if publication is None or isinstance(publication, HTTPException):
                    self.rollups[wiki] = None
                    continue
                try:
                    from ingestion.collector.app.history_page_rollup import RollupReader

                    self.rollups[wiki] = RollupReader(indexes[wiki], selection["path"], wiki=wiki,
                        version=publication.metadata["dataset_version"],
                        expected_source_sha256=selection["source_sha256"],
                        expected_rollup_sha256=selection["rollup_sha256"])
                except (ImportError, ValueError, TypeError, OSError, sqlite3.Error):
                    self.rollups[wiki] = None
        except (ValueError, TypeError, RecursionError):
            self.invalid_rollup_config = True

    def selected(self, wiki):
        if self.invalid_config:
            raise error(503, "DEPENDENCY_UNAVAILABLE")
        publication = self.publications.get(wiki)
        if publication is None:
            raise error(404, "HISTORY_NOT_FOUND")
        if isinstance(publication, HTTPException):
            raise publication
        return publication

    def pages(self, wiki, start, end, limit):
        publication = self.selected(wiki)
        if self.invalid_rollup_config or (wiki in self.rollups and self.rollups[wiki] is None):
            raise error(503, "DEPENDENCY_UNAVAILABLE", source="page_index")
        start, end = publication.scope(start, end)
        result = publication.response(start, end, "day")
        expected = sum(row["revision_count"] for row in result["data"])
        last = end.date() if end == bucket(end, "day") else end.date() + timedelta(days=1)
        try:
            indexes = json.loads(os.environ.get("HISTORY_PAGE_INDEXES", "{}"))
            path = Path(indexes[wiki]).resolve()
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=10)) as db:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                metadata = dict(db.execute("SELECT key,value FROM metadata"))
                if (metadata.get("wiki") != wiki
                        or metadata.get("dataset_version") != publication.metadata["dataset_version"]
                        or utc(metadata.get("publication_start")) != publication.start
                        or utc(metadata.get("publication_end")) != publication.end):
                    raise ValueError("page index does not match publication")
                bounds = (start.date().isoformat(), last.isoformat())
                indexed, missing = db.execute(
                    "SELECT coalesce(sum(with_page),0),coalesce(sum(without_page),0) "
                    "FROM daily_totals WHERE day>=? AND day<?", bounds).fetchone()
                if indexed < 0 or missing < 0 or indexed + missing != expected:
                    raise ValueError("page index totals do not match publication")
                if wiki in self.rollups:
                    reader = self.rollups[wiki]
                    if path != reader.source:
                        raise ValueError("page index selection changed")
                    rows = reader.query(start, end, limit=limit)
                else:
                    rows = db.execute(
                        "SELECT page_id,sum(revision_count) AS total FROM daily_pages "
                        "WHERE day>=? AND day<? GROUP BY page_id "
                        "ORDER BY total DESC,page_id ASC LIMIT ?", (*bounds, limit)).fetchall()
                if any(type(page) is not int or page <= 0 or type(count) is not int or count <= 0
                       for page, count in rows):
                    raise ValueError("invalid page index")
        except (ValueError, TypeError, KeyError, OSError, sqlite3.Error):
            raise error(503, "DEPENDENCY_UNAVAILABLE", source="page_index") from None
        return {"wiki": wiki, "start": iso(start), "end": iso(end),
                "dataset_version": publication.metadata["dataset_version"],
                "coverage": result["coverage"], "total_revision_count": expected,
                "indexed_revision_count": indexed, "missing_page_id_count": missing,
                "data": [{"page_id": page, "revision_count": count} for page, count in rows]}

    def jobs(self, wiki, start, end, limit):
        start, end = window(start, end, max_months=12)
        deadline = time.monotonic() + REGISTRY_BUDGET

        def timestamp(value):
            if time.monotonic() >= deadline:
                raise ValueError("registry budget exhausted")
            return utc(value).isoformat(timespec="microseconds")

        try:
            if not self.registry:
                raise ValueError("registry absent")
            with sqlite3.connect(Path(self.registry).resolve().as_uri() + "?mode=ro",
                                 uri=True, timeout=min(0.05, REGISTRY_BUDGET)) as db:
                db.row_factory = sqlite3.Row
                db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
                db.create_function("history_stamp", 1, timestamp)
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                version = db.execute("PRAGMA user_version").fetchone()[0]
                if (db.execute("PRAGMA application_id").fetchone()[0] != 1464881746
                        or version not in (1, 2)):
                    raise ValueError("unsupported registry")
                if version == 2:
                    tables = {row[0] for row in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'")}
                    columns = {row[1] for row in db.execute("PRAGMA table_info(jobs)")}
                    metadata_columns = {row[1] for row in db.execute("PRAGMA table_info(registry_meta)")}
                    metadata = db.execute("SELECT key,value FROM registry_meta LIMIT 2").fetchall()
                    if (tables != {"jobs", "registry_meta"}
                            or columns != set(JOB_FIELDS) | {"missing", "snapshot_file"}
                            or metadata_columns != {"key", "value"} or len(metadata) != 1
                            or metadata[0][0] != "registry_id" or not isinstance(metadata[0][1], str)
                            or str(uuid.UUID(metadata[0][1])) != metadata[0][1]):
                        raise ValueError("invalid registry v2 schema")
                rows = db.execute(f"SELECT {','.join(JOB_FIELDS)} FROM jobs WHERE wiki=? "
                                  "AND history_stamp(start)<? AND history_stamp(end)>? "
                                  "ORDER BY id DESC LIMIT ?", (wiki, timestamp(end), timestamp(start),
                                                              limit + 1)).fetchall()
                data = []
                for result in rows:
                    row = dict(result)
                    for key, allowed in JOB_ENUMS.items():
                        if row[key] not in allowed:
                            raise ValueError("invalid registry enum")
                    for key in ("id", "failures", "rows"):
                        value = row[key]
                        if key == "rows" and value is None:
                            continue
                        if type(value) is not int or value < (1 if key == "id" else 0):
                            raise ValueError("invalid registry number")
                    if not utc(row["start"]) < utc(row["end"]):
                        raise ValueError("invalid registry interval")
                    if row["snapshot_id"] is not None and not re.fullmatch(
                            r"\d{4}-(0[1-9]|1[0-2])", row["snapshot_id"]):
                        raise ValueError("invalid registry snapshot")
                    for key in ("start", "end", "next_attempt", "checked_at"):
                        row[key] = iso(row[key])
                    row["observed_revision_rows"] = row.pop("rows")
                    data.append(row)
                if time.monotonic() >= deadline:
                    raise ValueError("registry budget exhausted")
        except Exception:
            raise error(503, "DEPENDENCY_UNAVAILABLE", "recovery_registry") from None
        finally:
            if "db" in locals():
                db.close()
        return {"wiki": wiki, "start": iso(start), "end": iso(end), "limit": limit,
                "has_more": len(data) > limit, "data": data[:limit],
                "generated_at": iso(datetime.now(timezone.utc)), "source": "recovery_registry"}
