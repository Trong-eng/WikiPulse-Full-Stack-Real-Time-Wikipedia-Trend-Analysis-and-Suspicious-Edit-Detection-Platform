"""Isolated opt-in rollup for one immutable publication page index.

The source and output must be privately controlled and immutable while in use.
Hashes bind bytes, not the authenticity or completeness of Wikimedia data.
This module does not change the active serving configuration.
"""
import hashlib
import os
import re
import sqlite3
import tempfile
from contextlib import closing
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path


def _digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def _fingerprint(path):
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _no_sidecars(path):
    if any(Path(str(path) + suffix).exists() for suffix in ('-wal', '-shm', '-journal')):
        raise ValueError('database sidecar present')


def _stamp(text):
    if isinstance(text, datetime):
        value = text
    elif isinstance(text, str):
        value = datetime.fromisoformat(text.replace('Z', '+00:00'))
    else:
        raise ValueError('timestamp required')
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError('timestamp requires timezone')
    return value.astimezone(timezone.utc)


def _date_bounds(start, end):
    lower = start.date()
    upper = end.date() if end.time() == time.min else end.date() + timedelta(days=1)
    return lower, upper


def _default_start(start, end):
    last = (end - timedelta(microseconds=1)).date()
    absolute = last.year * 12 + last.month - 1 - 11
    first = datetime(absolute // 12, absolute % 12 + 1, 1, tzinfo=timezone.utc)
    return max(start, first)


def build_rollup(source, output, *, wiki, version, expected_source_sha256):
    source, output = Path(source).resolve(), Path(output).resolve()
    if source == output or output.exists():
        raise FileExistsError(output)
    if not isinstance(expected_source_sha256, str) or not re.fullmatch('[0-9a-f]{64}', expected_source_sha256):
        raise ValueError('invalid source hash')
    _no_sidecars(source)
    before = _fingerprint(source)
    if _digest(source) != expected_source_sha256 or _fingerprint(source) != before:
        raise ValueError('source hash mismatch')
    _no_sidecars(source)
    output.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix='.page-rollup-', suffix='.sqlite', dir=output.parent)
    os.close(fd)
    temporary = Path(temp_name)
    try:
        with closing(sqlite3.connect(temporary, uri=True)) as target:
            target.execute('ATTACH DATABASE ? AS source', (source.as_uri() + '?mode=ro&immutable=1',))
            # Metadata belongs to the attached source, never a user-supplied output.
            source_meta = dict(target.execute('SELECT key,value FROM source.metadata'))
            if (source_meta.get('schema_version') != '1' or source_meta.get('wiki') != wiki
                    or source_meta.get('dataset_version') != version):
                raise ValueError('page index identity mismatch')
            start, end = _stamp(source_meta.get('publication_start')), _stamp(source_meta.get('publication_end'))
            if start >= end:
                raise ValueError('invalid publication scope')
            lower, upper = _date_bounds(start, end)
            totals = target.execute('SELECT day,with_page,without_page FROM source.daily_totals ORDER BY day').fetchall()
            if not totals:
                raise ValueError('missing daily totals')
            for day, yes, no in totals:
                parsed = date.fromisoformat(day)
                if (parsed.isoformat() != day or not lower <= parsed < upper
                        or type(yes) is not int or type(no) is not int or min(yes, no) < 0):
                    raise ValueError('invalid daily total')
            if target.execute("SELECT 1 FROM source.daily_pages WHERE typeof(page_id)!='integer' OR page_id<=0 "
                              "OR typeof(revision_count)!='integer' OR revision_count<=0 LIMIT 1").fetchone():
                raise ValueError('invalid daily page')
            mismatch = target.execute('''SELECT 1 FROM source.daily_pages p LEFT JOIN source.daily_totals d ON p.day=d.day
                WHERE d.day IS NULL LIMIT 1''').fetchone()
            if mismatch:
                raise ValueError('daily pages outside totals')
            actual_days = dict(target.execute('SELECT day,sum(revision_count) FROM source.daily_pages GROUP BY day'))
            if any(actual_days.get(day, 0) != yes for day, yes, _ in totals):
                raise ValueError('daily totals mismatch')
            target.executescript('''
                CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
                CREATE TABLE monthly_pages(month TEXT NOT NULL,page_id INTEGER NOT NULL,revision_count INTEGER NOT NULL,
                    PRIMARY KEY(month,page_id)) WITHOUT ROWID;
                CREATE TABLE page_totals(page_id INTEGER PRIMARY KEY,revision_count INTEGER NOT NULL);
                CREATE INDEX totals_rank ON page_totals(revision_count DESC,page_id ASC);
                CREATE TABLE default_totals(page_id INTEGER PRIMARY KEY,revision_count INTEGER NOT NULL);
                CREATE INDEX default_rank ON default_totals(revision_count DESC,page_id ASC);
            ''')
            target.execute('INSERT INTO monthly_pages SELECT substr(day,1,7),page_id,sum(revision_count) '
                           'FROM source.daily_pages GROUP BY substr(day,1,7),page_id')
            target.execute('INSERT INTO page_totals SELECT page_id,sum(revision_count) FROM source.daily_pages GROUP BY page_id')
            default = _default_start(start, end)
            target.execute('INSERT INTO default_totals SELECT page_id,sum(revision_count) FROM source.daily_pages '
                           'WHERE day>=? AND day<? GROUP BY page_id', (default.date().isoformat(), upper.isoformat()))
            monthly = dict(target.execute('SELECT month,sum(revision_count) FROM monthly_pages GROUP BY month'))
            expected_monthly = {}
            for day, yes, _ in totals:
                expected_monthly[day[:7]] = expected_monthly.get(day[:7], 0) + yes
            for key in expected_monthly:
                if monthly.get(key, 0) != expected_monthly[key]:
                    raise ValueError('monthly totals mismatch')
            total = sum(row[1] for row in totals)
            if target.execute('SELECT coalesce(sum(revision_count),0) FROM page_totals').fetchone()[0] != total:
                raise ValueError('full totals mismatch')
            default_total = sum(yes for day, yes, _ in totals if day >= default.date().isoformat())
            if target.execute('SELECT coalesce(sum(revision_count),0) FROM default_totals').fetchone()[0] != default_total:
                raise ValueError('default totals mismatch')
            target.executemany('INSERT INTO metadata VALUES (?,?)', {
                'format': '1', 'wiki': wiki, 'dataset_version': version,
                'publication_start': start.isoformat(), 'publication_end': end.isoformat(),
                'default_start': default.isoformat(), 'source_sha256': expected_source_sha256,
            }.items())
            target.commit()
        _no_sidecars(source)
        if _fingerprint(source) != before or _digest(source) != expected_source_sha256 or _fingerprint(source) != before:
            raise ValueError('source changed during build')
        sha = _digest(temporary)
        os.link(temporary, output)
        return {'sha256': sha, 'source_sha256': expected_source_sha256}
    finally:
        temporary.unlink(missing_ok=True)


class RollupReader:
    def __init__(self, source, rollup, *, wiki, version, expected_source_sha256, expected_rollup_sha256):
        self.source, self.rollup = Path(source).resolve(), Path(rollup).resolve()
        for path in (self.source, self.rollup):
            _no_sidecars(path)
        self.source_fp, self.rollup_fp = _fingerprint(self.source), _fingerprint(self.rollup)
        if (_digest(self.source) != expected_source_sha256 or _digest(self.rollup) != expected_rollup_sha256
                or _fingerprint(self.source) != self.source_fp or _fingerprint(self.rollup) != self.rollup_fp):
            raise ValueError('index hash mismatch')
        with closing(self._connect()) as db:
            source_meta = dict(db.execute('SELECT key,value FROM source.metadata'))
            meta = dict(db.execute('SELECT key,value FROM main.metadata'))
            if (source_meta.get('schema_version') != '1' or source_meta.get('wiki') != wiki
                    or source_meta.get('dataset_version') != version or meta.get('format') != '1'
                    or meta.get('wiki') != wiki or meta.get('dataset_version') != version
                    or meta.get('source_sha256') != expected_source_sha256):
                raise ValueError('index identity mismatch')
            self.start, self.end = _stamp(source_meta.get('publication_start')), _stamp(source_meta.get('publication_end'))
            if (_stamp(meta.get('publication_start')) != self.start or _stamp(meta.get('publication_end')) != self.end
                    or _stamp(meta.get('default_start')) != _default_start(self.start, self.end)):
                raise ValueError('index scope mismatch')
        self.default = _default_start(self.start, self.end)
        self._unchanged()

    def _connect(self):
        db = sqlite3.connect(self.rollup.as_uri() + '?mode=ro&immutable=1', uri=True)
        try:
            db.execute('ATTACH DATABASE ? AS source', (self.source.as_uri() + '?mode=ro&immutable=1',))
            db.execute('PRAGMA query_only=ON')
            return db
        except BaseException:
            db.close()
            raise

    def _unchanged(self):
        for path in (self.source, self.rollup):
            _no_sidecars(path)
        if _fingerprint(self.source) != self.source_fp or _fingerprint(self.rollup) != self.rollup_fp:
            raise ValueError('index changed')

    def close(self):
        """No persistent SQLite connection is retained between requests."""

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def query(self, start, end, *, limit):
        start, end = _stamp(start), _stamp(end)
        if (type(limit) is not int or not 1 <= limit <= 100 or not self.start <= start < end <= self.end
                or not (start.time() == time.min or start == self.start)
                or not (end.time() == time.min or end == self.end)):
            raise ValueError('invalid query scope')
        self._unchanged()
        with closing(self._connect()) as db:
            db.execute('BEGIN')
            if start == self.start and end == self.end:
                rows = db.execute('SELECT page_id,revision_count FROM page_totals '
                                  'ORDER BY revision_count DESC,page_id ASC LIMIT ?', (limit,)).fetchall()
            elif start == self.default and end == self.end:
                rows = db.execute('SELECT page_id,revision_count FROM default_totals '
                                  'ORDER BY revision_count DESC,page_id ASC LIMIT ?', (limit,)).fetchall()
            else:
                lower, upper = _date_bounds(start, end)
                pieces, params = [], []
                while lower < upper:
                    next_month = date(lower.year + (lower.month == 12), lower.month % 12 + 1, 1)
                    stop = min(next_month, upper)
                    if lower.day == 1 and stop == next_month:
                        pieces.append('SELECT page_id,revision_count FROM monthly_pages WHERE month=?')
                        params.append(lower.isoformat()[:7])
                    else:
                        pieces.append('SELECT page_id,revision_count FROM source.daily_pages WHERE day>=? AND day<?')
                        params.extend((lower.isoformat(), stop.isoformat()))
                    lower = stop
                query = ('SELECT page_id,sum(revision_count) AS total FROM (' + ' UNION ALL '.join(pieces)
                         + ') GROUP BY page_id ORDER BY total DESC,page_id ASC LIMIT ?')
                rows = db.execute(query, (*params, limit)).fetchall()
        self._unchanged()
        return rows
