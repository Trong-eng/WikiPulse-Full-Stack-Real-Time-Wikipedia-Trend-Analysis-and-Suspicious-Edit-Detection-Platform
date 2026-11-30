"""Build and maintain a day/page index on an owned temporary SQLite copy.

No CLI, LIVE database mutation or publication is provided. The caller must use
the normal canonical writer transaction to update generation with revisions.
"""
import hashlib
import math
import shutil
import tempfile
from pathlib import Path

from ingestion.collector.app.history_continuity import ContinuityStore, _seconds
from ingestion.collector.app.history_pageid_snapshot_scan import SnapshotScan


class CopyPageIndex:
    def __init__(self, scanner):
        if type(scanner) is not SnapshotScan or scanner.db is None:
            raise ValueError('requires an open pinned snapshot')
        if (scanner.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() != (0,)
                or scanner.db.execute('SELECT count(*) FROM conflicts').fetchone() != (0,)):
            raise ValueError('snapshot is fenced or conflicted')
        self.scanner = scanner
        self.temp = tempfile.TemporaryDirectory(prefix='wikipulse-page-index-')
        self.store = None
        try:
            scanner._unchanged()
            path = Path(self.temp.name) / 'canonical.sqlite'
            with scanner.path.open('rb') as source, path.open('xb') as output:
                shutil.copyfileobj(source, output)
            scanner._unchanged()
            with path.open('rb') as copied:
                if hashlib.file_digest(copied, 'sha256').hexdigest() != scanner.snapshot_sha256:
                    raise ValueError('copy digest mismatch')
            self.store = ContinuityStore(path, experimental_metadata_only_page_id=True)
            self._build()
        except BaseException:
            self.close()
            raise

    def _build(self):
        db, wiki = self.store.db, self.scanner.wiki
        with self.store._transaction():
            scope, _, generation = self.store._state(wiki)
            if type(scope) not in (int, float) or not math.isfinite(scope) or not 0 <= scope < 253402300800:
                raise ValueError('unsupported index scope')
            invalid = db.execute("SELECT 1 FROM revisions WHERE wiki!=? OR typeof(revision_id)!='integer' "
                                 "OR revision_id<=0 OR typeof(event_time) NOT IN ('integer','real') "
                                 "OR event_time<? OR event_time>=253402300800 "
                                 "OR (page_id IS NOT NULL AND (typeof(page_id)!='integer' OR page_id<=0)) LIMIT 1",
                                 (wiki, scope)).fetchone()
            if invalid:
                raise ValueError('invalid source revision')
            db.execute('CREATE TABLE copy_index_meta (wiki TEXT PRIMARY KEY, schema_version INTEGER NOT NULL, '
                       'snapshot_sha256 TEXT NOT NULL, receipt_sha256 TEXT NOT NULL, baseline_generation INTEGER NOT NULL)')
            db.execute('CREATE TABLE copy_day_totals (day INTEGER PRIMARY KEY CHECK(day>=0), total INTEGER NOT NULL CHECK(total>=0), '
                       'with_page INTEGER NOT NULL CHECK(with_page>=0 AND with_page<=total))')
            db.execute('CREATE TABLE copy_day_pages (day INTEGER NOT NULL CHECK(day>=0), '
                       'page_id INTEGER NOT NULL CHECK(page_id>0), '
                       'revision_count INTEGER NOT NULL CHECK(revision_count>0), PRIMARY KEY(day,page_id)) WITHOUT ROWID')
            db.execute('INSERT INTO copy_day_totals SELECT CAST(event_time/86400 AS INTEGER),count(*),count(page_id) '
                       'FROM revisions WHERE wiki=? GROUP BY CAST(event_time/86400 AS INTEGER)', (wiki,))
            db.execute('INSERT INTO copy_day_pages SELECT CAST(event_time/86400 AS INTEGER),page_id,count(*) '
                       'FROM revisions WHERE wiki=? AND page_id IS NOT NULL '
                       'GROUP BY CAST(event_time/86400 AS INTEGER),page_id', (wiki,))
            if db.execute('''SELECT 1 FROM copy_day_totals d WHERE d.with_page !=
                    (SELECT coalesce(sum(p.revision_count),0) FROM copy_day_pages p WHERE p.day=d.day) LIMIT 1''').fetchone():
                raise ValueError('page index totals mismatch')
            if db.execute("SELECT 1 FROM minutes WHERE wiki!=? OR typeof(minute)!='integer' OR minute<0 "
                          "OR minute%60!=0 OR typeof(count)!='integer' OR count<=0 LIMIT 1", (wiki,)).fetchone():
                raise ValueError('invalid minute data')
            day_totals = dict(db.execute('SELECT day,total FROM copy_day_totals'))
            minute_totals = dict(db.execute('SELECT CAST(minute/86400 AS INTEGER),sum(count) '
                                            'FROM minutes WHERE wiki=? GROUP BY CAST(minute/86400 AS INTEGER)', (wiki,)))
            if day_totals != minute_totals:
                raise ValueError('minute totals mismatch')
            db.execute('INSERT INTO copy_index_meta VALUES(?,1,?,?,?)',
                       (wiki, self.scanner.snapshot_sha256, self.scanner.receipt_sha256, generation))
            # wiki is an allowlisted literal checked by SnapshotScan.
            db.execute(f'''CREATE TRIGGER copy_index_validate_insert BEFORE INSERT ON revisions BEGIN
                SELECT CASE WHEN NEW.wiki IS NOT '{wiki}' OR typeof(NEW.revision_id)!='integer' OR NEW.revision_id<=0
                    OR EXISTS(SELECT 1 FROM revisions WHERE wiki=NEW.wiki AND revision_id=NEW.revision_id)
                    OR typeof(NEW.event_time) NOT IN ('integer','real') OR NEW.event_time<{scope!r}
                    OR NEW.event_time>=253402300800 OR (NEW.page_id IS NOT NULL AND
                    (typeof(NEW.page_id)!='integer' OR NEW.page_id<=0))
                    THEN RAISE(ABORT,'invalid indexed revision') END; END''')
            db.execute('''CREATE TRIGGER copy_index_after_insert AFTER INSERT ON revisions BEGIN
                INSERT INTO copy_day_totals VALUES(CAST(NEW.event_time/86400 AS INTEGER),1,NEW.page_id IS NOT NULL)
                    ON CONFLICT(day) DO UPDATE SET total=total+1,with_page=with_page+(NEW.page_id IS NOT NULL);
                INSERT INTO copy_day_pages SELECT CAST(NEW.event_time/86400 AS INTEGER),NEW.page_id,1
                    WHERE NEW.page_id IS NOT NULL
                    ON CONFLICT(day,page_id) DO UPDATE SET revision_count=revision_count+1; END''')
            db.execute('''CREATE TRIGGER copy_index_identity BEFORE UPDATE OF wiki,revision_id,event_time ON revisions
                WHEN OLD.wiki IS NOT NEW.wiki OR OLD.revision_id IS NOT NEW.revision_id OR OLD.event_time IS NOT NEW.event_time
                BEGIN SELECT RAISE(ABORT,'indexed identity cannot change'); END''')
            db.execute('''CREATE TRIGGER copy_index_validate_page BEFORE UPDATE OF page_id ON revisions
                WHEN (NEW.page_id IS NOT NULL AND (typeof(NEW.page_id)!='integer' OR NEW.page_id<=0))
                    OR (OLD.page_id IS NOT NULL AND OLD.page_id IS NOT NEW.page_id)
                BEGIN SELECT RAISE(ABORT,'indexed page conflict'); END''')
            db.execute('''CREATE TRIGGER copy_index_after_page AFTER UPDATE OF page_id ON revisions
                WHEN OLD.page_id IS NULL AND NEW.page_id IS NOT NULL BEGIN
                SELECT CASE WHEN NOT EXISTS(SELECT 1 FROM copy_day_totals
                    WHERE day=CAST(NEW.event_time/86400 AS INTEGER))
                    THEN RAISE(ABORT,'indexed day is missing') END;
                UPDATE copy_day_totals SET with_page=with_page+1 WHERE day=CAST(NEW.event_time/86400 AS INTEGER);
                INSERT INTO copy_day_pages VALUES(CAST(NEW.event_time/86400 AS INTEGER),NEW.page_id,1)
                    ON CONFLICT(day,page_id) DO UPDATE SET revision_count=revision_count+1; END''')
            db.execute("CREATE TRIGGER copy_index_no_delete BEFORE DELETE ON revisions "
                       "BEGIN SELECT RAISE(ABORT,'indexed delete unsupported'); END")
            self.scanner._unchanged()

    def totals(self):
        return self.store.db.execute('SELECT day,total,with_page FROM copy_day_totals ORDER BY day').fetchall()

    def pages(self):
        return self.store.db.execute('SELECT day,page_id,revision_count FROM copy_day_pages ORDER BY day,page_id').fetchall()

    def query(self, start, end, as_of, *, limit):
        """Rank observed pages from one SQLite read snapshot on the owned copy."""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError('invalid ranking limit')
        lower, upper, now = _seconds(start), _seconds(end), _seconds(as_of)
        db, wiki = self.store.db, self.scanner.wiki
        with db:
            db.execute('BEGIN')
            continuity = self.store._read(wiki, lower, upper, now)
            marker = db.execute('SELECT wiki,schema_version,snapshot_sha256,receipt_sha256,baseline_generation '
                                'FROM copy_index_meta').fetchall()
            if (len(marker) != 1 or marker[0][:4] != (wiki, 1, self.scanner.snapshot_sha256,
                                                       self.scanner.receipt_sha256)
                    or type(marker[0][4]) is not int or not 0 <= marker[0][4] <= continuity['generation']):
                raise ValueError('invalid page index marker')
            first_full = math.ceil(lower / 86400) * 86400
            last_full = math.floor(upper / 86400) * 86400
            pieces, params, partial = [], [], []
            total, indexed = 0, 0
            if first_full < last_full:
                first_day, last_day = int(first_full / 86400), int(last_full / 86400)
                total, indexed = db.execute('SELECT coalesce(sum(total),0),coalesce(sum(with_page),0) '
                                            'FROM copy_day_totals WHERE day>=? AND day<?',
                                            (first_day, last_day)).fetchone()
                pieces.append('SELECT page_id,revision_count AS n FROM copy_day_pages WHERE day>=? AND day<?')
                params.extend((first_day, last_day))
                partial = [(lower, first_full), (last_full, upper)]
            else:
                partial = [(lower, upper)]
            for left, right in partial:
                if left >= right:
                    continue
                count, known = db.execute('SELECT count(*),count(page_id) FROM revisions WHERE wiki=? '
                                          'AND event_time>=? AND event_time<?', (wiki, left, right)).fetchone()
                total, indexed = total + count, indexed + known
                pieces.append('SELECT page_id,count(*) AS n FROM revisions WHERE wiki=? AND event_time>=? '
                              'AND event_time<? AND page_id IS NOT NULL GROUP BY page_id')
                params.extend((wiki, left, right))
            if not pieces or total != continuity['revision_count'] or not 0 <= indexed <= total:
                raise ValueError('page index totals mismatch')
            sql = ('SELECT page_id,sum(n) AS n,sum(sum(n)) OVER () AS index_total FROM ('
                   + ' UNION ALL '.join(pieces)
                   + ') GROUP BY page_id ORDER BY n DESC,page_id ASC LIMIT ?')
            rows = db.execute(sql, (*params, limit)).fetchall()
            if (rows[0][2] if rows else 0) != indexed:
                raise ValueError('page index totals mismatch')
            return {'wiki': wiki, 'generation': continuity['generation'], 'tx': continuity['tx'],
                    'segments': continuity['segments'], 'observed': total, 'indexed': indexed,
                    'missing': total - indexed, 'data': [(page, count) for page, count, _ in rows]}

    def close(self):
        if self.store is not None:
            self.store.close()
            self.store = None
        self.temp.cleanup()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
