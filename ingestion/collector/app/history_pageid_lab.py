"""In-memory-only experiment; not a canonical store or an operational API.

Source identity, Wikimedia evidence, recovery, concurrent writers and production
schema are outside this lab. A successful update does not authorize publication.
"""

import sqlite3
from datetime import datetime, timezone


class LabConflict(ValueError):
    """Synthetic identity mismatch blocks laboratory ranking."""


class _MemoryLab:
    """Own a fresh connection; never accept a caller-supplied connection."""

    def __init__(self):
        self._db = sqlite3.connect(':memory:', isolation_level=None)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self._db.close()

    def execute(self, *args):
        return self._db.execute(*args)

    def executemany(self, *args):
        return self._db.executemany(*args)

    def executescript(self, *args):
        return self._db.executescript(*args)

    @property
    def in_transaction(self):
        return self._db.in_transaction


def create_lab():
    """Create an isolated in-memory experiment, not a production security boundary."""
    return _MemoryLab()


def _guard(db, *, initialized=True):
    if type(db) is not _MemoryLab or db.in_transaction:
        raise ValueError('lab requires its own idle in-memory connection')
    databases = db.execute('PRAGMA database_list').fetchall()
    if len(databases) != 1 or databases[0][1:] != ('main', ''):
        raise ValueError('lab only accepts an unattached in-memory database')
    if initialized:
        try:
            if db.execute('SELECT application,version FROM lab_meta').fetchall() != [('pageid-lab', 1)]:
                raise ValueError('invalid lab identity')
        except sqlite3.Error:
            raise ValueError('missing lab identity') from None


def initialize_lab(db):
    _guard(db, initialized=False)
    if db.execute("SELECT 1 FROM sqlite_master WHERE type IN ('table','view','trigger') LIMIT 1").fetchone():
        raise ValueError('lab database must be empty')
    db.executescript('''
        CREATE TABLE lab_meta(application TEXT NOT NULL, version INTEGER NOT NULL);
        INSERT INTO lab_meta VALUES('pageid-lab',1);
        CREATE TABLE lab_state(wiki TEXT PRIMARY KEY, tx INTEGER NOT NULL, generation INTEGER NOT NULL);
        CREATE TABLE lab_revisions(wiki TEXT NOT NULL, revision INTEGER NOT NULL,
            event_time INTEGER NOT NULL, page_id INTEGER, PRIMARY KEY(wiki,revision));
        CREATE TABLE lab_daily_pages(wiki TEXT NOT NULL, day TEXT NOT NULL, page_id INTEGER NOT NULL,
            revision_count INTEGER NOT NULL, PRIMARY KEY(wiki,day,page_id));
        CREATE TABLE lab_conflicts(wiki TEXT NOT NULL, revision INTEGER NOT NULL,
            event_time INTEGER NOT NULL, incoming_time INTEGER NOT NULL,
            existing_page INTEGER, incoming_page INTEGER NOT NULL, PRIMARY KEY(wiki,revision));
    ''')


def apply_page_ids(db, wiki, rows):
    """Apply synthetic (revision,event_time,page_id) tuples as one transaction."""
    _guard(db)
    if wiki not in {'enwiki', 'viwiki'} or type(rows) not in (list, tuple) or len(rows) > 500:
        raise ValueError('invalid lab batch')
    if db.execute('SELECT 1 FROM lab_conflicts WHERE wiki=?', (wiki,)).fetchone():
        raise LabConflict('lab ranking unavailable')
    try:
        db.execute('BEGIN IMMEDIATE')
        db.execute('SAVEPOINT page_batch')
        if not db.execute('SELECT 1 FROM lab_state WHERE wiki=?', (wiki,)).fetchone():
            raise ValueError('unknown lab wiki')
        changed = 0
        for row in rows:
            if (type(row) not in (tuple, list) or len(row) != 3
                    or any(type(v) is not int for v in row)):
                raise ValueError('invalid lab row')
            revision, stamp, page = row
            if not 0 < revision < 2**63 or not 0 < page < 2**63 or not 0 <= stamp < 2**63:
                raise ValueError('invalid lab identity')
            existing = db.execute('SELECT event_time,page_id FROM lab_revisions WHERE wiki=? AND revision=?',
                                  (wiki, revision)).fetchone()
            if existing is None:
                raise ValueError('unknown lab revision')
            if existing[0] != stamp or (existing[1] is not None and existing[1] != page):
                db.execute('ROLLBACK TO page_batch')
                db.execute('RELEASE page_batch')
                db.execute('INSERT OR REPLACE INTO lab_conflicts VALUES(?,?,?,?,?,?)',
                           (wiki, revision, existing[0], stamp, existing[1], page))
                db.execute('UPDATE lab_state SET generation=generation+1 WHERE wiki=?', (wiki,))
                db.execute('COMMIT')
                raise LabConflict('lab identity conflict')
            if existing[1] is None:
                try:
                    day = datetime.fromtimestamp(stamp, timezone.utc).date().isoformat()
                except (ValueError, OSError, OverflowError):
                    raise ValueError('invalid lab timestamp') from None
                db.execute('UPDATE lab_revisions SET page_id=? WHERE wiki=? AND revision=?', (page, wiki, revision))
                db.execute('INSERT INTO lab_daily_pages VALUES(?,?,?,1) '
                           'ON CONFLICT(wiki,day,page_id) DO UPDATE SET revision_count=revision_count+1',
                           (wiki, day, page))
                changed += 1
        if changed:
            db.execute('UPDATE lab_state SET generation=generation+1 WHERE wiki=?', (wiki,))
        db.execute('RELEASE page_batch')
        db.execute('COMMIT')
    except BaseException:
        if db.in_transaction:
            db.execute('ROLLBACK')
        raise
    return changed


def ranking(db, wiki):
    _guard(db)
    if wiki not in {'enwiki', 'viwiki'}:
        raise ValueError('unknown lab wiki')
    if db.execute('SELECT 1 FROM lab_conflicts WHERE wiki=?', (wiki,)).fetchone():
        raise LabConflict('lab ranking unavailable')
    return db.execute('SELECT day,page_id,revision_count FROM lab_daily_pages WHERE wiki=? '
                      'ORDER BY day,page_id', (wiki,)).fetchall()
