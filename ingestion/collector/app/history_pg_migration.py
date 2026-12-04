"""Offline continuity migration: consistent SQLite backup into isolated PostgreSQL.

This does not stop a writer, synchronize subsequent changes, or perform cutover.
Each imported wiki remains fenced until a separate reconciliation is implemented.
"""

import hashlib
import json
import math
import re
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

from ingestion.collector.app.history_continuity import APPLICATION_ID

TABLES = {
    "state": ("wiki,scope_start,tx,generation", "wiki"),
    "revisions": ("wiki,revision_id,event_time,page_id,sources", "revision_id"),
    "minutes": ("wiki,minute,count", "minute"),
    "conflicts": ("wiki,revision_id,event_time,incoming_time", "revision_id"),
    "corrections": ("wiki,revision_id,event_time", "revision_id"),
    "snapshots": ("wiki,path,metadata", 'path COLLATE "C"'),
    "reconciliation_fences": ("wiki,frontier,query_start,query_end", "wiki"),
    "offsets": ("topic,partition,next_offset", 'topic COLLATE "C",partition'),
}

LEGACY_EVIDENCE = {
    'policy2_blocks': ('wiki', 'reason'),
    'policy2_operator_gap': ('wiki', 'start_us', 'end_us', 'authorized_us'),
    'policy2_retired_fences': ('wiki', 'frontier', 'old_start', 'old_end', 'adopted_end', 'manifest'),
    'policy2_pageid_conflicts': ('wiki', 'revision_id', 'old_page', 'new_page', 'receipt'),
    'policy2_pageid_audit': ('wiki', 'revision_id', 'page_id', 'receipt'),
    'policy2_observed_sse_sync': ('wiki', 'observed_at'),
}


def _add(digest, row):
    values = []
    for value in row:
        if isinstance(value, float):
            if not math.isfinite(value):
                raise ValueError("non-finite source timestamp")
            values.append(["float64", value.hex()])
        elif value is None or isinstance(value, (str, int)):
            values.append([type(value).__name__, value])
        else:
            raise ValueError("unsupported source value")
    digest.update(json.dumps(values, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n")


def _encoded_row(row):
    values = []
    for value in row:
        if isinstance(value, float) and math.isfinite(value):
            values.append(['float64', value.hex()])
        elif value is None or type(value) in (str, int):
            values.append([type(value).__name__, value])
        else:
            raise ValueError('unsupported legacy evidence value')
    return json.dumps(values, ensure_ascii=False, separators=(',', ':'))


def sqlite_source_rows(db, table, columns, order, wiki):
    """Read a single-wiki snapshot using its wiki-prefixed indexes."""
    if table not in TABLES:
        raise ValueError('invalid source table')
    if table == 'offsets':
        return db.execute(f'SELECT {columns} FROM {table} ORDER BY {order}')
    first = db.execute(f'SELECT wiki FROM {table} ORDER BY wiki LIMIT 1').fetchone()
    last = db.execute(f'SELECT wiki FROM {table} ORDER BY wiki DESC LIMIT 1').fetchone()
    if (first and first[0] != wiki) or (last and last[0] != wiki):
        raise ValueError('source contains another wiki')
    return db.execute(f'SELECT {columns} FROM {table} WHERE wiki=? ORDER BY {order}', (wiki,))


def validated_snapshot(path, expected_sha256):
    """Check an isolated, already integrity-checked SQLite snapshot by pinned hash."""
    path = Path(path)
    if (not isinstance(expected_sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', expected_sha256)
            or not path.is_file() or any(part.is_symlink() for part in (path, *path.parents))):
        raise ValueError('invalid verified snapshot')
    if any(Path(str(path) + suffix).exists() for suffix in ('-wal', '-shm', '-journal')):
        raise ValueError('snapshot has SQLite sidecar')
    before = path.stat()
    with path.open('rb') as stream:
        actual = hashlib.file_digest(stream, 'sha256').hexdigest()
    after = path.stat()
    if actual != expected_sha256:
        raise ValueError('snapshot checksum mismatch')
    if ((before.st_size, before.st_mtime_ns, before.st_ctime_ns, before.st_ino)
            != (after.st_size, after.st_mtime_ns, after.st_ctime_ns, after.st_ino)):
        raise ValueError('snapshot changed during verification')
    return path


def migrate_sqlite(path, db, *, wiki, source_cluster, backup_dir=None, policy2=False,
                   prechecked_snapshot_sha256=None):
    """Import one backup atomically, verifying counts and hashes before commit.

    The prechecked mode is only for an exclusive shadow snapshot already checked
    at capture; its pinned hash replaces another SQLite backup and quick_check.
    Offsets remain tagged with their original cluster; they are not AWS offsets.
    A new safety fence is inserted when the source has none. No API is exposed.
    """
    path = Path(path)
    if prechecked_snapshot_sha256 is not None:
        schema = db.execute('SELECT current_schema()').fetchone()[0]
        if not policy2 or not isinstance(schema, str) or not re.fullmatch(r'wp_shadow_[a-z0-9_]{1,53}', schema):
            raise ValueError('prechecked snapshot requires policy 2 shadow')
        path = validated_snapshot(path, prechecked_snapshot_sha256)
        prechecked_stat = path.stat()
    path = path.resolve()
    if (wiki not in {"enwiki", "viwiki"} or not isinstance(source_cluster, str)
            or not source_cluster.strip() or type(policy2) is not bool or not db.autocommit or not path.is_file()):
        raise ValueError("invalid migration parameters")
    with tempfile.TemporaryDirectory(prefix="wikipulse-migrate-", dir=backup_dir) as directory:
        backup_path = Path(directory) / "snapshot.sqlite"
        if prechecked_snapshot_sha256 is None:
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=10)) as source:
                with closing(sqlite3.connect(backup_path)) as backup:
                    source.backup(backup)
        else:
            backup_path = path
        with closing(sqlite3.connect(backup_path.as_uri() + '?mode=ro', uri=True)) as backup:
            backup.execute("PRAGMA query_only=ON")
            if (backup.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
                    or backup.execute("PRAGMA user_version").fetchone()[0] != 2
                    or (prechecked_snapshot_sha256 is not None
                        and backup.execute('PRAGMA journal_mode').fetchone() != ('delete',))
                    or (prechecked_snapshot_sha256 is None
                        and backup.execute("PRAGMA quick_check").fetchone() != ("ok",))):
                raise ValueError("invalid source database")
            states = backup.execute("SELECT wiki,scope_start,tx,generation FROM state").fetchall()
            if len(states) != 1 or states[0][0] != wiki or not states[0][1] < states[0][2]:
                raise ValueError("source wiki or frontier mismatch")
            scope, tx = states[0][1:3]
            result = {}
            with db.transaction():
                if policy2:
                    from ingestion.collector.app.history_pg_monotonic import MonotonicCoordinator

                    db.execute('LOCK TABLE state IN SHARE ROW EXCLUSIVE MODE')
                    MonotonicCoordinator(db).initialize()
                if db.execute("SELECT application,schema_version FROM continuity_schema_meta").fetchall() != [
                        ("wikipulse-continuity", 3 if policy2 else 2)]:
                    raise ValueError("invalid destination schema identity")
                db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", ("wikipulse-migration:" + wiki,))
                for table in TABLES:
                    if db.execute(f"SELECT 1 FROM {table} WHERE wiki=%s LIMIT 1", (wiki,)).fetchone():
                        raise ValueError("destination wiki is not empty")
                if policy2 and db.execute("SELECT 1 FROM offsets_quarantine WHERE wiki=%s LIMIT 1", (wiki,)).fetchone():
                    raise ValueError("destination wiki has quarantined offsets")
                for table, (columns, order) in TABLES.items():
                    sqlite_order = order.replace('COLLATE "C"', 'COLLATE BINARY')
                    source_rows = sqlite_source_rows(backup, table, columns, sqlite_order, wiki)
                    if table == "offsets":
                        target_columns = ("wiki,source_cluster,topic,partition,next_offset" if policy2
                                          else "wiki,cluster_id,topic,partition,next_offset")
                    else:
                        target_columns = columns
                    digest, count = hashlib.sha256(), 0
                    target_table = 'offsets_quarantine' if policy2 and table == 'offsets' else table
                    with db.cursor().copy(f"COPY {target_table} ({target_columns}) FROM STDIN") as copy:
                        for row in source_rows:
                            if table != "offsets" and row[0] != wiki:
                                raise ValueError("source contains another wiki")
                            _add(digest, row)
                            copy.write_row((wiki, source_cluster, *row) if table == "offsets" else row)
                            count += 1
                    actual, seen = hashlib.sha256(), 0
                    selected = columns if table != "offsets" else "topic,partition,next_offset"
                    with db.cursor(name=f"migration_verify_{table}") as cursor:
                        cursor.execute(f"SELECT {selected} FROM {target_table} WHERE wiki=%s ORDER BY {order}", (wiki,))
                        for row in cursor:
                            _add(actual, row)
                            seen += 1
                    if count != seen or digest.digest() != actual.digest():
                        raise ValueError("migration verification failed")
                    result[table] = {"count": count, "sha256": digest.hexdigest()}
                if result["reconciliation_fences"]["count"] == 0:
                    db.execute("INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end) VALUES(%s,%s,%s,%s)", (wiki, tx, scope, tx))
                    db.execute("UPDATE state SET generation=generation+1 WHERE wiki=%s", (wiki,))
                if policy2:
                    gap_table = backup.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                               "AND name='policy2_observed_sse_gaps'").fetchone()
                    digest, count = hashlib.sha256(), 0
                    if gap_table:
                        for gap_wiki, start, end, cause in backup.execute(
                                'SELECT wiki,start,end,cause FROM policy2_observed_sse_gaps ORDER BY wiki,start'):
                            if gap_wiki != wiki:
                                raise ValueError('source contains another wiki gap')
                            if end is None:
                                continue
                            _add(digest, (gap_wiki, start, end, cause))
                            MonotonicCoordinator(db).record_observed_gap(wiki, start, end, cause=cause)
                            count += 1
                    actual, seen = hashlib.sha256(), 0
                    with db.cursor(name='migration_verify_policy2_gaps') as cursor:
                        cursor.execute('SELECT wiki,start_time,end_time,cause FROM policy2_observed_gaps '
                                       'WHERE wiki=%s ORDER BY wiki,start_time', (wiki,))
                        for row in cursor:
                            _add(actual, row)
                            seen += 1
                    if count != seen or digest.digest() != actual.digest():
                        raise ValueError('gap migration verification failed')
                    result['policy2_observed_gaps'] = {'count': count, 'sha256': digest.hexdigest()}
                    digest, count = hashlib.sha256(), 0
                    existing = {row[0] for row in backup.execute("SELECT name FROM sqlite_master WHERE type='table' "
                                                                 "AND name LIKE 'policy2\\_%' ESCAPE '\\'")}
                    if 'policy2_open_sse_gap' in existing:
                        raise ValueError('unsupported migration evidence table: policy2_open_sse_gap')
                    if gap_table:
                        existing.add('policy2_open_sse_gap')
                    with db.cursor().copy('COPY policy2_legacy_evidence FROM STDIN') as copy:
                        for table in sorted(existing - {'policy2_observed_sse_gaps'}):
                            if table == 'policy2_open_sse_gap':
                                for ordinal, row in enumerate(backup.execute(
                                        'SELECT wiki,start,end,cause FROM policy2_observed_sse_gaps '
                                        'WHERE end IS NULL ORDER BY wiki,start')):
                                    if (row[0] != wiki or type(row[1]) not in (int, float)
                                            or not math.isfinite(row[1])
                                            or row[3] not in {'sse_eof', 'sse_transport_error', 'collector_stopped'}):
                                        raise ValueError('invalid open collector gap')
                                    data = _encoded_row(row)
                                    copy.write_row((wiki, table, ordinal, data))
                                    _add(digest, (table, ordinal, data))
                                    count += 1
                                continue
                            columns = LEGACY_EVIDENCE.get(table)
                            if columns is None:
                                raise ValueError(f'unsupported migration evidence table: {table}')
                            info = backup.execute(f'PRAGMA table_info({table})').fetchall()
                            if tuple(column[1] for column in info) != columns:
                                raise ValueError(f'invalid migration evidence schema: {table}')
                            selection = ','.join('"' + col + '"' for col in columns)
                            for ordinal, row in enumerate(backup.execute(f'SELECT {selection} FROM {table} ORDER BY {selection}')):
                                if row[0] != wiki:
                                    raise ValueError('source contains another wiki evidence')
                                data = _encoded_row(row)
                                copy.write_row((wiki, table, ordinal, data))
                                _add(digest, (table, ordinal, data))
                                count += 1
                    actual, seen = hashlib.sha256(), 0
                    with db.cursor(name='migration_verify_policy2_evidence') as cursor:
                        cursor.execute('SELECT source_table,ordinal,row_data FROM policy2_legacy_evidence '
                                       'WHERE wiki=%s ORDER BY source_table COLLATE "C",ordinal', (wiki,))
                        for row in cursor:
                            _add(actual, row)
                            seen += 1
                    if count != seen or digest.digest() != actual.digest():
                        raise ValueError('legacy evidence migration verification failed')
                    result['policy2_legacy_evidence'] = {'count': count, 'sha256': digest.hexdigest()}
                if prechecked_snapshot_sha256 is not None:
                    after = path.stat()
                    if ((prechecked_stat.st_size, prechecked_stat.st_mtime_ns, prechecked_stat.st_ctime_ns,
                         prechecked_stat.st_ino) != (after.st_size, after.st_mtime_ns, after.st_ctime_ns, after.st_ino)
                            or any(Path(str(path) + suffix).exists() for suffix in ('-wal', '-shm', '-journal'))):
                        raise ValueError('snapshot changed during import')
            return result
