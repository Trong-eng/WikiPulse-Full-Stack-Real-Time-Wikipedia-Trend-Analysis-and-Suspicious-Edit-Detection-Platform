"""Offline continuity migration: consistent SQLite backup into isolated PostgreSQL.

This does not stop a writer, synchronize subsequent changes, or perform cutover.
Each imported wiki remains fenced until a separate reconciliation is implemented.
"""

import hashlib
import json
import math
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


def migrate_sqlite(path, db, *, wiki, source_cluster, backup_dir=None):
    """Import one backup atomically, verifying counts and hashes before commit.

    Offsets remain tagged with their original cluster; they are not AWS offsets.
    A new safety fence is inserted when the source has none. No API is exposed.
    """
    path = Path(path).resolve()
    if (wiki not in {"enwiki", "viwiki"} or not isinstance(source_cluster, str)
            or not source_cluster.strip() or not db.autocommit or not path.is_file()):
        raise ValueError("invalid migration parameters")
    with tempfile.TemporaryDirectory(prefix="wikipulse-migrate-", dir=backup_dir) as directory:
        backup_path = Path(directory) / "snapshot.sqlite"
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=10)) as source:
            with closing(sqlite3.connect(backup_path)) as backup:
                source.backup(backup)
        with closing(sqlite3.connect(backup_path)) as backup:
            backup.execute("PRAGMA query_only=ON")
            if (backup.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
                    or backup.execute("PRAGMA user_version").fetchone()[0] != 2
                    or backup.execute("PRAGMA quick_check").fetchone() != ("ok",)):
                raise ValueError("invalid source database")
            states = backup.execute("SELECT wiki,scope_start,tx,generation FROM state").fetchall()
            if len(states) != 1 or states[0][0] != wiki or not states[0][1] < states[0][2]:
                raise ValueError("source wiki or frontier mismatch")
            scope, tx = states[0][1:3]
            result = {}
            with db.transaction():
                if db.execute("SELECT application,schema_version FROM continuity_schema_meta").fetchall() != [
                        ("wikipulse-continuity", 2)]:
                    raise ValueError("invalid destination schema identity")
                db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", ("wikipulse-migration:" + wiki,))
                for table in TABLES:
                    if db.execute(f"SELECT 1 FROM {table} WHERE wiki=%s LIMIT 1", (wiki,)).fetchone():
                        raise ValueError("destination wiki is not empty")
                for table, (columns, order) in TABLES.items():
                    sqlite_order = order.replace('COLLATE "C"', 'COLLATE BINARY')
                    if table == "offsets":
                        source_rows = backup.execute(f"SELECT {columns} FROM offsets ORDER BY {sqlite_order}")
                        target_columns = "wiki,cluster_id,topic,partition,next_offset"
                    else:
                        source_rows = backup.execute(f"SELECT {columns} FROM {table} ORDER BY {sqlite_order}")
                        target_columns = columns
                    digest, count = hashlib.sha256(), 0
                    with db.cursor().copy(f"COPY {table} ({target_columns}) FROM STDIN") as copy:
                        for row in source_rows:
                            if table != "offsets" and row[0] != wiki:
                                raise ValueError("source contains another wiki")
                            _add(digest, row)
                            copy.write_row((wiki, source_cluster, *row) if table == "offsets" else row)
                            count += 1
                    actual, seen = hashlib.sha256(), 0
                    selected = columns if table != "offsets" else "topic,partition,next_offset"
                    with db.cursor(name=f"migration_verify_{table}") as cursor:
                        cursor.execute(f"SELECT {selected} FROM {table} WHERE wiki=%s ORDER BY {order}", (wiki,))
                        for row in cursor:
                            _add(actual, row)
                            seen += 1
                    if count != seen or digest.digest() != actual.digest():
                        raise ValueError("migration verification failed")
                    result[table] = {"count": count, "sha256": digest.hexdigest()}
                if result["reconciliation_fences"]["count"] == 0:
                    db.execute("INSERT INTO reconciliation_fences(wiki,frontier,query_start,query_end) VALUES(%s,%s,%s,%s)", (wiki, tx, scope, tx))
                    db.execute("UPDATE state SET generation=generation+1 WHERE wiki=%s", (wiki,))
            return result
