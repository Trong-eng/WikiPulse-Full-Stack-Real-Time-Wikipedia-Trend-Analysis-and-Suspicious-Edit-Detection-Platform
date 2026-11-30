"""Read continuity from PostgreSQL using one read-only snapshot per response."""

from ingestion.collector.app.history_continuity import ContinuityStore


class PostgresUnavailable(Exception):
    """Hide connection details and credentials from the HTTP layer."""


class _ReadConnection:
    def __init__(self, dsn):
        try:
            import psycopg

            self._driver = psycopg
            self._connection = psycopg.connect(dsn, autocommit=True, connect_timeout=5)
            self._connection.execute("SET statement_timeout = '30s'")
            self._connection.execute("SET lock_timeout = '3s'")
        except Exception as exc:
            if hasattr(self, '_connection'):
                self._connection.close()
            raise PostgresUnavailable() from exc

    @property
    def in_transaction(self):
        return self._connection.info.transaction_status != self._driver.pq.TransactionStatus.IDLE

    def execute(self, sql, parameters=()):
        if sql == 'BEGIN':
            sql = 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY'
        else:
            sql = sql.replace('?', '%s')
        try:
            return self._connection.execute(sql, parameters)
        except self._driver.Error as exc:
            raise PostgresUnavailable() from exc

    def __enter__(self):
        return self

    def __exit__(self, exc_type, *_):
        if self.in_transaction:
            try:
                self._connection.execute('ROLLBACK' if exc_type else 'COMMIT')
            except self._driver.Error as exc:
                raise PostgresUnavailable() from exc

    def close(self):
        self._connection.close()


class PostgresContinuityStore(ContinuityStore):
    """Reuse the SQLite reader's identical segmentation and calendar rules."""

    def __init__(self, dsn):
        self.readonly = True
        self.lock = None
        self.db = _ReadConnection(dsn)
        try:
            identity = self.db.execute("SELECT application,schema_version FROM continuity_schema_meta "
                                       "WHERE singleton=true").fetchone()
            if identity != ('wikipulse-continuity', 2):
                raise PostgresUnavailable()
        except Exception:
            self.db.close()
            raise PostgresUnavailable() from None

    def _revisions(self, wiki, start, end):
        # PostgreSQL SUM(bigint) produces numeric; HTTP schema requires int.
        return int(super()._revisions(wiki, start, end))
