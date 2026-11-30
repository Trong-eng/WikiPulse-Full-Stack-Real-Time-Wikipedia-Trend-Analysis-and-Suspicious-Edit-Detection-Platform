import logging
import re
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest


@pytest.fixture(autouse=True)
def restore_root_logging_after_api_tests():
    root = logging.getLogger()
    original_handlers, original_level = root.handlers[:], root.level
    yield
    for handler in root.handlers:
        if handler not in original_handlers:
            handler.close()
    root.handlers, root.level = original_handlers, original_level


@pytest.fixture
def settings():
    return SimpleNamespace(
        cassandra_host="cassandra",
        cassandra_port=9042,
        cassandra_keyspace="wikipulse",
        pipeline_mode="REPLAY",
        wiki_allowlist=("enwiki", "viwiki"),
    )


@pytest.fixture
def activity_row():
    return {
        "wiki": "enwiki",
        "window_start": datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
        "window_end": datetime(2026, 1, 1, 0, 1, tzinfo=timezone.utc),
        "event_count": 5,
        "edit_count": 3,
        "new_page_count": 2,
        "anonymous_edit_count": 1,
        "bot_edit_count": 1,
        "updated_at": datetime(2026, 1, 1, 0, 2, tzinfo=timezone.utc),
    }


@pytest.fixture
def trend_row():
    """One row as the W2-LINH-01 trends DataFrame emits it (naive UTC from Spark)."""
    return {
        "wiki": "enwiki",
        "page_key": "10",
        "page_title": "Example page",
        "namespace": 0,
        "window_start": datetime(2026, 1, 1, 0, 0),
        "window_end": datetime(2026, 1, 1, 0, 5),
        "edit_count": 4,
        "unique_editors": 3,
        "abs_byte_delta": 1890,
        "trend_score": 0.12475,
        "updated_at": datetime(2026, 1, 1, 0, 6),
    }


@pytest.fixture
def suspicious_row():
    return {
        "wiki": "enwiki",
        "event_id": "fixture-004",
        "page_key": "10",
        "page_title": "Example page",
        "bucket_start": datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
        "event_time": datetime(2026, 1, 1, 0, 0, 30, tzinfo=timezone.utc),
        "updated_at": datetime(2026, 1, 1, 0, 1, tzinfo=timezone.utc),
        "revision_new": 1004,
        "byte_delta": -1200,
        "is_anonymous": False,
        "is_bot": False,
        "risk_score": 30,
        "risk_reasons": ["LARGE_DELETION"],
    }


@pytest.fixture
def event_row():
    return {
        "event_id": "fixture-004",
        "wiki": "enwiki",
        "event_time": datetime(2026, 1, 1, 0, 0, 30, tzinfo=timezone.utc),
        "page_key": "10",
        "page_title": "Example page",
        "namespace": 0,
        "event_type": "edit",
        "revision_old": 1003,
        "revision_new": 1004,
        "length_old": 5000,
        "length_new": 3800,
        "byte_delta": -1200,
        "is_anonymous": False,
        "is_bot": False,
        "is_minor": False,
        "risk_score": 30,
        "risk_reasons": ["LARGE_DELETION"],
        "pipeline_version": "0.2.0",
        "processed_at": datetime(2026, 1, 1, 0, 1, tzinfo=timezone.utc),
    }


class FakeResult(list):
    def one(self):
        return self[0] if self else None


# Contract v0.2 tables: (partition key, clustering key, clustering descending).
SERVING_TABLES = {
    "page_trends_by_window": (("wiki", "window_start"), ("page_key",), False),
    "trend_windows_by_wiki": (("wiki",), ("window_start",), True),
    "page_trends_by_duration": (("wiki", "duration_minutes", "window_start"), ("page_key",), False),
    "trend_windows_by_duration": (("wiki", "duration_minutes"), ("window_start",), True),
    "page_activity_by_minute": (("wiki", "page_key", "event_day"), ("window_start",), False),
    "suspicious_edits_by_bucket": (("wiki", "bucket_start"), ("event_id",), False),
    "suspicious_buckets_by_wiki": (("wiki",), ("bucket_start",), True),
    "events_by_id": (("event_id",), (), False),
}
CONDITION = re.compile(r"(\w+)\s*(=|<=|>=|<|>)\s*\?")


class CassandraBoundary:
    """Cassandra's external connection boundary, retaining key/INSERT semantics."""

    def __init__(self):
        self.rows = {}
        self.tables = {name: {} for name in SERVING_TABLES}
        self.reads = []
        self.connect_failures = 0
        self.query_failure = False
        self.clusters = []
        self.schema_statements = []

    def cluster(self, contact_points, port, **kwargs):
        assert contact_points == ["cassandra"]
        assert port == 9042
        cluster = FakeCluster(self)
        self.clusters.append(cluster)
        return cluster


class FakeCluster:
    def __init__(self, boundary):
        self.boundary = boundary
        self.closed = False

    def connect(self, keyspace=None):
        if self.boundary.connect_failures:
            self.boundary.connect_failures -= 1
            raise ConnectionError("Cassandra unavailable")
        return FakeSession(self.boundary, keyspace)

    def shutdown(self):
        self.closed = True


class FakeSession:
    def __init__(self, boundary, keyspace):
        self.boundary = boundary
        self.keyspace = keyspace

    def set_keyspace(self, keyspace):
        self.keyspace = keyspace

    def prepare(self, statement):
        return statement

    def execute(self, statement, parameters=None):
        if self.boundary.query_failure:
            raise ConnectionError("Cassandra unavailable")
        normalized = " ".join(statement.split()).lower()
        if normalized.startswith("create "):
            self.boundary.schema_statements.append(statement)
            return FakeResult()
        if "from system.local" in normalized:
            return FakeResult([SimpleNamespace(release_version="4.1")])
        assert "allow filtering" not in normalized
        table = re.search(r"(?:into|from) (\w+)", normalized).group(1)
        if table in SERVING_TABLES:
            return self.serving_table(table, statement, parameters)
        if normalized.startswith("insert into"):
            columns = statement.split("(", 1)[1].split(")", 1)[0]
            row = dict(zip((column.strip() for column in columns.split(",")), parameters))
            assert set(row) == {
                "wiki",
                "window_start",
                "window_end",
                "event_count",
                "edit_count",
                "new_page_count",
                "anonymous_edit_count",
                "bot_edit_count",
                "updated_at",
            }
            self.boundary.rows[(row["wiki"], row["window_start"])] = row
            return FakeResult()
        assert "allow filtering" not in normalized
        assert "where wiki = ?" in normalized
        wiki = parameters[0]
        selected = [row for row in self.boundary.rows.values() if row["wiki"] == wiki]
        if "window_start >= ?" in normalized and "window_start < ?" in normalized:
            selected = [
                row for row in selected
                if utc_value(parameters[1]) <= utc_value(row["window_start"]) < utc_value(parameters[2])
            ]
        if "window_start = ?" in normalized:
            selected = [
                row
                for row in selected
                if utc_value(row["window_start"]) == utc_value(parameters[1])
            ]
        selected.sort(key=lambda row: utc_value(row["window_start"]), reverse=True)
        selected = selected[: parameters[-1]]
        return FakeResult([SimpleNamespace(**row) for row in selected])

    def serving_table(self, table, statement, parameters):
        """Upsert by primary key; reads must restrict the full partition key, like CQL."""
        partition, clustering, descending = SERVING_TABLES[table]
        rows = self.boundary.tables[table]
        if statement.lstrip().lower().startswith("insert"):
            columns = [c.strip() for c in statement.split("(", 1)[1].split(")", 1)[0].split(",")]
            row = dict(zip(columns, parameters))
            rows[tuple(key_value(row[c]) for c in partition + clustering)] = row
            return FakeResult()
        self.boundary.reads.append(table)
        columns = [c.strip() for c in statement.split("SELECT", 1)[1].split("FROM", 1)[0].split(",")]
        where = statement.split("WHERE", 1)[1].split("LIMIT", 1)[0]
        conditions = CONDITION.findall(where)
        values = list(parameters)
        assert [name for name, op in conditions if op == "="][: len(partition)] == list(partition)
        compare = {
            "=": lambda a, b: a == b, "<=": lambda a, b: a <= b, ">=": lambda a, b: a >= b,
            "<": lambda a, b: a < b, ">": lambda a, b: a > b,
        }
        selected = list(rows.values())
        for name, op in conditions:
            wanted = key_value(values.pop(0))
            selected = [row for row in selected if compare[op](key_value(row[name]), wanted)]
        if clustering:
            selected.sort(key=lambda row: key_value(row[clustering[0]]), reverse=descending)
        if "LIMIT" in statement:
            selected = selected[: values.pop(0)]
        return FakeResult(
            [SimpleNamespace(**{c: stored(row.get(c)) for c in columns}) for row in selected]
        )


def key_value(value):
    return utc_value(value) if isinstance(value, datetime) else value


def stored(value):
    """Return what cassandra-driver returns: naive UTC timestamps, None for an empty set."""
    if isinstance(value, datetime):
        return utc_value(value).replace(tzinfo=None)
    if isinstance(value, (list, set, tuple)):
        return sorted(value) or None
    return value


def utc_value(value):
    return (
        value.replace(tzinfo=timezone.utc)
        if value.tzinfo is None
        else value.astimezone(timezone.utc)
    )


@pytest.fixture
def cassandra_boundary(monkeypatch):
    from wikipulse_core import serving

    boundary = CassandraBoundary()
    monkeypatch.setattr(serving, "Cluster", boundary.cluster)
    monkeypatch.setattr(serving, "_execute_concurrent", lambda session, statement, parameters: [
        session.execute(statement, values) for values in parameters
    ])
    return boundary
