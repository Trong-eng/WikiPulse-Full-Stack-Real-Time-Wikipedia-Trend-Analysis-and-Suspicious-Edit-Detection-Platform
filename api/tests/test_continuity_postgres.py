"""Optional real PostgreSQL contract tests; use a disposable database only."""

import json
import os
import uuid
from urllib.parse import quote

import pytest

from api.tests.test_continuity import (
    END,
    NOW,
    ROUTES,
    START,
    TX,
    assert_error,
    client,
    get,
    revision,
)


@pytest.fixture
def sqlite_database(tmp_path):
    from ingestion.collector.app.history_continuity import ContinuityStore

    path = tmp_path / 'continuity.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', START, TX, [revision(1, '2026-10-31T23:30:00Z')])
        store.observe('enwiki', [revision(2, '2026-11-01T00:00:30Z')], 'sse')
    return path


@pytest.fixture
def pg_dsn():
    dsn = os.environ.get('WIKIPULSE_TEST_POSTGRES_DSN')
    if not dsn:
        pytest.skip('WIKIPULSE_TEST_POSTGRES_DSN is not configured')
    psycopg = pytest.importorskip('psycopg')
    schema = 'test_' + uuid.uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as connection:
        connection.execute(f'CREATE SCHEMA {schema}')
        try:
            connection.execute(f'SET search_path TO {schema}')
            from ingestion.collector.app.history_continuity import _seconds
            from ingestion.collector.app.history_pg_jobs import Coordinator

            Coordinator(connection).initialize()
            connection.execute('INSERT INTO state VALUES (%s,%s,%s,%s,%s)',
                               ('enwiki', _seconds(START), _seconds(TX), 2, 1))
            for rid, stamp in ((1, '2026-10-31T23:30:00Z'), (2, '2026-11-01T00:00:30Z')):
                sec = _seconds(stamp)
                connection.execute('INSERT INTO revisions VALUES (%s,%s,%s,%s,%s)',
                                   ('enwiki', rid, sec, 7, 1))
                connection.execute('INSERT INTO minutes VALUES (%s,%s,%s)', ('enwiki', int(sec // 60) * 60, 1))
            yield dsn + ('&' if '?' in dsn else '?') + 'options=' + quote(f'-csearch_path={schema}')
        finally:
            connection.execute('SET search_path TO public')
            connection.execute(f'DROP SCHEMA {schema} CASCADE')


@pytest.mark.parametrize('route', ROUTES)
def test_postgres_matches_existing_sqlite_http_contract(monkeypatch, settings, sqlite_database, pg_dsn, route):
    monkeypatch.delenv('HISTORY_CONTINUITY_POSTGRES_DSN', raising=False)
    with client(monkeypatch, settings, json.dumps({'enwiki': str(sqlite_database)})) as sqlite:
        expected = get(sqlite, route)
        assert expected.status_code == 200, expected.text
    monkeypatch.setenv('HISTORY_CONTINUITY_POSTGRES_DSN', pg_dsn)
    with client(monkeypatch, settings, None) as postgres:
        actual = get(postgres, route)
        assert actual.status_code == 200, actual.text
        assert actual.json() == expected.json()


@pytest.mark.parametrize('route', ROUTES)
def test_postgres_fence_returns_503_without_disclosing_dsn(monkeypatch, settings, pg_dsn, route):
    import psycopg

    monkeypatch.setenv('HISTORY_CONTINUITY_POSTGRES_DSN', pg_dsn)
    with client(monkeypatch, settings, None) as postgres:
        assert get(postgres, route).status_code == 200
    with psycopg.connect(pg_dsn) as connection:
        connection.execute('INSERT INTO reconciliation_fences VALUES (%s,%s,%s,%s)', ('enwiki', 1, 1, 2))
    with client(monkeypatch, settings, None) as postgres:
        response = get(postgres, route)
        assert_error(response, 503, 'DEPENDENCY_UNAVAILABLE')
        assert pg_dsn not in response.text


def test_postgres_read_pins_one_snapshot_across_concurrent_commit(pg_dsn, monkeypatch):
    import psycopg

    from api.app.continuity_postgres import PostgresContinuityStore
    from ingestion.collector.app.history_continuity import _seconds

    with PostgresContinuityStore(pg_dsn) as reader:
        state = reader._state

        def commit_during_read(wiki):
            result = state(wiki)
            stamp = _seconds('2026-11-01T00:01:30Z')
            with psycopg.connect(pg_dsn) as writer:
                writer.execute('INSERT INTO revisions VALUES (%s,%s,%s,%s,%s)', ('enwiki', 3, stamp, 7, 2))
                writer.execute('INSERT INTO minutes VALUES (%s,%s,%s)', ('enwiki', int(stamp // 60) * 60, 1))
                writer.execute('UPDATE state SET generation=generation+1 WHERE wiki=%s', ('enwiki',))
            return result

        monkeypatch.setattr(reader, '_state', commit_during_read)
        result = reader.read('enwiki', START, END, NOW)
        assert result['revision_count'] == 2
        assert result['generation'] == 2
    with PostgresContinuityStore(pg_dsn) as reader:
        result = reader.read('enwiki', START, END, NOW)
        assert result['revision_count'] == 3
        assert result['generation'] == 3


def test_unavailable_postgres_is_503_and_never_exposes_dsn(monkeypatch, settings):
    dsn = 'postgresql://private-secret:secret@127.0.0.1:1/absent?connect_timeout=1'
    monkeypatch.setenv('HISTORY_CONTINUITY_POSTGRES_DSN', dsn)
    with client(monkeypatch, settings, None) as postgres:
        response = get(postgres)
        assert_error(response, 503, 'DEPENDENCY_UNAVAILABLE')
        assert 'private-secret' not in response.text
        assert 'secret' not in response.text


def test_postgres_unknown_wiki_returns_404(monkeypatch, settings, pg_dsn):
    monkeypatch.setenv('HISTORY_CONTINUITY_POSTGRES_DSN', pg_dsn)
    with client(monkeypatch, settings, None) as postgres:
        assert_error(get(postgres, wiki='viwiki'), 404, 'HISTORY_NOT_FOUND')


def test_both_backends_are_rejected_without_exposing_credentials(monkeypatch, settings, sqlite_database, pg_dsn):
    monkeypatch.setenv('HISTORY_CONTINUITY_POSTGRES_DSN', pg_dsn)
    with client(monkeypatch, settings, json.dumps({'enwiki': str(sqlite_database)})) as postgres:
        response = get(postgres)
        assert_error(response, 503, 'DEPENDENCY_UNAVAILABLE')
        assert pg_dsn not in response.text


@pytest.mark.parametrize('route', ROUTES)
def test_postgres_wrong_schema_identity_fails_closed(monkeypatch, settings, pg_dsn, route):
    import psycopg

    with psycopg.connect(pg_dsn) as connection:
        connection.execute("UPDATE continuity_schema_meta SET schema_version=1 WHERE singleton=true")
    monkeypatch.setenv('HISTORY_CONTINUITY_POSTGRES_DSN', pg_dsn)
    with client(monkeypatch, settings, None) as postgres:
        assert_error(get(postgres, route), 503, 'DEPENDENCY_UNAVAILABLE')


def test_postgres_reader_limits_statement_and_lock_wait(pg_dsn):
    from api.app.continuity_postgres import PostgresContinuityStore

    with PostgresContinuityStore(pg_dsn) as reader:
        assert reader.db.execute('SHOW statement_timeout').fetchone()[0] == '30s'
        assert reader.db.execute('SHOW lock_timeout').fetchone()[0] == '3s'


def test_postgres_statement_timeout_maps_to_503(monkeypatch, settings, pg_dsn):
    from api.app.continuity_postgres import PostgresContinuityStore

    def slow_state(store, wiki):
        store.db.execute("SET statement_timeout = '50ms'")
        store.db.execute('SELECT pg_sleep(1)')

    monkeypatch.setattr(PostgresContinuityStore, '_state', slow_state)
    monkeypatch.setenv('HISTORY_CONTINUITY_POSTGRES_DSN', pg_dsn)
    with client(monkeypatch, settings, None) as postgres:
        response = get(postgres)
        assert_error(response, 503, 'DEPENDENCY_UNAVAILABLE')
        assert pg_dsn not in response.text
