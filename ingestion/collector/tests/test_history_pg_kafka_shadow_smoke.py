"""The ephemeral EKS smoke job may connect only to its local synthetic database."""

import pytest

from ingestion.collector.app.history_pg_kafka_shadow_smoke import validate_shadow_dsn


def test_rejects_nonlocal_or_nonshadow_databases():
    assert validate_shadow_dsn('postgresql://postgres@127.0.0.1:5432/wikipulse_shadow_test')
    for dsn in ('postgresql://postgres@db:5432/wikipulse_shadow_test',
                'postgresql://postgres@127.0.0.1:5432/continuity',
                'postgresql://postgres@127.0.0.1:5433/wikipulse_shadow_test'):
        with pytest.raises(ValueError):
            validate_shadow_dsn(dsn)


def test_shadow_failure_identifies_phase_without_exposing_connection(monkeypatch, capsys):
    from ingestion.collector.app.history_pg_kafka_shadow_smoke import main

    monkeypatch.setenv('HISTORY_PG_DSN', 'postgresql://secret@not-local/other')
    assert main() == 1
    error = capsys.readouterr().err
    assert 'configuration' in error and 'ValueError' in error
    assert 'secret' not in error and 'not-local' not in error
