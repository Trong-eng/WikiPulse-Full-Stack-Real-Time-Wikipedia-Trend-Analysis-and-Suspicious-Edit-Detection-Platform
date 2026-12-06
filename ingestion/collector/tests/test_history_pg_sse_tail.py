import json
from datetime import datetime, timezone

import pytest


def payload(source, offset, stamp, *, revision=None):
    meta = {'topic': f'{source}.mediawiki.recentchange', 'partition': 0, 'offset': offset,
            'dt': datetime.fromtimestamp(stamp, timezone.utc).isoformat()}
    event = {'meta': meta, 'wiki': 'enwiki', 'type': 'log', 'collector_version': 'live-test'}
    if revision is not None:
        event.update(type='edit', revision={'new': revision}, timestamp=100, page_id=9)
    return json.dumps(event)


def test_tail_proof_requires_contiguous_offsets_from_both_origins():
    from ingestion.collector.app.history_pg_sse_tail import SourceTailRecords

    records = SourceTailRecords('enwiki')
    for source in ('codfw', 'eqiad'):
        records.add(payload(source, 10, 99))
        records.add(payload(source, 12, 102))
    records.add(payload('codfw', 11, 100.5, revision=42))
    assert records.prove(100, 101) is None
    records.add(payload('eqiad', 11, 100.5))
    result = records.prove(100, 101)
    assert result is not None
    anchors, revisions = result
    assert set(anchors) == {'codfw.mediawiki.recentchange', 'eqiad.mediawiki.recentchange'}
    assert revisions == [{'revision_id': 42, 'event_time': 100, 'event_type': 'edit', 'page_id': 9}]


def test_empty_tail_and_revision_out_of_source_position():
    from ingestion.collector.app.history_pg_sse_tail import SourceTailRecords

    records = SourceTailRecords('enwiki')
    for source in ('codfw', 'eqiad'):
        records.add(payload(source, 10, 99))
        records.add(payload(source, 11, 102))
    assert records.prove(100, 101)[1] == []
    records.add(payload('codfw', 12, 100.5, revision=42))
    assert records.prove(100, 101) is None


def test_eqiad_fallback_requires_only_the_missing_right_anchor():
    from ingestion.collector.app.history_pg_sse_tail import SourceTailRecords

    records = SourceTailRecords('enwiki')
    records.add(payload('codfw', 10, 99))
    records.add(payload('codfw', 11, 100.5, revision=42))
    records.add(payload('codfw', 12, 102))
    assert records.prove(100, 101, allow_eqiad_tail=True) is None
    records.add(payload('eqiad', 20, 99))
    assert records.prove(100, 101) is None
    anchors, revisions = records.prove(100, 101, allow_eqiad_tail=True)
    assert anchors == {'codfw.mediawiki.recentchange': [10, 12], 'eqiad.mediawiki.recentchange': [20, None]}
    assert [row['revision_id'] for row in revisions] == [42]
    records.add(payload('eqiad', 22, 100.5))
    assert records.prove(100, 101, allow_eqiad_tail=True) is None


def test_changed_or_conflicting_origin_is_rejected():
    from ingestion.collector.app.history_pg_sse_tail import SourceTailError, SourceTailRecords

    records = SourceTailRecords('enwiki')
    records.add(payload('codfw', 10, 99))
    with pytest.raises(SourceTailError):
        records.add(payload('codfw', 10, 99, revision=42))
    with pytest.raises(SourceTailError):
        records.add(payload('unexpected', 10, 99))


def test_database_identity_has_to_match_ledger_and_exact_gap_can_use_recentchanges(monkeypatch):
    from ingestion.collector.app import history_pg_sse_tail as tail

    source = dict(source='https://example.test/sse', broker='fixture:9092', topic='raw', run_id='test')
    identity = tail._identity(**source)
    verifier = tail.SourceTailVerifier(None, 'enwiki', 'fixture.sqlite', source, None)
    monkeypatch.setattr(tail, 'read_observed_gaps', lambda *args, **kwargs: {'gaps': [
        {'start': '1970-01-01T00:01:40+00:00', 'end': '1970-01-01T00:01:50+00:00',
         'cause': 'sse_eof'},
    ]})
    assert verifier._verify(100, 'epoch', 99, {}, 'different', 500) == 'tail_source_identity'
    assert verifier._verify(100, 'epoch', 99, {}, identity, 500) is None
