from datetime import datetime, timezone

from ingestion.collector.app.history_ack_retention import combine_proofs
from ingestion.collector.app.history_live_observations import LiveObservations, _identity


IDENTITY = dict(source='https://example.invalid/sse', broker='synthetic:9092', topic='raw', run_id='test')
SOURCE = _identity(**IDENTITY)
BASE = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()


def proof(before, offset, pinned=()):
    return (BASE + before, SOURCE, ['instance', 'cluster', 'topic-id', 'raw'], {'0': offset}, list(pinned))


def test_pruning_preserves_unresolved_range_and_ack_boundaries(tmp_path):
    with LiveObservations(tmp_path / 'ledger.sqlite', **IDENTITY, ack_telemetry=True) as ledger:
        start, current = 'a' * 32, 'b' * 32
        rows = [(start, 1, 1), (start, 2, 2), (start, 3, 3), (start, 4, 4), (start, 5, 5),
                (current, 6, 6), (current, 7, 7), (current, 8, 8), (current, 9, 9), (current, 10, 10)]
        with ledger.db:
            for epoch, stamp, offset in rows:
                timestamp = datetime.fromtimestamp(BASE + stamp, timezone.utc).isoformat()
                ledger.db.execute('INSERT INTO ack_prefix VALUES(?,?,?,?,?,?)',
                                  (epoch, f'{offset:032x}', timestamp, timestamp, None, f'{{"0":{offset}}}'))
        # viwiki has only committed before second 8, and has a pinned earlier ACK.
        boundary = combine_proofs(proof(10, 10), proof(8, 6, (3,)), expected_identity=SOURCE)
        after, scanned, removed = ledger.prune_ack_prefix(boundary)
        assert (after, scanned, removed) == (10, 10, 2)
        assert [row[0] for row in ledger.db.execute('SELECT rowid FROM ack_prefix ORDER BY rowid')] == [
            1, 3, 5, 6, 7, 8, 9, 10,
        ]
        next_boundary = combine_proofs(proof(11, 11), proof(11, 11, (3,)), expected_identity=SOURCE)
        assert ledger.prune_ack_prefix(next_boundary)[-1] == 3
        assert [row[0] for row in ledger.db.execute('SELECT rowid FROM ack_prefix ORDER BY rowid')] == [1, 3, 5, 6, 10]


def test_prune_requires_both_wikis_and_same_source():
    assert combine_proofs(proof(10, 10), None, expected_identity=SOURCE) is None
    assert combine_proofs(proof(10, 10), proof(10, 10), expected_identity='other') is None
    different = list(proof(10, 10))
    different[2] = ['viwiki-instance', 'cluster', 'topic-id', 'raw']
    assert combine_proofs(proof(10, 10), different, expected_identity=SOURCE) is not None
    different[2] = ['instance', 'cluster', 'different-topic-id', 'raw']
    assert combine_proofs(proof(10, 10), different, expected_identity=SOURCE) is None
