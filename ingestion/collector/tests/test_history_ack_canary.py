"""Fake-only lifecycle tests; never contact a real broker or source."""
import sqlite3
from types import SimpleNamespace

import pytest

from ingestion.collector.app.history_ack_canary import _summary, run_canary


class Admin:
    def __init__(self, fail=False):
        self.created = []
        self.fail = fail
    def list_topics(self):
        return {'wikipedia.recentchange.raw'}
    def create_topics(self, topics, **kwargs):
        if self.fail:
            raise RuntimeError('private broker error')
        self.created.extend(topics)
        return SimpleNamespace(topic_errors=[(topics[0].name, 0, None)])
    def delete_topics(self, *args, **kwargs):
        pytest.fail('topic identity is not verified; deletion is forbidden')


def test_unique_topic_bounded_summary_and_no_delete():
    admin = Admin()
    report = run_canary(admin=admin, observe=lambda topic: {'status': 'observed', 'acked': 3, 'marker_count': 3,
                                                            'offset_marker_count': 3})
    assert len(admin.created) == 1
    assert report['topic'].startswith('wikipulse.ack-canary.')
    assert report['status'] == 'observed' and report['acked'] == 3
    assert report['topic_deleted'] is False
    assert report['coverage_proven'] is False
    assert admin.created[0].num_partitions == 1
    assert admin.created[0].replication_factor == 1
    assert admin.created[0].topic_configs['retention.ms'] == '600000'


def test_topic_creation_failure_never_observes_or_deletes():
    admin = Admin(fail=True)
    with pytest.raises(ValueError, match='topic creation failed'):
        run_canary(admin=admin, observe=lambda topic: pytest.fail('source must not start'))


def test_broker_create_error_response_never_starts_source():
    admin = Admin()
    admin.create_topics = lambda topics, **kwargs: SimpleNamespace(topic_errors=[(topics[0].name, 36, 'private')])
    with pytest.raises(ValueError, match='topic creation failed'):
        run_canary(admin=admin, observe=lambda topic: pytest.fail('source must not start'))


@pytest.mark.parametrize('entries', [None, [], [('unrelated', 0, None)], [('unrelated', 0), ('other', 0)],
                                     [('unrelated', False, None)]])
def test_malformed_creation_response_never_starts_source(entries):
    admin = Admin()
    admin.create_topics = lambda topics, **kwargs: SimpleNamespace(topic_errors=entries)
    with pytest.raises(ValueError, match='topic creation failed'):
        run_canary(admin=admin, observe=lambda topic: pytest.fail('source must not start'))


def test_topic_receipts_are_emitted_before_source():
    steps = []
    report = run_canary(admin=Admin(),
                        on_candidate=lambda topic: steps.append(('candidate', topic)),
                        on_created=lambda topic: steps.append(('created', topic)),
                        observe=lambda topic: (steps.append(('observe', topic)) or
                                               {'status': 'observed', 'acked': 1, 'marker_count': 2,
                                                'offset_marker_count': 1}))
    assert steps == [(phase, report['topic']) for phase in ('candidate', 'created', 'observe')]
    assert report['acked'] == 1 and report['marker_count'] == 2


def test_cursor_only_marker_does_not_count_as_kafka_ack():
    with sqlite3.connect(':memory:') as db:
        db.execute('CREATE TABLE ack_prefix (epoch TEXT, vector TEXT)')
        db.execute('INSERT INTO ack_prefix VALUES (?, ?)', ('a' * 32, '{}'))
        summary = _summary(SimpleNamespace(counters=SimpleNamespace(published=0)), SimpleNamespace(db=db), 'a' * 32)
    assert summary == {'status': 'timeout', 'acked': 0, 'marker_count': 1, 'offset_marker_count': 0}


def test_cursor_only_marker_with_ack_after_epoch_close_does_not_claim_observed():
    with sqlite3.connect(':memory:') as db:
        db.execute('CREATE TABLE ack_prefix (epoch TEXT, vector TEXT)')
        db.execute('INSERT INTO ack_prefix VALUES (?, ?)', ('a' * 32, '{}'))
        summary = _summary(SimpleNamespace(counters=SimpleNamespace(published=1)), SimpleNamespace(db=db), 'a' * 32)
    assert summary == {'status': 'timeout', 'acked': 1, 'marker_count': 1, 'offset_marker_count': 0}


def test_offset_marker_counts_only_well_formed_epoch_and_vector():
    with sqlite3.connect(':memory:') as db:
        db.execute('CREATE TABLE ack_prefix (epoch TEXT, vector TEXT)')
        db.execute('INSERT INTO ack_prefix VALUES (?, ?)', ('a' * 32, '{"0":5}'))
        summary = _summary(SimpleNamespace(counters=SimpleNamespace(published=1)), SimpleNamespace(db=db), 'a' * 32)
    assert summary == {'status': 'observed', 'acked': 1, 'marker_count': 1, 'offset_marker_count': 1}


@pytest.mark.parametrize(('epoch', 'vector'), [('bad', '{"0":5}'), ('a' * 32, '{"0":true}'),
                                              ('a' * 32, '{"1":5}'), ('a' * 32, '{"0":0}')])
def test_invalid_epoch_or_vector_is_rejected(epoch, vector):
    with sqlite3.connect(':memory:') as db:
        db.execute('CREATE TABLE ack_prefix (epoch TEXT, vector TEXT)')
        db.execute('INSERT INTO ack_prefix VALUES (?, ?)', (epoch, vector))
        with pytest.raises(ValueError):
            _summary(SimpleNamespace(counters=SimpleNamespace(published=1)), SimpleNamespace(db=db), 'a' * 32)


def test_previous_epoch_marker_cannot_prove_latest_epoch_ack():
    with sqlite3.connect(':memory:') as db:
        db.execute('CREATE TABLE ack_prefix (epoch TEXT, vector TEXT)')
        db.execute('INSERT INTO ack_prefix VALUES (?, ?)', ('a' * 32, '{"0":5}'))
        summary = _summary(SimpleNamespace(counters=SimpleNamespace(published=1)), SimpleNamespace(db=db), 'b' * 32)
    assert summary == {'status': 'timeout', 'acked': 1, 'marker_count': 1, 'offset_marker_count': 0}


@pytest.mark.parametrize('status', ['timeout', 'eof', 'identity_unknown'])
def test_failure_summary_remains_unknown_without_cleanup(status):
    report = run_canary(admin=Admin(), observe=lambda topic: {'status': status, 'acked': 0})
    assert report['status'] == status and report['topic_deleted'] is False
    assert report['coverage_proven'] is False
