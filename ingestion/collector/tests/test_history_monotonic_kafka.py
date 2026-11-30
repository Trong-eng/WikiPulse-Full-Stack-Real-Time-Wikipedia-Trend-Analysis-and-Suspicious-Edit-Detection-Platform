import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.app.history_continuity import ContinuityConflict, ContinuityStore
from ingestion.collector.app.history_monotonic_kafka import (
    BacklogWorker,
    GapRepairWorker,
    LiveAdvanceWorker,
    MonotonicKafkaWriter,
    docker_ack_reader,
    docker_gap_reader,
)

BASE = datetime(2026, 11, 29, 17, tzinfo=timezone.utc)


@pytest.fixture
def store(tmp_path):
    with ContinuityStore(tmp_path / 'canonical.sqlite') as value:
        value.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        value.initialize_kafka_offsets('raw', {0: (None, 10)})
        yield value


def row(revision, seconds, page_id=10):
    return {'wiki': 'enwiki', 'revision_id': revision,
            'event_time': BASE + timedelta(seconds=seconds), 'page_id': page_id}


def test_record_observed_gaps_is_atomic_idempotent_and_never_changes_tx(store):
    from ingestion.collector.app.history_observed_gaps import record_observed_gaps

    MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    first = {'source_proven': False, 'gaps': [
        {'cause': 'sse_eof', 'start': (BASE + timedelta(seconds=10)).isoformat(), 'end': None}]}
    generation = store._state('enwiki')[2]
    assert record_observed_gaps(store, 'enwiki', first) == 1
    assert store._state('enwiki')[2] == generation + 1
    assert record_observed_gaps(store, 'enwiki', first) == 0
    closed = {'source_proven': False, 'gaps': [{**first['gaps'][0],
              'end': (BASE + timedelta(seconds=20)).isoformat()}]}
    assert record_observed_gaps(store, 'enwiki', closed) == 1
    assert store.frontier('enwiki')[1] == BASE
    assert store.db.execute('SELECT count(*) FROM policy2_observed_sse_gaps').fetchone() == (1,)
    changed = {'source_proven': False, 'gaps': [{**closed['gaps'][0],
               'end': (BASE + timedelta(seconds=30)).isoformat()}]}
    with pytest.raises(ValueError):
        record_observed_gaps(store, 'enwiki', changed)
    assert store.db.execute('SELECT end FROM policy2_observed_sse_gaps').fetchone() == (
        (BASE + timedelta(seconds=20)).timestamp(),)
    with pytest.raises(ValueError):
        record_observed_gaps(store, 'enwiki', {'source_proven': False, 'gaps': []})


def test_observed_gap_runner_persists_collector_snapshot(tmp_path, monkeypatch, capsys):
    from ingestion.collector.app import history_observed_gaps_run as runner

    path = tmp_path / 'canonical.sqlite'
    with ContinuityStore(path) as value:
        value.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        value.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(value, 'enwiki', topic='raw', partitions=(0,))
    monkeypatch.setattr(runner, 'docker_observed_gaps_reader', lambda *args, **kwargs: {
        'source_proven': False, 'gaps': [{'cause': 'sse_eof',
            'start': (BASE + timedelta(seconds=10)).isoformat(),
            'end': (BASE + timedelta(seconds=20)).isoformat()}]})
    assert runner.main(['--canonical', str(path), '--wiki', 'enwiki']) == 0
    assert '"gaps_changed": 1' in capsys.readouterr().out
    with ContinuityStore(path, readonly=True) as value:
        assert value.frontier('enwiki')[1] == BASE
        assert value.db.execute('SELECT count(*) FROM policy2_observed_sse_gaps').fetchone() == (1,)


def test_backlog_commits_offsets_without_advancing_frontier(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    writer.apply_kafka([row(1, 1), row(2, 2)], topic='raw', partition=0, start_offset=10, end_offset=12)
    assert store.frontier('enwiki')[1] == BASE
    assert store.kafka_offset('raw', 0) == 12
    assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (2,)


def test_late_revision_keeps_frontier_and_fences_existing_reader(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    writer.apply_kafka([row(1, -1)], topic='raw', partition=0, start_offset=10, end_offset=11)
    assert store.frontier('enwiki')[1] == BASE
    assert store.kafka_offset('raw', 0) == 11
    assert store.db.execute('SELECT count(*) FROM corrections').fetchone() == (1,)
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
    with pytest.raises(ContinuityConflict):
        store.read('enwiki', BASE - timedelta(minutes=1), BASE, BASE)


def test_conflict_persists_without_advancing_offset_or_frontier(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    writer.apply_kafka([row(1, 1, 10)], topic='raw', partition=0, start_offset=10, end_offset=11)
    with pytest.raises(ContinuityConflict):
        writer.apply_kafka([row(1, 1, 11)], topic='raw', partition=0, start_offset=11, end_offset=12)
    assert store.kafka_offset('raw', 0) == 11
    assert store.frontier('enwiki')[1] == BASE
    assert store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)


def test_persisted_guard_blocks_legacy_frontier_rewind(store):
    MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    with pytest.raises(sqlite3.IntegrityError):
        with store.db:
            store.db.execute('UPDATE state SET tx=tx-1 WHERE wiki=?', ('enwiki',))
    assert store.frontier('enwiki')[1] == BASE


def test_two_policy2_writers_share_database_but_exclude_legacy_writer(tmp_path):
    path = tmp_path / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    with ContinuityStore(path, shared_policy2=True) as first, ContinuityStore(path, shared_policy2=True) as second:
        with pytest.raises(ValueError, match='writer already active'):
            ContinuityStore(path)
        one = MonotonicKafkaWriter.install(first, 'enwiki', topic='raw', partitions=(0,))
        two = MonotonicKafkaWriter.install(second, 'enwiki', topic='raw', partitions=(0,))
        one.apply_kafka([row(1, 1)], topic='raw', partition=0, start_offset=10, end_offset=11)
        assert two.kafka_offset('raw', 0) == 11
        assert second.frontier('enwiki')[1] == BASE


def test_shared_policy2_lock_blocks_legacy_across_processes_and_releases_on_exit(tmp_path):
    path = tmp_path / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    code = ("import sys; from ingestion.collector.app.history_continuity import ContinuityStore; "
            "store=ContinuityStore(sys.argv[1],shared_policy2=True); "
            "print('ready',flush=True); sys.stdin.readline(); store.close()")
    process = subprocess.Popen([sys.executable, '-c', code, str(path)], stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        assert process.stdout.readline().strip() == 'ready'
        with pytest.raises(ValueError, match='writer already active'):
            ContinuityStore(path)
        with ContinuityStore(path, shared_policy2=True):
            pass
    finally:
        process.kill()
        process.communicate(timeout=10)
    with ContinuityStore(path):
        pass


def test_restart_retains_offsets_and_deduplicates_page_metadata(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    writer.apply_kafka([row(1, 1, None)], topic='raw', partition=0, start_offset=10, end_offset=11)
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    writer.apply_kafka([row(1, 1, 20)], topic='raw', partition=0, start_offset=11, end_offset=12)
    assert store.db.execute('SELECT page_id,sources FROM revisions').fetchall() == [(20, 4)]
    assert store.db.execute('SELECT count FROM minutes').fetchall() == [(1,)]
    assert store.frontier('enwiki')[1] == BASE


def test_kafka_adds_missing_page_id_before_frontier_without_fence(tmp_path):
    store = ContinuityStore(tmp_path / 'metadata.sqlite')
    store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [row(1, -1, None)])
    store.initialize_kafka_offsets('raw', {0: (None, 10)})
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    writer.apply_kafka([row(1, -1, 20)], topic='raw', partition=0, start_offset=10, end_offset=11)
    assert store.frontier('enwiki')[1] == BASE
    assert store.kafka_offset('raw', 0) == 11
    assert store.db.execute('SELECT page_id FROM revisions').fetchone() == (20,)
    assert store.db.execute('SELECT count FROM minutes').fetchone() == (1,)
    assert store.db.execute('SELECT count(*) FROM corrections').fetchone() == (0,)
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (0,)
    assert store.db.execute('SELECT count(*) FROM policy2_blocks').fetchone() == (0,)


def test_invalid_batch_and_wrong_wiki_do_not_change_checkpoint(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    bad = {**row(1, 1), 'wiki': 'viwiki'}
    with pytest.raises(ValueError):
        writer.apply_kafka([bad], topic='raw', partition=0, start_offset=10, end_offset=11)
    with pytest.raises(ValueError):
        writer.apply_kafka([], topic='raw', partition=False, start_offset=10, end_offset=11)
    assert store.kafka_offset('raw', 0) == 10
    assert store.db.execute('SELECT count(*) FROM revisions').fetchone() == (0,)


def test_backlog_worker_consumes_only_when_ack_is_ahead(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    calls = []

    class Reader:
        def poll_once(self, **kwargs):
            calls.append('poll')
            if writer.kafka_offset('raw', 0) == 11:
                return 0
            writer.apply_kafka([row(1, 1)], topic='raw', partition=0, start_offset=10, end_offset=11)
            return 1

    worker = BacklogWorker(writer, Reader(),
                           ack_reader=lambda: {'epoch': 'a' * 32, 'offsets': {0: 11}},
                           check_identity=lambda: calls.append('identity'))
    assert worker.step() == ('processed', 1)
    assert calls == ['identity', 'poll', 'poll', 'identity']
    assert store.frontier('enwiki')[1] == BASE
    assert worker.step() == ('caught_up', 0)
    assert calls == ['identity', 'poll', 'poll', 'identity', 'identity']


@pytest.mark.parametrize('snapshot', [None, {}, {'epoch': None, 'offsets': {0: 11}},
                                      {'epoch': 'a' * 32, 'offsets': {}},
                                      {'epoch': 'a' * 32, 'offsets': {1: 11}},
                                      {'epoch': 'a' * 32, 'offsets': {0: True}}])
def test_backlog_worker_unknown_never_polls(store, snapshot):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    worker = BacklogWorker(writer, None, ack_reader=lambda: snapshot, check_identity=lambda: None)
    assert worker.step() == ('unknown', 0)
    assert store.kafka_offset('raw', 0) == 10


def test_backlog_worker_recovers_after_observation_unavailable(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    calls = 0
    def ack():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ValueError('collector observations unavailable')
        return {'epoch': 'a' * 32, 'offsets': {0: 11}}
    class Reader:
        def poll_once(self, **kwargs):
            if writer.kafka_offset('raw', 0) == 11:
                return 0
            writer.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=11)
            return 1
    worker = BacklogWorker(writer, Reader(), ack_reader=ack, check_identity=lambda: None)
    assert worker.step() == ('unknown', 0)
    assert store.kafka_offset('raw', 0) == 10 and store.frontier('enwiki')[1] == BASE
    assert worker.step() == ('processed', 1)
    assert store.kafka_offset('raw', 0) == 11 and store.frontier('enwiki')[1] == BASE


def test_backlog_worker_does_not_swallow_unexpected_observation_error(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    def ack():
        raise ValueError('unexpected reader failure')
    worker = BacklogWorker(writer, None, ack_reader=ack, check_identity=lambda: None)
    with pytest.raises(ValueError, match='unexpected reader failure'):
        worker.step()
    assert store.kafka_offset('raw', 0) == 10 and store.frontier('enwiki')[1] == BASE


def test_backlog_worker_combines_small_polls_within_batch_limit(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    calls = []

    class Reader:
        def poll_once(self, **kwargs):
            calls.append(kwargs['max_records'])
            start = writer.kafka_offset('raw', 0)
            if start == 12:
                return 0
            writer.apply_kafka([], topic='raw', partition=0, start_offset=start, end_offset=start + 1)
            return 1

    worker = BacklogWorker(writer, Reader(),
                           ack_reader=lambda: {'epoch': 'a' * 32, 'offsets': {0: 12}},
                           check_identity=lambda: None)
    assert worker.step(max_records=5) == ('processed', 2)
    assert calls == [5, 4, 3]
    assert store.kafka_offset('raw', 0) == 12
    assert store.frontier('enwiki')[1] == BASE


def test_backlog_worker_processes_available_records_beyond_sampled_ack(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))

    class Reader:
        def poll_once(self, **kwargs):
            start = writer.kafka_offset('raw', 0)
            if start == 12:
                return 0
            writer.apply_kafka([], topic='raw', partition=0, start_offset=start, end_offset=start + 1)
            return 1

    worker = BacklogWorker(writer, Reader(),
                           ack_reader=lambda: {'epoch': 'a' * 32, 'offsets': {0: 11}},
                           check_identity=lambda: None)
    assert worker.step(max_records=5) == ('processed', 2)
    assert store.kafka_offset('raw', 0) == 12
    assert store.frontier('enwiki')[1] == BASE


def test_kafka_only_worker_polls_even_when_sampled_ack_is_already_covered(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))

    class Reader:
        def poll_once(self, **kwargs):
            start = writer.kafka_offset('raw', 0)
            if start == 11:
                return 0
            writer.apply_kafka([], topic='raw', partition=0, start_offset=start, end_offset=start + 1)
            return 1

    worker = BacklogWorker(writer, Reader(),
                           ack_reader=lambda: {'epoch': 'a' * 32, 'offsets': {0: 10}},
                           check_identity=lambda: None)
    assert worker.step(max_records=5, follow=True) == ('processed', 1)
    assert store.kafka_offset('raw', 0) == 11
    assert store.frontier('enwiki')[1] == BASE


def test_backlog_batch_supports_bounded_twenty_thousand_records(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))

    class Reader:
        def poll_once(self, **kwargs):
            assert kwargs['max_records'] == 20_000
            return 0

    worker = BacklogWorker(writer, Reader(),
                           ack_reader=lambda: {'epoch': 'a' * 32, 'offsets': {0: 11}},
                           check_identity=lambda: None)
    assert worker.step(max_records=20_000) == ('backlog', 0)
    with pytest.raises(ValueError):
        worker.step(max_records=20_001)
    assert store.frontier('enwiki')[1] == BASE


def test_identity_loss_after_poll_holds_fence(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    checks = iter((True, False))

    def verify():
        if not next(checks):
            raise ValueError('broker identity changed')

    class Reader:
        def poll_once(self, **kwargs):
            writer.apply_kafka([row(1, 1)], topic='raw', partition=0, start_offset=10, end_offset=11)
            return 1

    worker = BacklogWorker(writer, Reader(),
                           ack_reader=lambda: {'epoch': 'a' * 32, 'offsets': {0: 11}},
                           check_identity=verify)
    with pytest.raises(ValueError, match='broker identity changed'):
        worker.step()
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
    assert store.frontier('enwiki')[1] == BASE


def test_docker_ack_reader_validates_observed_vector(monkeypatch):
    import json
    from types import SimpleNamespace

    calls = []
    payload = {'epoch': 'a' * 32, 'offsets': {'0': 11}, 'marker_at': None,
               'recorded_at': None, 'liveness_proven': False}
    def run(args, **kwargs):
        calls.append(args)
        output = 'a' * 64 + ' true started' if args[1] == 'inspect' else json.dumps(payload)
        return SimpleNamespace(stdout=output, returncode=0)

    monkeypatch.setattr('ingestion.collector.app.history_monotonic_kafka.subprocess.run', run)
    snapshot = docker_ack_reader('collector-1', 'reader:local', source='source', broker='broker',
                                 topic='raw', run_id='run')
    assert snapshot['offsets'] == {0: 11}
    assert '--network' in calls[1] and '--volumes-from' in calls[1]
    payload['offsets'] = {'0': True}
    with pytest.raises(ValueError):
        docker_ack_reader('collector-1', 'reader:local', source='source', broker='broker',
                          topic='raw', run_id='run')


def test_docker_historical_ack_reader_supports_closed_epoch_and_no_match(monkeypatch):
    import json
    from types import SimpleNamespace

    from ingestion.collector.app.history_monotonic_kafka import docker_historical_ack_reader

    payload = {'epoch': 'a' * 32, 'offsets': {'0': 11}, 'liveness_proven': False}
    def run(args, **kwargs):
        output = 'a' * 64 + ' true started' if args[1] == 'inspect' else json.dumps(payload)
        return SimpleNamespace(stdout=output, returncode=0)

    monkeypatch.setattr('ingestion.collector.app.history_monotonic_kafka.subprocess.run', run)
    kwargs = dict(source='source', broker='broker', topic='raw', run_id='run', after=BASE.isoformat())
    assert docker_historical_ack_reader('collector-1', 'reader:local', **kwargs)['offsets'] == {0: 11}
    payload = None
    assert docker_historical_ack_reader('collector-1', 'reader:local', **kwargs) is None


def test_docker_gap_reader_keeps_unknown_observations(monkeypatch):
    import json
    from types import SimpleNamespace

    payload = {'gap': None, 'gap_open': False, 'source_proven': False}
    calls = []

    def run(args, **kwargs):
        calls.append(args)
        output = 'a' * 64 + ' true started' if args[1] == 'inspect' else json.dumps(payload)
        return SimpleNamespace(stdout=output, returncode=0)

    monkeypatch.setattr('ingestion.collector.app.history_monotonic_kafka.subprocess.run', run)
    assert docker_gap_reader('collector-1', 'reader:local', source='source', broker='broker',
                             topic='raw', run_id='run') == payload
    assert docker_gap_reader('collector-1', 'reader:local', source='source', broker='broker',
                             topic='raw', run_id='run', after=BASE.isoformat()) == payload
    assert calls[4][-1] == BASE.isoformat()
    payload['source_proven'] = True
    with pytest.raises(ValueError):
        docker_gap_reader('collector-1', 'reader:local', source='source', broker='broker',
                          topic='raw', run_id='run')


def test_docker_reader_rejects_collector_restart_during_snapshot(monkeypatch):
    import json
    from types import SimpleNamespace

    status = iter(['a' * 64 + ' true old', 'a' * 64 + ' true new'])
    payload = {'epoch': 'a' * 32, 'offsets': {'0': 11}, 'liveness_proven': False}

    def run(args, **kwargs):
        output = next(status) if args[1] == 'inspect' else json.dumps(payload)
        return SimpleNamespace(stdout=output, returncode=0)

    monkeypatch.setattr('ingestion.collector.app.history_monotonic_kafka.subprocess.run', run)
    with pytest.raises(ValueError):
        docker_ack_reader('collector-1', 'reader:local', source='source', broker='broker',
                          topic='raw', run_id='run')


def make_gap_worker(store, page, *, offsets=None, gap=None):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    gap = gap or {'cause': 'collector_stopped', 'start': BASE.isoformat(),
                  'end': (BASE + timedelta(seconds=30)).isoformat()}
    return GapRepairWorker(writer, page, ack_reader=lambda: {'epoch': 'a' * 32, 'offsets': offsets or {0: 10}},
                           gap_reader=lambda: {'gap': gap, 'gap_open': False, 'source_proven': False},
                           check_identity=lambda: None)


def test_gap_worker_does_not_query_when_kafka_has_backlog(store):
    class Page:
        def fetch(self, *args):
            pytest.fail('RecentChanges must not be called during backlog')

    worker = make_gap_worker(store, Page(), offsets={0: 11})
    assert worker.step(now=BASE + timedelta(seconds=31)) == 'backlog'
    assert store.frontier('enwiki')[1] == BASE
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (0,)


def test_operator_gap_authorization_is_durable_and_bounded_by_frontier(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    end = BASE + timedelta(minutes=10)
    writer.authorize_gap(BASE, end, now=end + timedelta(seconds=1))
    snapshot = writer.authorized_gap()
    assert snapshot['gap']['cause'] == 'operator_authorized_unknown'
    assert snapshot['gap']['start'] == BASE.isoformat()
    assert snapshot['gap']['end'] == end.isoformat()
    assert store.frontier('enwiki')[1] == BASE
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    assert writer.authorized_gap() == snapshot
    with pytest.raises(ValueError):
        writer.authorize_gap(BASE, end + timedelta(minutes=1), now=end + timedelta(minutes=2))


def test_operator_gap_is_repaired_only_after_kafka_catches_up(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    end = BASE + timedelta(seconds=30)
    writer.authorize_gap(BASE, end, now=end + timedelta(seconds=1))
    ack = {'epoch': 'a' * 32, 'offsets': {0: 11}}
    calls = []

    class Page:
        def fetch(self, wiki, start, stop, cursor):
            calls.append((start, stop))
            return [], None

    worker = GapRepairWorker(writer, Page(), ack_reader=lambda: ack, gap_reader=writer.authorized_gap,
                             check_identity=lambda: None)
    assert worker.step(now=end + timedelta(seconds=1)) == 'backlog'
    assert calls == []
    writer.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=11)
    assert worker.step(now=end + timedelta(seconds=1)) == 'repaired'
    assert calls == [(int(BASE.timestamp() * 1_000_000), int(end.timestamp() * 1_000_000))]
    assert writer.authorized_gap() is None


def test_gap_worker_fetches_from_tx_and_commits_page_id(store):
    class Page:
        def fetch(self, wiki, start, end, cursor):
            assert wiki == 'enwiki' and cursor == ''
            assert start == int(BASE.timestamp() * 1_000_000)
            return [{'wiki': wiki, 'revision_id': 101, 'event_time': start + 1_000_000,
                     'event_type': 'edit', 'page_id': 55}], None

    worker = make_gap_worker(store, Page())
    assert worker.step(now=BASE + timedelta(seconds=31)) == 'repaired'
    assert store.frontier('enwiki')[1] == BASE + timedelta(seconds=30)
    assert store.db.execute('SELECT page_id,sources FROM revisions').fetchall() == [(55, 2)]
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (0,)


def test_gap_deduplicates_revision_already_received_from_kafka(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    writer.apply_kafka([row(101, 1, None)], topic='raw', partition=0, start_offset=10, end_offset=11)
    assert store.frontier('enwiki')[1] == BASE

    class Page:
        def fetch(self, wiki, start, end, cursor):
            return [{'wiki': wiki, 'revision_id': 101, 'event_time': start + 1_000_000,
                     'event_type': 'edit', 'page_id': 55}], None

    worker = make_gap_worker(store, Page(), offsets={0: 11})
    assert worker.step(now=BASE + timedelta(seconds=31)) == 'repaired'
    assert store.frontier('enwiki')[1] == BASE + timedelta(seconds=30)
    assert store.db.execute('SELECT revision_id,page_id,sources FROM revisions').fetchall() == [(101, 55, 6)]
    assert store.db.execute('SELECT count FROM minutes').fetchall() == [(1,)]
    assert store.kafka_offset('raw', 0) == 11


@pytest.mark.parametrize('wiki', ['enwiki', 'viwiki'])
def test_demo_backlog_gap_restart_and_page_id_together(tmp_path, wiki):
    path = tmp_path / f'{wiki}.sqlite'
    end = BASE + timedelta(seconds=30)
    now = end + timedelta(seconds=1)
    calls = []
    gap = {'gap': {'cause': 'sse_transport_error', 'start': BASE.isoformat(),
                   'end': end.isoformat()}, 'gap_open': False, 'source_proven': False}

    class Page:
        def fetch(self, source_wiki, start, stop, cursor):
            calls.append((source_wiki, start, stop))
            if len(calls) == 1:
                raise TimeoutError('temporary failure')
            return [{'wiki': source_wiki, 'revision_id': 101, 'event_time': start + 1_000_000,
                     'event_type': 'edit', 'page_id': 55}], None

    page = Page()
    ack = {'epoch': 'a' * 32, 'offsets': {0: 11}}
    with ContinuityStore(path) as store:
        store.bootstrap(wiki, BASE - timedelta(days=1), BASE, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        writer = MonotonicKafkaWriter.install(store, wiki, topic='raw', partitions=(0,))
        worker = GapRepairWorker(writer, page, ack_reader=lambda: ack, gap_reader=lambda: gap,
                                 check_identity=lambda: None)
        assert worker.step(now=now) == 'backlog'
        assert calls == [] and store.frontier(wiki)[1] == BASE
        writer.apply_kafka([{'wiki': wiki, 'revision_id': 101,
                             'event_time': BASE + timedelta(seconds=1), 'page_id': None}],
                           topic='raw', partition=0, start_offset=10, end_offset=11)
        with pytest.raises(TimeoutError):
            worker.step(now=now)
        assert store.frontier(wiki)[1] == BASE

    with ContinuityStore(path) as store:
        writer = MonotonicKafkaWriter.install(store, wiki, topic='raw', partitions=(0,))
        worker = GapRepairWorker(writer, page, ack_reader=lambda: ack, gap_reader=lambda: gap,
                                 check_identity=lambda: None)
        assert worker.step(now=now) == 'repaired'
        assert store.frontier(wiki)[1] == end
        assert calls == [(wiki, int(BASE.timestamp() * 1_000_000),
                          int(end.timestamp() * 1_000_000))] * 2
        assert store.db.execute('SELECT revision_id,page_id,sources FROM revisions').fetchall() == [(101, 55, 6)]
        assert store.db.execute('SELECT count FROM minutes').fetchall() == [(1,)]
        assert store.kafka_offset('raw', 0) == 11


def test_gap_commit_persists_conflict_if_kafka_inserts_after_preflight(tmp_path, monkeypatch):
    path = tmp_path / 'canonical.sqlite'
    frontier = BASE + timedelta(microseconds=500_000)
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), frontier, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    with ContinuityStore(path, shared_policy2=True) as repair_store, \
            ContinuityStore(path, shared_policy2=True) as kafka_store:
        repair_writer = MonotonicKafkaWriter.install(repair_store, 'enwiki', topic='raw', partitions=(0,))
        kafka_writer = MonotonicKafkaWriter.install(kafka_store, 'enwiki', topic='raw', partitions=(0,))
        gap = {'cause': 'collector_stopped', 'start': frontier.isoformat(),
               'end': (BASE + timedelta(seconds=30)).isoformat()}

        class Page:
            def fetch(self, wiki, start, end, cursor):
                return [{'wiki': wiki, 'revision_id': 101, 'event_time': start + 1_000_000,
                         'event_type': 'edit', 'page_id': 55}], None

        repair = GapRepairWorker(repair_writer, Page(),
                                 ack_reader=lambda: {'epoch': 'a' * 32, 'offsets': {0: 10}},
                                 gap_reader=lambda: {'gap': gap, 'gap_open': False, 'source_proven': False},
                                 check_identity=lambda: None)
        original = repair._preflight
        def race(rows):
            original(rows)
            kafka_writer.apply_kafka([row(101, 2, 55)], topic='raw', partition=0, start_offset=10, end_offset=11)
        monkeypatch.setattr(repair, '_preflight', race)
        with pytest.raises(ContinuityConflict):
            repair.step(now=BASE + timedelta(seconds=31))
        assert repair_store.frontier('enwiki')[1] == frontier
        assert repair_store.db.execute('SELECT count(*) FROM conflicts').fetchone() == (1,)
        assert repair_store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


def test_gap_commit_rechecks_late_revision_block_atomically(tmp_path, monkeypatch):
    path = tmp_path / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    with ContinuityStore(path, shared_policy2=True) as repair_store, \
            ContinuityStore(path, shared_policy2=True) as kafka_store:
        repair_writer = MonotonicKafkaWriter.install(repair_store, 'enwiki', topic='raw', partitions=(0,))
        kafka_writer = MonotonicKafkaWriter.install(kafka_store, 'enwiki', topic='raw', partitions=(0,))
        gap = {'cause': 'collector_stopped', 'start': BASE.isoformat(),
               'end': (BASE + timedelta(seconds=30)).isoformat()}

        class Page:
            def fetch(self, *args):
                return [], None

        repair = GapRepairWorker(repair_writer, Page(),
                                 ack_reader=lambda: {'epoch': 'a' * 32, 'offsets': {0: 10}},
                                 gap_reader=lambda: {'gap': gap, 'gap_open': False, 'source_proven': False},
                                 check_identity=lambda: None)
        original = repair._preflight
        def race(rows):
            original(rows)
            kafka_writer.apply_kafka([row(201, -1)], topic='raw', partition=0, start_offset=10, end_offset=11)
        monkeypatch.setattr(repair, '_preflight', race)
        with pytest.raises(ContinuityConflict):
            repair.step(now=BASE + timedelta(seconds=31))
        assert repair_store.frontier('enwiki')[1] == BASE
        assert repair_store.db.execute('SELECT count(*) FROM policy2_blocks').fetchone() == (1,)
        assert repair_store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


@pytest.mark.parametrize('frontier_us, gap_start_us, expected', [
    (333_030, 497_900, 'repaired'),
    (333_030, 1_585_000, 'wait'),
])
def test_gap_prefix_without_integer_revision_timestamp_can_be_bridged(tmp_path, frontier_us, gap_start_us, expected):
    frontier = BASE + timedelta(microseconds=frontier_us)
    gap_start = BASE + timedelta(microseconds=gap_start_us)
    gap_end = BASE + timedelta(seconds=3)
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), frontier, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
        gap = {'cause': 'sse_transport_error', 'start': gap_start.isoformat(), 'end': gap_end.isoformat()}
        calls = []

        class Page:
            def fetch(self, wiki, start, end, cursor):
                calls.append(start)
                first_second = ((start + 999_999) // 1_000_000) * 1_000_000
                assert first_second >= int(gap_start.timestamp() * 1_000_000)
                return [], None

        worker = GapRepairWorker(writer, Page(), ack_reader=lambda: {'epoch': 'a' * 32, 'offsets': {0: 10}},
                                 gap_reader=lambda: {'gap': gap, 'gap_open': False, 'source_proven': False},
                                 check_identity=lambda: None)
        assert worker.step(now=gap_end + timedelta(seconds=1)) == expected
        assert store.frontier('enwiki')[1] == (gap_end if expected == 'repaired' else frontier)
        assert bool(calls) == (expected == 'repaired')


def test_gap_worker_restarts_without_reusing_partial_page(store):
    class Page:
        calls = 0

        def fetch(self, wiki, start, end, cursor):
            self.calls += 1
            if self.calls == 1:
                raise TimeoutError('source unavailable')
            return [], None

    page = Page()
    worker = make_gap_worker(store, page)
    with pytest.raises(TimeoutError):
        worker.step(now=BASE + timedelta(seconds=31))
    assert store.frontier('enwiki')[1] == BASE
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
    worker = make_gap_worker(store, page)
    assert worker.step(now=BASE + timedelta(seconds=31)) == 'repaired'
    assert page.calls == 2
    assert store.frontier('enwiki')[1] == BASE + timedelta(seconds=30)


def test_gap_resumes_pagination_after_shared_cooldown(store):
    from ingestion.collector.app.history_bridge import BridgeError

    class Page:
        calls = []

        def fetch(self, wiki, start, end, cursor):
            self.calls.append(cursor)
            if cursor == '':
                return [{'wiki': wiki, 'revision_id': 101, 'event_time': start + 1_000_000,
                         'event_type': 'edit', 'page_id': 55}], 'next'
            if self.calls.count('next') == 1:
                raise BridgeError('shared API cooldown active', retry_after=1)
            return [], None

    page = Page()
    worker = make_gap_worker(store, page)
    with pytest.raises(BridgeError):
        worker.step(now=BASE + timedelta(seconds=31))
    assert store.frontier('enwiki')[1] == BASE
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)
    assert worker.step(now=BASE + timedelta(seconds=31)) == 'repaired'
    assert page.calls == ['', 'next', 'next']
    assert store.db.execute('SELECT page_id FROM revisions').fetchone() == (55,)


def test_late_kafka_revision_during_gap_keeps_fence_and_blocks_repair(store):
    class Page:
        def fetch(self, *args):
            pytest.fail('late revision must be reconciled before gap repair')

    worker = make_gap_worker(store, Page())
    store.begin_reconciliation('enwiki', frontier=BASE, query_start=BASE, query_end=BASE + timedelta(seconds=30))
    worker.writer.apply_kafka([row(201, -1)], topic='raw', partition=0, start_offset=10, end_offset=11)
    with pytest.raises(ContinuityConflict):
        worker.step(now=BASE + timedelta(seconds=31))
    assert store.frontier('enwiki')[1] == BASE
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


def test_gap_process_exit_preserves_frontier_and_resumes(tmp_path):
    path = tmp_path / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
    program = '''
import os, sys
from datetime import datetime, timedelta, timezone
from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_monotonic_kafka import GapRepairWorker, MonotonicKafkaWriter
base = datetime(2026, 11, 29, 17, tzinfo=timezone.utc)
gap = {'cause': 'collector_stopped', 'start': base.isoformat(), 'end': (base+timedelta(seconds=30)).isoformat()}
class Page:
    def fetch(self, *args): os._exit(23)
with ContinuityStore(sys.argv[1]) as store:
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    worker = GapRepairWorker(writer, Page(), ack_reader=lambda: {'epoch': 'a'*32, 'offsets': {0: 10}},
                             gap_reader=lambda: {'gap': gap, 'gap_open': False, 'source_proven': False},
                             check_identity=lambda: None)
    worker.step(now=base+timedelta(seconds=31))
'''
    result = subprocess.run([sys.executable, '-c', program, str(path)], check=False)
    assert result.returncode == 23
    with ContinuityStore(path) as store:
        assert store.frontier('enwiki')[1] == BASE
        assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)

        class Page:
            def fetch(self, *args):
                return [], None

        worker = make_gap_worker(store, Page())
        assert worker.step(now=BASE + timedelta(seconds=31)) == 'repaired'
        assert store.frontier('enwiki')[1] == BASE + timedelta(seconds=30)


def test_gap_does_not_commit_if_kafka_falls_behind_during_fetch(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    snapshots = iter([{'epoch': 'a' * 32, 'offsets': {0: 10}},
                      {'epoch': 'a' * 32, 'offsets': {0: 11}}])
    gap = {'cause': 'collector_stopped', 'start': BASE.isoformat(),
           'end': (BASE + timedelta(seconds=30)).isoformat()}

    class Page:
        def fetch(self, *args):
            return [], None

    worker = GapRepairWorker(writer, Page(), ack_reader=lambda: next(snapshots),
                             gap_reader=lambda: {'gap': gap, 'gap_open': False, 'source_proven': False},
                             check_identity=lambda: None)
    assert worker.step(now=BASE + timedelta(seconds=31)) == 'wait'
    assert store.frontier('enwiki')[1] == BASE
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


def test_gap_resumes_fetched_attempt_after_kafka_backlog_clears(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    ack = {'epoch': 'a' * 32, 'offsets': {0: 10}}
    gap = {'cause': 'collector_stopped', 'start': BASE.isoformat(),
           'end': (BASE + timedelta(seconds=30)).isoformat()}

    class Page:
        calls = 0

        def fetch(self, *args):
            self.calls += 1
            ack['offsets'] = {0: 11}
            return [], None

    page = Page()
    worker = GapRepairWorker(writer, page, ack_reader=lambda: ack,
                             gap_reader=lambda: {'gap': gap, 'gap_open': False, 'source_proven': False},
                             check_identity=lambda: None)
    assert worker.step(now=BASE + timedelta(seconds=31)) == 'wait'
    assert store.frontier('enwiki')[1] == BASE
    writer.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=11)
    assert worker.step(now=BASE + timedelta(seconds=31)) == 'repaired'
    assert page.calls == 1
    assert store.frontier('enwiki')[1] == BASE + timedelta(seconds=30)


def test_gap_discards_cached_attempt_when_epoch_changes(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    ack = {'epoch': 'a' * 32, 'offsets': {0: 10}}
    gap = {'cause': 'collector_stopped', 'start': BASE.isoformat(),
           'end': (BASE + timedelta(seconds=30)).isoformat()}

    class Page:
        calls = 0

        def fetch(self, *args):
            self.calls += 1
            if self.calls == 1:
                ack['offsets'] = {0: 11}
            return [], None

    page = Page()
    worker = GapRepairWorker(writer, page, ack_reader=lambda: ack,
                             gap_reader=lambda: {'gap': gap, 'gap_open': False, 'source_proven': False},
                             check_identity=lambda: None)
    assert worker.step(now=BASE + timedelta(seconds=31)) == 'wait'
    writer.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=11)
    ack['epoch'] = 'b' * 32
    assert worker.step(now=BASE + timedelta(seconds=31)) == 'repaired'
    assert page.calls == 2


def test_gap_does_not_commit_when_collector_epoch_changes(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    snapshots = iter([{'epoch': 'a' * 32, 'offsets': {0: 10}},
                      {'epoch': 'b' * 32, 'offsets': {0: 10}}])
    gap = {'cause': 'collector_stopped', 'start': BASE.isoformat(),
           'end': (BASE + timedelta(seconds=30)).isoformat()}

    class Page:
        def fetch(self, *args):
            return [], None

    worker = GapRepairWorker(writer, Page(), ack_reader=lambda: next(snapshots),
                             gap_reader=lambda: {'gap': gap, 'gap_open': False, 'source_proven': False},
                             check_identity=lambda: None)
    assert worker.step(now=BASE + timedelta(seconds=31)) == 'wait'
    assert store.frontier('enwiki')[1] == BASE
    assert store.db.execute('SELECT count(*) FROM reconciliation_fences').fetchone() == (1,)


def test_historical_advance_waits_for_current_kafka_backlog(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    historical = {'epoch': 'a' * 32, 'offsets': {0: 10},
                  'connected_at': (BASE - timedelta(seconds=2)).isoformat(),
                  'marker_at': (BASE + timedelta(seconds=5)).isoformat()}
    current = {'epoch': 'b' * 32, 'offsets': {0: 11}}
    worker = LiveAdvanceWorker(writer, ack_reader=lambda: historical, check_identity=lambda: None,
                               guard_ack_reader=lambda: current)
    assert worker.step(now=BASE + timedelta(seconds=6)) == 'backlog'
    assert store.frontier('enwiki')[1] == BASE


@pytest.mark.parametrize('clean, guard_connected, guard_offset, expected', [
    (True, 9, 10, 'advanced'),
    (False, 9, 10, 'wait'),
    (True, 7, 10, 'unknown'),
    (True, 9, 11, 'backlog'),
])
def test_drained_old_epoch_advances_only_to_reported_disconnect(
        tmp_path, clean, guard_connected, guard_offset, expected):
    frontier = BASE + timedelta(seconds=5)
    with ContinuityStore(tmp_path / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), frontier, [])
        store.initialize_kafka_offsets('raw', {0: (None, 10)})
        writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
        historical = {'epoch': 'a' * 32, 'offsets': {0: 10},
                      'connected_at': BASE.isoformat(), 'marker_at': frontier.isoformat(),
                      'disconnect_at': (BASE + timedelta(seconds=8)).isoformat(),
                      'disconnect_kind': 'sse_transport_error', 'clean_reconnect': clean}
        current = {'epoch': 'b' * 32, 'offsets': {0: guard_offset},
                   'connected_at': (BASE + timedelta(seconds=guard_connected)).isoformat()}
        worker = LiveAdvanceWorker(writer, ack_reader=lambda: historical, check_identity=lambda: None,
                                   guard_ack_reader=lambda: current, allow_closed_drain=True)
        assert worker.step(now=BASE + timedelta(seconds=10)) == expected
        assert store.frontier('enwiki')[1] == (BASE + timedelta(seconds=8) if expected == 'advanced' else frontier)


def test_live_advance_requires_connected_epoch_and_processed_ack(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    snapshot = {'epoch': 'a' * 32, 'offsets': {0: 10},
                'connected_at': (BASE - timedelta(seconds=2)).isoformat(),
                'marker_at': (BASE + timedelta(seconds=5)).isoformat()}
    worker = LiveAdvanceWorker(writer, ack_reader=lambda: snapshot, check_identity=lambda: None)
    assert worker.step(now=BASE + timedelta(seconds=6)) == 'advanced'
    assert store.frontier('enwiki')[1] == BASE + timedelta(seconds=5)


def test_live_advance_accepts_kafka_progress_between_ack_snapshots(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    snapshot = {'epoch': 'a' * 32, 'offsets': {0: 10},
                'connected_at': (BASE - timedelta(seconds=2)).isoformat(),
                'marker_at': (BASE + timedelta(seconds=5)).isoformat()}
    calls = 0

    def read_ack():
        nonlocal calls
        calls += 1
        if calls == 2:
            writer.apply_kafka([], topic='raw', partition=0, start_offset=10, end_offset=11)
            return {**snapshot, 'offsets': {0: 11}}
        return snapshot

    worker = LiveAdvanceWorker(writer, ack_reader=read_ack, check_identity=lambda: None)
    assert worker.step(now=BASE + timedelta(seconds=6)) == 'advanced'
    assert store.frontier('enwiki')[1] == BASE + timedelta(seconds=5)
    assert store.kafka_offset('raw', 0) == 11


def test_live_advance_still_waits_when_new_ack_is_unprocessed(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    snapshot = {'epoch': 'a' * 32, 'offsets': {0: 10},
                'connected_at': (BASE - timedelta(seconds=2)).isoformat(),
                'marker_at': (BASE + timedelta(seconds=5)).isoformat()}
    snapshots = iter([snapshot, {**snapshot, 'offsets': {0: 11}}])
    worker = LiveAdvanceWorker(writer, ack_reader=lambda: next(snapshots), check_identity=lambda: None)
    assert worker.step(now=BASE + timedelta(seconds=6)) == 'backlog'
    assert store.frontier('enwiki')[1] == BASE


def test_live_advance_does_not_skip_unobserved_history(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    snapshot = {'epoch': 'a' * 32, 'offsets': {0: 10},
                'connected_at': (BASE + timedelta(seconds=1)).isoformat(),
                'marker_at': (BASE + timedelta(seconds=5)).isoformat()}
    worker = LiveAdvanceWorker(writer, ack_reader=lambda: snapshot, check_identity=lambda: None)
    assert worker.step(now=BASE + timedelta(seconds=6)) == 'unknown'
    assert store.frontier('enwiki')[1] == BASE


def test_live_advance_waits_for_kafka_and_epoch_stability(store):
    writer = MonotonicKafkaWriter.install(store, 'enwiki', topic='raw', partitions=(0,))
    snapshot = {'epoch': 'a' * 32, 'offsets': {0: 11},
                'connected_at': (BASE - timedelta(seconds=2)).isoformat(),
                'marker_at': (BASE + timedelta(seconds=5)).isoformat()}
    worker = LiveAdvanceWorker(writer, ack_reader=lambda: snapshot, check_identity=lambda: None)
    assert worker.step(now=BASE + timedelta(seconds=6)) == 'backlog'
    snapshot['offsets'] = {0: 10}
    snapshots = iter([snapshot, {**snapshot, 'epoch': 'b' * 32}])
    worker = LiveAdvanceWorker(writer, ack_reader=lambda: next(snapshots), check_identity=lambda: None)
    assert worker.step(now=BASE + timedelta(seconds=6)) == 'unknown'
    assert store.frontier('enwiki')[1] == BASE
