import hashlib
import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from ingestion.collector.tests.test_history_continuity_worker import (
    BASE,
    Response,
    Session,
    bridge_receipt,
    make_bridge,
)


def snapshot(path, wiki='enwiki', end='2026-11-01T00:00:00Z'):
    with sqlite3.connect(path) as db:
        db.executescript('CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT);'
                         'CREATE TABLE revisions(wiki,revision_id,event_time,page_id);')
        db.executemany('INSERT INTO metadata VALUES(?,?)', [
            ('wiki', wiki), ('partition_bounds', 'nominal'), ('source_sha256', 'a' * 64),
            ('snapshot', '2026-10'), ('start_utc', '2026-10-01T00:00:00Z'), ('end_utc', end),
            ('counts', json.dumps({'inserted': 1}))])
        db.execute('INSERT INTO revisions VALUES(?,?,?,?)',
                   (wiki, 1, '2026-10-15T12:00:00Z', 10))
    return path


def audits(tmp_path, source, bridge=None):
    with sqlite3.connect(source) as db:
        meta = dict(db.execute('SELECT key,value FROM metadata'))
    manifest = {'wiki': meta['wiki'], 'source_kind': 'snapshot', 'snapshot': meta['snapshot'],
                'start_utc': meta['start_utc'], 'end_utc': meta['end_utc'],
                'source_sha256': meta['source_sha256'], 'rows': 1,
                'source_index_sha256': hashlib.sha256(source.read_bytes()).hexdigest()}
    sources = {source.stem: {'result': 'PASS', 'manifest': manifest}}
    flags = []
    if bridge:
        receipt = bridge_receipt(bridge)
        sources['bridge'] = {'result': 'PASS', 'manifest': {
            'wiki': receipt['wiki'], 'source_kind': 'bridge', 'start_utc': receipt['start'],
            'end_utc': receipt['end'], 'rows': receipt['rows'],
            'pagination_complete': True, 'missing_id': 0, 'export_id': 'synthetic-export'}}
        report = [{'wiki': receipt['wiki'], 'result': 'PASS', 'rows': receipt['rows'],
                   'source_logical_sha256': receipt['logical_sha256'],
                   'bundle_logical_sha256': receipt['logical_sha256'], 'export_id': 'synthetic-export'}]
        bridge_audit = tmp_path / 'bridge-audit.json'
        bridge_audit.write_text(json.dumps(report), encoding='utf-8')
        flags = ['--bridge-audit', str(bridge_audit)]
    source_audit = tmp_path / 'source-audit.json'
    source_audit.write_text(json.dumps({'wiki': meta['wiki'], 'result': 'PASS', 'sources': sources}), encoding='utf-8')
    return ['--source-audit', str(source_audit), *flags]


def test_cli_requires_audits_before_creating_destination(tmp_path):
    from ingestion.collector.app import history_continuity_run as cli

    source = snapshot(tmp_path / 'snapshot.sqlite')
    root = tmp_path / 'out'
    with pytest.raises(SystemExit) as result:
        cli.main(['--wiki', 'enwiki', '--data-root', str(root), '--once',
                  '--bootstrap', str(source), '--scope-start', '2026-10-01T00:00:00Z',
                  '--tx', '2026-11-01T00:00:00Z'])
    assert result.value.code == 2
    assert not root.exists()


def test_page_id_cli_opt_in_is_off_by_default_and_rejects_bridge_path(tmp_path):
    from ingestion.collector.app import history_continuity_run as cli

    assert cli._arguments(['--wiki', 'enwiki']).recentchanges_page_ids is False
    with pytest.raises(SystemExit):
        cli._arguments(['--wiki', 'enwiki', '--recentchanges-page-ids'])
    root = tmp_path / 'out'
    with pytest.raises(SystemExit):
        cli.main(['--wiki', 'enwiki', '--data-root', str(root), '--bridge-path', 'ignored.sqlite',
                  '--recentchanges-page-ids'])
    assert not root.exists()


def test_page_id_cli_is_blocked_before_legacy_canonical_and_worker_mutation(tmp_path):
    import hashlib
    import sqlite3

    from ingestion.collector.app import history_continuity_run as cli

    directory = tmp_path / 'enwiki'
    worker_dir = directory / 'worker'
    worker_dir.mkdir(parents=True)
    canonical, worker = directory / 'canonical.sqlite', worker_dir / 'worker.sqlite'
    with sqlite3.connect(canonical) as db:
        db.execute('PRAGMA user_version=1')
        db.execute('CREATE TABLE state (wiki TEXT PRIMARY KEY, tx REAL)')
        db.execute("INSERT INTO state VALUES('enwiki',42)")
    with sqlite3.connect(worker) as db:
        db.execute('PRAGMA user_version=4')
        db.execute('CREATE TABLE page_id_mode (enabled INTEGER, metadata_policy_version INTEGER)')
        db.execute('INSERT INTO page_id_mode VALUES (1,1)')
    before = {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in (canonical, worker)}
    with pytest.raises(SystemExit) as exc:
        cli.main(['--wiki', 'enwiki', '--data-root', str(tmp_path), '--recentchanges-page-ids'])
    assert exc.value.code == 2
    assert {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in (canonical, worker)} == before
    assert not list(directory.rglob('*.lock'))


@pytest.mark.parametrize('field,value', [('pagination_complete', False), ('missing_id', 1)])
def test_cli_rejects_partial_bridge_audit_before_creating_destination(tmp_path, field, value):
    from ingestion.collector.app import history_continuity_run as cli

    source = snapshot(tmp_path / 'snapshot.sqlite')
    bridge = make_bridge(tmp_path / 'bridge.sqlite')
    evidence = audits(tmp_path, source, bridge)
    source_audit = tmp_path / 'source-audit.json'
    payload = json.loads(source_audit.read_text(encoding='utf-8'))
    payload['sources']['bridge']['manifest'][field] = value
    source_audit.write_text(json.dumps(payload), encoding='utf-8')
    root = tmp_path / 'out'
    with pytest.raises(SystemExit) as result:
        cli.main(['--wiki', 'enwiki', '--data-root', str(root), '--once',
                  '--bridge-path', str(bridge), *evidence])
    assert result.value.code == 2
    assert not root.exists()


def test_cli_rejects_bridge_audit_with_different_export_id(tmp_path):
    from ingestion.collector.app import history_continuity_run as cli

    source = snapshot(tmp_path / 'snapshot.sqlite')
    bridge = make_bridge(tmp_path / 'bridge.sqlite')
    evidence = audits(tmp_path, source, bridge)
    path = tmp_path / 'bridge-audit.json'
    report = json.loads(path.read_text(encoding='utf-8'))
    report[0]['export_id'] = 'different-export'
    path.write_text(json.dumps(report), encoding='utf-8')
    root = tmp_path / 'out'
    with pytest.raises(SystemExit) as result:
        cli.main(['--wiki', 'enwiki', '--data-root', str(root), '--once',
                  '--bridge-path', str(bridge), *evidence])
    assert result.value.code == 2
    assert not root.exists()


def test_cli_bootstrap_glob_reuses_bridge_without_fetch_and_restarts(tmp_path, monkeypatch, capsys):
    from ingestion.collector.app import history_continuity_run as cli
    from ingestion.collector.app.history_continuity import ContinuityStore

    source = snapshot(tmp_path / 'snapshot.sqlite')
    tx = datetime(2026, 11, 1, tzinfo=timezone.utc)
    end = datetime(2026, 11, 26, 9, 33, 16, tzinfo=timezone.utc)
    bridge = make_bridge(tmp_path / 'bridge.sqlite', start=tx, end=end, rows=[
        ('enwiki', 42, '2026-11-20T12:01:00Z', 'edit')])
    evidence = audits(tmp_path, source, bridge)
    before = source.read_bytes(), bridge.read_bytes()
    session = Session([])
    monkeypatch.setattr(cli.requests, 'Session', lambda: session)
    monkeypatch.setattr(cli, 'utc_now', lambda: BASE + timedelta(days=1))
    root = tmp_path / 'out'
    common = ['--wiki', 'enwiki', '--data-root', str(root), '--once']
    assert cli.main(common + ['--bootstrap', str(tmp_path / 'snapshot*.sqlite'),
                             '--scope-start', '2026-10-01T00:00:00Z',
                             '--tx', '2026-11-01T00:00:00Z',
                             '--bridge-path', str(bridge), *evidence]) == 0
    with ContinuityStore(root / 'enwiki' / 'canonical.sqlite', readonly=True) as store:
        assert store.frontier('enwiki')[1] == end
        assert store.revisions('enwiki', '2026-10-01T00:00:00Z', end) == 2
    assert cli.main(common + ['--bridge-path', str(bridge), *evidence]) == 0
    assert not session.requests
    assert (source.read_bytes(), bridge.read_bytes()) == before
    logs = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert any(log['state'] == 'bootstrapped' for log in logs)
    assert next(log for log in logs if log['state'] == 'bridge_advanced')['tx'] == '2026-11-26T09:33:16Z'
    assert logs[-1]['state'] == 'bridge_current'
    assert str(tmp_path) not in json.dumps(logs)


@pytest.mark.parametrize('arguments', [
    ['--bootstrap', 'unmatched*.sqlite', '--scope-start', '2026-10-01T00:00:00Z',
     '--tx', '2026-11-01T00:00:00Z'],
    ['--scope-start', '2026-10-01T00:00:00Z'],
    ['--poll-seconds', '0'], ['--poll-seconds', 'nan'],
    ['--bootstrap', 'file.sqlite'], ['--topic', ''], ['--kafka-ipv4-loopback'],
])
def test_cli_bad_arguments_exit_two_without_database(tmp_path, arguments):
    from ingestion.collector.app import history_continuity_run as cli

    with pytest.raises(SystemExit) as error:
        cli.main(['--wiki', 'enwiki', '--data-root', str(tmp_path / 'out')] + arguments)
    assert error.value.code == 2
    assert not (tmp_path / 'out').exists()


def test_drain_runner_finishes_pending_and_continues_polling_kafka(tmp_path, monkeypatch, capsys):
    import time

    from ingestion.collector.app import history_continuity_run as cli
    from ingestion.collector.app.history_continuity import ContinuityStore

    root = tmp_path / 'out'
    with ContinuityStore(root / 'enwiki' / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
    calls = {'poll': 0, 'step': 0, 'state': 0}
    class Worker:
        def __init__(self, *args, **kwargs):
            self.counters = {}
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass
        def drain_state(self, wiki):
            calls['state'] += 1
            return ('drain_pending' if calls['state'] == 1 else
                    'drain_ready' if calls['state'] == 2 else 'drain_blocked')
        def step(self, wiki):
            calls['step'] += 1
            return 'advanced'
    class Consumer:
        def close(self):
            pass
    class Adapter:
        def __init__(self, *args):
            pass
        def initialize(self):
            pass
        def poll_once(self, timeout_ms):
            calls['poll'] += 1
            if calls['poll'] > 3:
                raise KeyboardInterrupt
            time.sleep(.02)
            return 0
    monkeypatch.setattr(cli, 'ContinuityWorker', Worker)
    monkeypatch.setattr(cli, 'KafkaContinuityConsumer', Adapter)
    monkeypatch.setattr(cli, 'create_consumer', lambda *a, **kw: Consumer())
    monkeypatch.setattr(cli, 'utc_now', lambda: BASE + timedelta(minutes=30))
    assert cli.main(['--wiki', 'enwiki', '--data-root', str(root), '--drain',
                     '--kafka-bootstrap', 'unused', '--poll-seconds', '.01']) == 0
    states = [json.loads(line)['state'] for line in capsys.readouterr().out.splitlines()]
    assert states.index('drain_ready') < states.index('drain_blocked')
    assert calls['step'] == 1 and calls['poll'] == 4


def test_drain_runner_late_conflict_blocks_without_committing_offset(tmp_path, monkeypatch, capsys):
    from types import SimpleNamespace

    from ingestion.collector.app import history_continuity_run as cli
    from ingestion.collector.app.history_continuity import ContinuityStore
    from ingestion.collector.tests.test_history_continuity_kafka import Consumer

    root = tmp_path / 'out'
    path = root / 'enwiki' / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE,
                        [{'revision_id': 91, 'event_time': BASE - timedelta(minutes=1), 'page_id': 7}])

    class ConflictingConsumer(Consumer):
        def __init__(self):
            super().__init__()
            self.polls = 0
        def poll(self, **kwargs):
            self.polls += 1
            if self.polls == 1:
                return {}
            if self.polls == 2:
                payload = json.dumps({'wiki': 'enwiki', 'type': 'edit', 'revision': {'new': 91},
                                      'timestamp': int((BASE - timedelta(seconds=30)).timestamp()),
                                      'page_id': 7, 'collector_version': 'live-synthetic'}).encode()
                return {self.tp: [SimpleNamespace(offset=10, value=payload)]}
            raise KeyboardInterrupt
        def close(self):
            pass

    monkeypatch.setattr(cli, 'create_consumer', lambda *args, **kwargs: ConflictingConsumer())
    monkeypatch.setattr(cli, 'utc_now', lambda: BASE + timedelta(minutes=30))
    assert cli.main(['--wiki', 'enwiki', '--data-root', str(root), '--drain',
                     '--kafka-bootstrap', 'unused', '--topic', 'raw', '--poll-seconds', '.01']) == 0
    states = [json.loads(line)['state'] for line in capsys.readouterr().out.splitlines()]
    assert states.index('drain_ready') < states.index('drain_blocked')
    with ContinuityStore(path, readonly=True) as store:
        assert store.kafka_offset('raw', 0) == 10
        assert store.db.execute('SELECT count(*) FROM conflicts WHERE wiki=?', ('enwiki',)).fetchone() == (1,)
        # Kafka conflicts block reads via conflicts, without creating an RC fence.
        assert store.db.execute('SELECT count(*) FROM reconciliation_fences WHERE wiki=?', ('enwiki',)).fetchone() == (0,)
        assert store.frontier('enwiki')[1] <= BASE - timedelta(minutes=1)


def test_bootstrap_gap_is_atomic_and_error_does_not_log_paths(tmp_path, capsys):
    from ingestion.collector.app import history_continuity_run as cli
    from ingestion.collector.app.history_continuity import ContinuityStore

    source = snapshot(tmp_path / 'snapshot.sqlite', end='2026-10-31T00:00:00Z')
    evidence = audits(tmp_path, source)
    root = tmp_path / 'out'
    assert cli.main(['--wiki', 'enwiki', '--data-root', str(root), '--once',
                     '--bootstrap', str(source), '--scope-start', '2026-10-01T00:00:00Z',
                     '--tx', '2026-11-01T00:00:00Z', *evidence]) == 1
    with ContinuityStore(root / 'enwiki' / 'canonical.sqlite', readonly=True) as store:
        with pytest.raises(KeyError):
            store.frontier('enwiki')
    output = capsys.readouterr()
    assert str(tmp_path) not in output.out + output.err


@pytest.mark.parametrize('state,delay,lag_minutes,expected_wait,rewind', [
    ('retry', 0, 30, 1, False),
    ('retry', 12, 30, 12, False), ('retry', 90, 30, 90, False), ('waiting', 60, 30, 60, False),
    ('advanced', 60, 6, 60, False), ('advanced', 60, 30, 0, False),
    ('advanced', 60, 6, 0, True),
])
def test_scheduler_drains_kafka_during_rc_deadline_without_early_rc(
        tmp_path, monkeypatch, capsys, state, delay, lag_minutes, expected_wait, rewind):
    from types import SimpleNamespace

    from kafka import TopicPartition

    from ingestion.collector.app import history_continuity_run as cli
    from ingestion.collector.app.history_continuity import ContinuityStore

    now = BASE + timedelta(minutes=lag_minutes)
    root = tmp_path / 'out'
    path = root / 'enwiki' / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
    elapsed, rc_calls, polls, sleeps, closed = [0.0], [], [], [], []
    stream_start = []
    partition = TopicPartition('raw-live', 0)

    class Worker:
        settle = timedelta(minutes=2)
        interval = timedelta(minutes=5)

        def __init__(self, *args, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def step(self, wiki):
            rc_calls.append(elapsed[0])
            if len(rc_calls) == 2:
                raise KeyboardInterrupt
            stream_start.append(elapsed[0])
            return state

        def retry_seconds(self, wiki):
            return delay

    class Consumer:
        def __init__(self):
            self.offset = 0

        def partitions_for_topic(self, topic):
            return {0}

        def beginning_offsets(self, parts):
            return {partition: 0}

        def end_offsets(self, parts):
            return {partition: 0}

        def assign(self, parts):
            assert parts == [partition]

        def seek(self, target, offset):
            self.offset = offset

        def poll(self, timeout_ms, max_records):
            polls.append((timeout_ms, max_records))
            elapsed[0] += min(0.25, timeout_ms / 1000) if timeout_ms else 0.25
            if not stream_start:
                return {}
            available = 1500 + int((elapsed[0] - stream_start[0]) * 100)
            end = min(available, self.offset + max_records)
            records = [SimpleNamespace(offset=offset, value=json.dumps({
                'wiki': 'enwiki', 'type': 'edit', 'collector_version': 'live-synthetic',
                'revision': {'new': offset + 1}, 'timestamp': int(BASE.timestamp()) + (-1 if rewind else 1),
            }).encode()) for offset in range(self.offset, end)]
            self.offset = end
            return {partition: records} if records else {}

        def close(self):
            closed.append(True)

    def sleep(seconds):
        sleeps.append(seconds)
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, 'ContinuityWorker', Worker)
    monkeypatch.setattr(cli, 'create_consumer', lambda servers: Consumer())
    monkeypatch.setattr(cli, 'utc_now', lambda: now)
    monkeypatch.setattr(cli.time, 'monotonic', lambda: elapsed[0])
    monkeypatch.setattr(cli.time, 'sleep', sleep)
    assert cli.main(['--wiki', 'enwiki', '--data-root', str(root),
                     '--kafka-bootstrap', 'unused:19092', '--topic', 'raw-live',
                     '--poll-seconds', str(delay if delay > 0 else 60)]) == 0
    assert sleeps == [] and closed == [True]
    assert len(rc_calls) == 2 and expected_wait <= rc_calls[1] - rc_calls[0] <= expected_wait + 0.25
    assert len(polls) >= 2 and all(0 <= timeout <= 1000 for timeout, _ in polls)
    assert all(maximum == 500 for _, maximum in polls)
    expected = (1500 + int((elapsed[0] - stream_start[0]) * 100)) if expected_wait else 500
    with ContinuityStore(path, readonly=True) as store:
        assert store.kafka_offset('raw-live', 0) == expected
        assert store.revisions('enwiki', BASE - timedelta(minutes=1), BASE + timedelta(minutes=1)) == expected
        assert store.frontier('enwiki')[1] == BASE - timedelta(minutes=1 if rewind else 0)
    logs = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert logs[-1]['kafka_records'] == expected


def test_expired_retry_without_kafka_sleeps_bounded_one_second(tmp_path, monkeypatch):
    from ingestion.collector.app import history_continuity_run as cli
    from ingestion.collector.app.history_continuity import ContinuityStore

    root = tmp_path / 'out'
    with ContinuityStore(root / 'enwiki' / 'canonical.sqlite') as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])
    calls, waits = [], []

    class Worker:
        def __init__(self, *args, **kwargs):
            self.counters = {}

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def step(self, wiki):
            calls.append(wiki)
            return 'retry'

        def retry_seconds(self, wiki):
            return 0

    def sleep(seconds):
        waits.append(seconds)
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, 'ContinuityWorker', Worker)
    monkeypatch.setattr(cli.time, 'monotonic', lambda: 0.0)
    monkeypatch.setattr(cli.time, 'sleep', sleep)
    assert cli.main(['--wiki', 'enwiki', '--data-root', str(root), '--poll-seconds', '60']) == 0
    assert calls == ['enwiki']
    assert waits == [1.0]


def test_cli_once_uses_real_worker_and_logs_only_counters(tmp_path, monkeypatch, capsys):
    from ingestion.collector.app import history_continuity_run as cli
    from ingestion.collector.app.history_continuity import ContinuityStore

    root = tmp_path / 'out'
    with ContinuityStore(root / 'viwiki' / 'canonical.sqlite') as store:
        store.bootstrap('viwiki', BASE - timedelta(days=1), BASE, [])
    session = Session([Response({'query': {'recentchanges': [
        {'type': 'edit', 'revid': 99, 'timestamp': '2026-11-26T12:01:00Z',
         'user': 'PRIVATE-SYNTHETIC-USER', 'comment': 'PRIVATE-SYNTHETIC-COMMENT'}]}})])
    monkeypatch.setattr(cli.requests, 'Session', lambda: session)
    now = BASE + timedelta(minutes=30)
    monkeypatch.setattr(cli, 'utc_now', lambda: now)
    monkeypatch.setattr('ingestion.collector.app.history_bridge.utc_now', lambda: now)
    assert cli.main(['--wiki', 'viwiki', '--data-root', str(root), '--once']) == 0
    log = capsys.readouterr().out
    assert 'PRIVATE-' not in log and 'revision_id' not in log
    assert json.loads(log.splitlines()[-1])['state'] == 'advanced'
    with ContinuityStore(root / 'viwiki' / 'canonical.sqlite', readonly=True) as store:
        assert store.frontier('viwiki')[1] == BASE + timedelta(minutes=5)


def test_kafka_startup_failure_logs_no_raw_details_and_releases_writer(tmp_path, monkeypatch, capsys):
    from kafka.errors import KafkaError

    from ingestion.collector.app import history_continuity_run as cli
    from ingestion.collector.app.history_continuity import ContinuityStore

    root = tmp_path / 'out'
    path = root / 'enwiki' / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('enwiki', BASE - timedelta(days=1), BASE, [])

    def fail(servers):
        raise KafkaError('PRIVATE-SYNTHETIC-BROKER-DETAIL')

    monkeypatch.setattr(cli, 'create_consumer', fail)
    assert cli.main(['--wiki', 'enwiki', '--data-root', str(root), '--once',
                     '--kafka-bootstrap', 'unused:19092']) == 1
    output = capsys.readouterr()
    assert 'PRIVATE-' not in output.out + output.err
    failure = json.loads(output.out.splitlines()[-1])
    assert failure['error_class'] == 'KafkaError'
    assert failure['phase'] == 'kafka_connecting'
    with ContinuityStore(path) as store:
        assert store.frontier('enwiki')[1] == BASE


@pytest.mark.parametrize('failure_at', ['beginning', 'ending', 'poll'])
@pytest.mark.parametrize('ipv4_loopback', [False, True])
def test_kafka_startup_logs_before_blocking_calls_and_preserves_offsets(
        tmp_path, monkeypatch, capsys, failure_at, ipv4_loopback):
    from kafka.errors import KafkaTimeoutError

    from ingestion.collector.app import history_continuity_run as cli
    from ingestion.collector.app.history_continuity import ContinuityStore

    root = tmp_path / 'out'
    path = root / 'viwiki' / 'canonical.sqlite'
    with ContinuityStore(path) as store:
        store.bootstrap('viwiki', BASE - timedelta(days=1), BASE, [])
    observed, closed, flushed = [], [], []
    original_print = print

    def capture_print(*args, **kwargs):
        flushed.append(kwargs.get('flush'))
        original_print(*args, **kwargs)

    def check(stage, expected):
        observed.extend(json.loads(line) for line in capsys.readouterr().out.splitlines())
        assert observed[-1]['state'] == expected
        if stage == failure_at:
            raise KafkaTimeoutError('PRIVATE-SYNTHETIC-TIMEOUT-DETAIL')

    class Consumer:
        def partitions_for_topic(self, topic):
            return {0}

        def beginning_offsets(self, parts):
            check('beginning', 'kafka_initializing')
            return dict.fromkeys(parts, 0)

        def end_offsets(self, parts):
            check('ending', 'kafka_initializing')
            return dict.fromkeys(parts, 0)

        def assign(self, parts):
            pass

        def seek(self, partition, offset):
            pass

        def poll(self, timeout_ms, max_records):
            check('poll', 'kafka_polling')

        def close(self):
            closed.append(True)

    def create(servers, **options):
        assert options == ({'ipv4_loopback': True} if ipv4_loopback else {})
        check('connect', 'kafka_connecting')
        return Consumer()

    monkeypatch.setattr(cli, 'print', capture_print, raising=False)
    monkeypatch.setattr(cli, 'create_consumer', create)
    arguments = ['--wiki', 'viwiki', '--data-root', str(root), '--once',
                 '--kafka-bootstrap', 'unused:19092']
    if ipv4_loopback:
        arguments.append('--kafka-ipv4-loopback')
    assert cli.main(arguments) == 1
    output = capsys.readouterr()
    observed.extend(json.loads(line) for line in output.out.splitlines())
    assert 'PRIVATE-' not in json.dumps(observed) + output.err
    assert str(tmp_path) not in json.dumps(observed)
    assert observed[-1]['error_class'] == 'KafkaTimeoutError'
    assert observed[-1]['phase'] == ('kafka_polling' if failure_at == 'poll' else 'kafka_initializing')
    assert closed == [True] and all(flushed)
    with ContinuityStore(path) as store:
        assert store.frontier('viwiki')[1] == BASE
        assert store.kafka_offset('wikipedia.recentchange.raw', 0) == (
            0 if failure_at == 'poll' else None)


def test_cli_bootstrap_two_glob_partitions_is_atomic_and_preserves_sources(tmp_path, monkeypatch):
    from ingestion.collector.app import history_continuity_run as cli
    from ingestion.collector.app.history_continuity import ContinuityStore

    first = snapshot(tmp_path / 'part1.sqlite', end='2026-10-20T00:00:00Z')
    second = snapshot(tmp_path / 'part2.sqlite')
    with sqlite3.connect(second) as db:
        db.execute("UPDATE metadata SET value='2026-10-20T00:00:00Z' WHERE key='start_utc'")
        db.execute("UPDATE revisions SET revision_id=2,event_time='2026-10-25T12:00:00Z'")
    evidence = audits(tmp_path, first)
    first_audit = json.loads((tmp_path / 'source-audit.json').read_text(encoding='utf-8'))
    audits(tmp_path, second)
    second_audit = json.loads((tmp_path / 'source-audit.json').read_text(encoding='utf-8'))
    first_audit['sources'].update(second_audit['sources'])
    (tmp_path / 'source-audit.json').write_text(json.dumps(first_audit), encoding='utf-8')
    before = first.read_bytes(), second.read_bytes()
    monkeypatch.setattr(cli, 'utc_now', lambda: datetime(2026, 11, 1, 0, 1, tzinfo=timezone.utc))
    root = tmp_path / 'out'
    assert cli.main(['--wiki', 'enwiki', '--data-root', str(root), '--once',
                     '--bootstrap', str(tmp_path / 'part*.sqlite'),
                     '--scope-start', '2026-10-01T00:00:00Z',
                     '--tx', '2026-11-01T00:00:00Z', *evidence]) == 0
    assert (first.read_bytes(), second.read_bytes()) == before
    with ContinuityStore(root / 'enwiki' / 'canonical.sqlite', readonly=True) as store:
        assert store.revisions('enwiki', '2026-10-01T00:00:00Z',
                               '2026-11-01T00:00:00Z') == 2
