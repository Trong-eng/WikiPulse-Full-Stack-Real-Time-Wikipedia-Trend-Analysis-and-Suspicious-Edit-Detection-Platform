import io
import subprocess
import sys
import time
from subprocess import TimeoutExpired

import pytest

from ingestion.collector.app import history_kafka_cli_identity as module
from ingestion.collector.app.history_kafka_cli_identity import IdentityError, _run, inspect_identity

CLUSTER = '5L6g3nShT-eMCtK--X86sw'
TOPIC_ID = '2M7bPr9RRyy-7YVxOx57-Q'
OTHER_ID = '5L6g3nShT-eMCtK--X86sw'
TOPIC = 'wikipedia.recentchange.raw'


def topic_output(topic_id=TOPIC_ID, partitions=(0, 1, 2)):
    rows = [f'Topic: {TOPIC}\tTopicId: {topic_id}\tPartitionCount: 3\tReplicationFactor: 1\tConfigs:']
    rows += [f'\tTopic: {TOPIC}\tPartition: {p}\tLeader: 1\tReplicas: 1\tIsr: 1' for p in partitions]
    return '\n'.join(rows)


class FakeProcess:
    def __init__(self, output='', returncode=0, timeout=False):
        self.stdout = io.BytesIO(output.encode())
        self.returncode = returncode
        self.timeout = timeout
        self.killed = False
        self.running = True
        self.wait_calls = 0

    def wait(self, timeout=None):
        self.wait_calls += 1
        if self.timeout and not self.killed:
            raise TimeoutExpired('secret-example', timeout)
        self.running = False
        return self.returncode

    def kill(self):
        self.killed = True
        self.returncode = -9

    def poll(self):
        return None if self.running else self.returncode


def inspect(monkeypatch, responses):
    calls = []
    def popen(args, **kwargs):
        calls.append((args, kwargs))
        result = responses.pop(0)
        if isinstance(result, TimeoutExpired):
            return FakeProcess(timeout=True)
        return FakeProcess(result)
    monkeypatch.setattr('ingestion.collector.app.history_kafka_cli_identity.subprocess.Popen', popen)
    result = inspect_identity(container='local-kafka', bootstrap='localhost:9092', topic=TOPIC,
                              expected_cluster=CLUSTER, expected_topic_id=TOPIC_ID,
                              expected_partitions=(0, 1, 2), timeout=5)
    return result, calls


def test_reads_two_matching_snapshots_without_mutating_kafka(monkeypatch):
    result, calls = inspect(monkeypatch, [f'Cluster ID: {CLUSTER}', topic_output(),
                                          f'Cluster ID: {CLUSTER}', topic_output()])
    assert (result.cluster_id, result.topic_id, result.partitions) == (CLUSTER, TOPIC_ID, (0, 1, 2))
    assert result.race_free is False and result.cutover_allowed is False
    assert len(calls) == 4
    assert all(isinstance(args, list) and not kwargs.get('shell', False)
               and kwargs['stdout'] == subprocess.PIPE and kwargs['stderr'] == subprocess.DEVNULL
               for args, kwargs in calls)
    assert all(args[:3] == ['docker', 'exec', 'local-kafka'] for args, _ in calls)


def test_topic_recreated_between_snapshots_is_rejected(monkeypatch):
    with pytest.raises(IdentityError):
        inspect(monkeypatch, [f'Cluster ID: {CLUSTER}', topic_output(),
                              f'Cluster ID: {CLUSTER}', topic_output(OTHER_ID)])


@pytest.mark.parametrize('output', [topic_output(partitions=(0, 1, 1)), topic_output(partitions=(0, 1)),
                                    topic_output('AAAAAAAAAAAAAAAAAAAAAA'), topic_output().replace(TOPIC, 'other')])
def test_bad_topic_metadata_fails_closed(monkeypatch, output):
    with pytest.raises(IdentityError):
        inspect(monkeypatch, [f'Cluster ID: {CLUSTER}', output])


def test_cli_timeout_does_not_include_command_or_credentials(monkeypatch):
    with pytest.raises(IdentityError) as caught:
        inspect(monkeypatch, [TimeoutExpired('secret-example', 5)])
    assert 'secret-example' not in str(caught.value)


def test_cli_failure_does_not_expose_stderr(monkeypatch):
    def popen(args, **kwargs):
        assert kwargs['stderr'] == subprocess.DEVNULL
        return FakeProcess('', returncode=1)
    monkeypatch.setattr('ingestion.collector.app.history_kafka_cli_identity.subprocess.Popen', popen)
    with pytest.raises(IdentityError) as caught:
        inspect_identity(container='local-kafka', bootstrap='localhost:9092', topic=TOPIC,
                         expected_cluster=CLUSTER, expected_topic_id=TOPIC_ID,
                         expected_partitions=(0, 1, 2), timeout=5)
    assert 'secret-example' not in str(caught.value)


def test_oversized_output_fails_without_unbounded_capture(monkeypatch):
    with pytest.raises(IdentityError):
        inspect(monkeypatch, ['x' * 100_001])


def test_real_subprocess_large_output_is_killed_without_leaking_payload():
    with pytest.raises(IdentityError) as caught:
        _run([sys.executable, '-c', "import sys;sys.stdout.write('secret-example'*200000)"],
             time.monotonic() + 5)
    assert 'secret-example' not in str(caught.value)


def test_real_subprocess_timeout_does_not_leak_command():
    started = time.monotonic()
    with pytest.raises(IdentityError) as caught:
        _run([sys.executable, '-c', 'import time;time.sleep(10)'], started + 0.3)
    assert time.monotonic() - started < 3
    assert 'time.sleep' not in str(caught.value)


def test_timeout_kills_and_reaps_process(monkeypatch):
    process = FakeProcess(timeout=True)
    monkeypatch.setattr(module.subprocess, 'Popen', lambda *args, **kwargs: process)
    with pytest.raises(IdentityError):
        _run(['synthetic'], time.monotonic() + 1)
    assert process.killed and process.wait_calls >= 2 and process.poll() is not None


def test_reader_thread_start_failure_kills_and_reaps_without_leaking(monkeypatch):
    process = FakeProcess(timeout=True)
    monkeypatch.setattr(module.subprocess, 'Popen', lambda *args, **kwargs: process)
    class FailedThread:
        def __init__(self, *args, **kwargs):
            pass
        def start(self):
            raise RuntimeError('private')
    monkeypatch.setattr(module.threading, 'Thread', FailedThread)
    with pytest.raises(IdentityError) as caught:
        _run(['synthetic'], time.monotonic() + 1)
    assert process.killed and process.wait_calls >= 1
    assert 'private' not in str(caught.value)


def test_inherited_pipe_quarantines_further_inspection(monkeypatch):
    module._PIPE_QUARANTINED.clear()
    code = ("import subprocess,sys; "
            "subprocess.Popen([sys.executable,'-c','import time;time.sleep(1.2)'])")
    try:
        with pytest.raises(IdentityError):
            _run([sys.executable, '-c', code], time.monotonic() + 0.3)
        assert module._PIPE_QUARANTINED.is_set()
        monkeypatch.setattr(module.subprocess, 'Popen', lambda *a, **k: pytest.fail('must remain quarantined'))
        with pytest.raises(IdentityError):
            _run(['synthetic'], time.monotonic() + 1)
    finally:
        time.sleep(1.4)  # Let the synthetic descendant close inherited stdout.
        module._PIPE_QUARANTINED.clear()


def test_total_deadline_applies_to_all_commands(monkeypatch):
    ticks = iter(range(100))
    monkeypatch.setattr('ingestion.collector.app.history_kafka_cli_identity.monotonic', lambda: next(ticks))
    with pytest.raises(IdentityError):
        inspect(monkeypatch, [f'Cluster ID: {CLUSTER}', topic_output(),
                              f'Cluster ID: {CLUSTER}', topic_output()])


@pytest.mark.parametrize('overrides', [dict(expected_cluster=''), dict(expected_topic_id=''),
                                        dict(expected_partitions=(0, 2)), dict(timeout=float('nan'))])
def test_missing_baseline_fails_before_subprocess(monkeypatch, overrides):
    monkeypatch.setattr('ingestion.collector.app.history_kafka_cli_identity.subprocess.Popen',
                        lambda *args, **kwargs: pytest.fail('must not execute'))
    config = dict(container='local-kafka', bootstrap='localhost:9092', topic=TOPIC,
                  expected_cluster=CLUSTER, expected_topic_id=TOPIC_ID,
                  expected_partitions=(0, 1, 2), timeout=5)
    with pytest.raises(IdentityError):
        inspect_identity(**(config | overrides))


def test_untrusted_bootstrap_rejected_before_subprocess(monkeypatch):
    monkeypatch.setattr('ingestion.collector.app.history_kafka_cli_identity.subprocess.Popen',
                        lambda *args, **kwargs: pytest.fail('must not execute'))
    with pytest.raises(IdentityError):
        inspect_identity(container='local-kafka', bootstrap='user:secret@host:9092', topic=TOPIC,
                         expected_cluster=CLUSTER, expected_topic_id=TOPIC_ID,
                         expected_partitions=(0, 1, 2), timeout=5)
