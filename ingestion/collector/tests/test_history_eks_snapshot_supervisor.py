"""External process supervision never interrupts the source writer."""

import os
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import pytest

from ingestion.collector.app.history_continuity import ContinuityStore
from ingestion.collector.app.history_eks_snapshot_supervisor import _run_child, snapshot_supervised


def _pid_running(pid):
    if os.name != "nt":
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False
    import ctypes
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = kernel.OpenProcess(0x1000, False, pid)
    if not handle:
        error = ctypes.get_last_error()
        if error == 87:  # ERROR_INVALID_PARAMETER: no such PID.
            return False
        raise OSError(error, "cannot inspect child process")
    try:
        code = wintypes.DWORD()
        if not kernel.GetExitCodeProcess(handle, ctypes.byref(code)):
            raise OSError("cannot inspect child exit status")
        return code.value == 259
    finally:
        kernel.CloseHandle(handle)


def _supervise(command, tmp_path, *, seconds=2, factory=subprocess.Popen, job_factory=None):
    extra = {"job_factory": job_factory} if job_factory is not None else {}
    return _run_child(command, stdout_path=tmp_path / "stdout", stderr_path=tmp_path / "stderr",
                      deadline=time.monotonic() + seconds, source=tmp_path / "source.sqlite",
                      work_dir=tmp_path, initial_wal_bytes=0, max_wal_growth_bytes=1024,
                      min_free_bytes=1, max_job_bytes=1024 * 1024, process_factory=factory, **extra)


class _NoopJob:
    def assign(self, _child):
        pass

    def close(self):
        pass


def test_job_assignment_failure_prevents_child_from_entering_work(tmp_path):
    started = tmp_path / "started"
    children = []
    class DeniedJob:
        def assign(self, child):
            raise OSError("synthetic assignment failure")
        def close(self):
            pass
    def start(*args, **kwargs):
        child = subprocess.Popen(*args, **kwargs)
        children.append(child)
        return child
    script = "import os,sys; from pathlib import Path; assert os.read(0,1)==b'G'; Path(sys.argv[1]).write_text('entered')"
    with pytest.raises(RuntimeError, match="containment"):
        _supervise([sys.executable, "-c", script, str(started)], tmp_path,
                   factory=start, job_factory=DeniedJob)
    assert children and children[0].poll() is not None and not started.exists()


def test_deadline_during_assignment_does_not_release_child(tmp_path):
    from ingestion.collector.app import history_eks_snapshot_supervisor as supervisor

    started = tmp_path / "started"
    class SlowJob:
        def __init__(self):
            self.job = supervisor._WindowsJob()
        def assign(self, child):
            self.job.assign(child)
            time.sleep(0.2)
        def close(self):
            self.job.close()
    script = "import os,sys; from pathlib import Path; assert os.read(0,1)==b'G'; Path(sys.argv[1]).write_text('entered')"
    with pytest.raises(TimeoutError):
        _supervise([sys.executable, "-c", script, str(started)], tmp_path, seconds=0.05, job_factory=SlowJob)
    assert not started.exists()


def test_job_close_failure_preserves_fail_closed_semantics(tmp_path):
    from ingestion.collector.app import history_eks_snapshot_supervisor as supervisor

    class CloseFailedJob:
        def assign(self, _child):
            pass
        def close(self):
            raise OSError("synthetic close failure")

    command = [sys.executable, "-c", "import os; os.read(0,1)"]
    with pytest.raises(supervisor.ChildNotReaped):
        _supervise(command, tmp_path, job_factory=CloseFailedJob)


def test_unsupported_platform_fails_closed_before_work(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot_supervisor as supervisor

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        monkeypatch.setattr(supervisor, "_is_windows", lambda: False)
        with pytest.raises(RuntimeError, match="containment"):
            snapshot_supervised(source, output, wiki="viwiki", timeout_seconds=5,
                                max_wal_growth_bytes=1024, min_free_bytes=1, max_job_bytes=1024)
    assert not output.exists() and not list(tmp_path.glob(".history-supervisor-*"))


def test_hung_child_is_killed_and_joined_without_killing_unrelated_process(tmp_path):
    children = []
    def start(*args, **kwargs):
        child = subprocess.Popen(*args, **kwargs)
        children.append(child)
        return child

    unrelated = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(5)"])
    try:
        with pytest.raises(TimeoutError):
            _supervise([sys.executable, "-c", "import time; time.sleep(5)"], tmp_path,
                       seconds=0.2, factory=start)
        assert children and children[0].poll() is not None
        assert unrelated.poll() is None
    finally:
        unrelated.kill()
        unrelated.wait(timeout=5)


def test_supervisor_crash_closes_watchdog_pipe_and_child_exits(tmp_path):
    started, survived = tmp_path / "started", tmp_path / "survived"
    source = tmp_path / "source.sqlite"
    with sqlite3.connect(source) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE events (id INTEGER)")
    child_code = (
        "import os,sqlite3,sys,time; from pathlib import Path; "
        "from ingestion.collector.app.history_eks_snapshot_supervisor import _watch_parent; "
        "_watch_parent(); db=sqlite3.connect(sys.argv[3]); db.execute('BEGIN'); db.execute('SELECT * FROM events').fetchall(); "
        "Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(1.5); "
        "Path(sys.argv[2]).write_text('alive')"
    )
    supervisor_code = (
        "import sys,time; from pathlib import Path; "
        "from ingestion.collector.app.history_eks_snapshot_supervisor import _run_child; "
        "p=Path(sys.argv[1]); command=[sys.executable,'-c',sys.argv[2],str(p/'started'),str(p/'survived'),str(p/'source.sqlite')]; "
        "_run_child(command,stdout_path=p/'stdout',stderr_path=p/'stderr',deadline=time.monotonic()+10,"
        "source=p/'source.sqlite',work_dir=p,initial_wal_bytes=0,max_wal_growth_bytes=1024*1024,"
        "min_free_bytes=1,max_job_bytes=1024*1024)"
    )
    parent = subprocess.Popen([sys.executable, "-c", supervisor_code, str(tmp_path), child_code])
    try:
        end = time.monotonic() + 5
        while not started.exists() and parent.poll() is None and time.monotonic() < end:
            time.sleep(0.02)
        assert started.exists() and parent.poll() is None
        pid = int(started.read_text(encoding="utf-8"))
        parent.kill()
        parent.wait(timeout=5)
        end = time.monotonic() + 4
        while _pid_running(pid) and time.monotonic() < end:
            time.sleep(0.02)
        assert not _pid_running(pid)
        with sqlite3.connect(source, timeout=2) as writer:
            writer.execute("INSERT INTO events VALUES (1)")
            writer.commit()
            assert writer.execute("SELECT count(*) FROM events").fetchone() == (1,)
        time.sleep(1.6)
        assert not survived.exists()
    finally:
        if parent.poll() is None:
            parent.kill()
            parent.wait(timeout=5)


def test_parent_kill_leaves_concurrent_sqlite_writer_and_fence_running(tmp_path):
    source, started, stop = tmp_path / "source.sqlite", tmp_path / "child-started", tmp_path / "stop-writer"
    writer_code = """
import sqlite3, sys, time
from pathlib import Path
db = sqlite3.connect(sys.argv[1], timeout=3)
stop = Path(sys.argv[2])
number = 1
while not stop.exists():
    db.execute("INSERT INTO revisions VALUES ('viwiki', ?, 1767225600, NULL, 4)", (number,))
    db.commit()
    number += 1
    time.sleep(0.02)
db.close()
"""
    child_code = (
        "import os,sqlite3,sys,time; from pathlib import Path; "
        "assert os.read(0,1) == b'G'; db=sqlite3.connect(sys.argv[1]); db.execute('BEGIN'); "
        "db.execute('SELECT count(*) FROM revisions').fetchone(); "
        "Path(sys.argv[2]).write_text(str(os.getpid())); time.sleep(30)"
    )
    parent_code = (
        "import sys,time; from pathlib import Path; "
        "from ingestion.collector.app.history_eks_snapshot_supervisor import _run_child,_wal_size; "
        "p=Path(sys.argv[1]); source=p/'source.sqlite'; "
        "cmd=[sys.executable,'-c',sys.argv[2],str(source),str(p/'child-started')]; "
        "_run_child(cmd,stdout_path=p/'stdout',stderr_path=p/'stderr',deadline=time.monotonic()+20,"
        "source=source,work_dir=p,initial_wal_bytes=_wal_size(source),"
        "max_wal_growth_bytes=256*1024*1024,min_free_bytes=1,max_job_bytes=256*1024*1024)"
    )
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        store.begin_reconciliation("viwiki", frontier="2026-01-02T00:00:00Z",
                                   query_start="2026-01-01T23:55:00Z", query_end="2026-01-02T00:05:00Z")
        writer = subprocess.Popen([sys.executable, "-c", writer_code, str(source), str(stop)])
        parent = None
        child_pid = None
        try:
            deadline = time.monotonic() + 5
            while store.db.execute("SELECT count(*) FROM revisions").fetchone()[0] < 2:
                assert writer.poll() is None and time.monotonic() < deadline
                time.sleep(0.02)
            parent = subprocess.Popen([sys.executable, "-c", parent_code, str(tmp_path), child_code])
            deadline = time.monotonic() + 5
            while not started.exists():
                assert parent.poll() is None and time.monotonic() < deadline
                time.sleep(0.02)
            child_pid = int(started.read_text(encoding="utf-8"))
            before = store.db.execute("SELECT count(*) FROM revisions").fetchone()[0]
            parent.kill()
            parent.wait(timeout=5)
            deadline = time.monotonic() + 5
            while _pid_running(child_pid) and time.monotonic() < deadline:
                time.sleep(0.02)
            assert not _pid_running(child_pid)
            deadline = time.monotonic() + 5
            after = before
            while after <= before and writer.poll() is None and time.monotonic() < deadline:
                time.sleep(0.02)
                after = store.db.execute("SELECT count(*) FROM revisions").fetchone()[0]
            assert writer.poll() is None and after > before
            assert store.db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
            assert Path(str(source) + "-wal").exists()
            assert store.db.execute("SELECT count(*) FROM reconciliation_fences").fetchone() == (1,)
        finally:
            if parent is not None and parent.poll() is None:
                parent.kill()
                parent.wait(timeout=5)
            if child_pid is not None and _pid_running(child_pid):
                os.kill(child_pid, signal.SIGTERM)
            stop.write_text("stop", encoding="utf-8")
            try:
                writer.wait(timeout=5)
            except subprocess.TimeoutExpired:
                writer.kill()
                writer.wait(timeout=5)


def test_child_crash_is_rejected(tmp_path):
    with pytest.raises(RuntimeError, match="child"):
        _supervise([sys.executable, "-c", "import os; os.read(0,1); raise SystemExit(7)"], tmp_path)


def test_wal_growth_kills_child(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot_supervisor as supervisor

    children = []
    def start(*args, **kwargs):
        child = subprocess.Popen(*args, **kwargs)
        children.append(child)
        return child

    sizes = iter((0, 2048))
    monkeypatch.setattr(supervisor, "_wal_size", lambda _: next(sizes))
    with pytest.raises(ValueError, match="WAL"):
        _supervise([sys.executable, "-c", "import time; time.sleep(5)"], tmp_path, factory=start)
    assert children and children[0].poll() is not None


def test_fast_child_cannot_bypass_final_wal_check(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot_supervisor as supervisor

    class Finished:
        returncode = 0
        def __init__(self, fd):
            self.fd = os.dup(fd)
        def poll(self):
            return 0
        def wait(self, timeout=None):
            os.close(self.fd)
            return 0

    sizes = iter((0, 2048))
    monkeypatch.setattr(supervisor, "_wal_size", lambda _: next(sizes))
    with pytest.raises(ValueError, match="WAL"):
        _supervise([sys.executable, "-c", "pass"], tmp_path, factory=lambda *a, **kw: Finished(kw["stdin"]),
                   job_factory=_NoopJob)


def test_disk_reserve_breach_kills_child(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot_supervisor as supervisor

    class Space:
        free = 0

    children = []
    def start(*args, **kwargs):
        child = subprocess.Popen(*args, **kwargs)
        children.append(child)
        return child

    monkeypatch.setattr(supervisor.shutil, "disk_usage", lambda _: Space())
    with pytest.raises(ValueError, match="disk"):
        _supervise([sys.executable, "-c", "import time; time.sleep(5)"], tmp_path, factory=start)
    assert children and children[0].poll() is not None


def test_unreaped_child_preserves_work_directory(tmp_path, monkeypatch):
    from ingestion.collector.app import history_eks_snapshot_supervisor as supervisor

    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        def stuck(*args, **kwargs):
            raise supervisor.ChildNotReaped("synthetic")
        monkeypatch.setattr(supervisor, "_run_child", stuck)
        with pytest.raises(supervisor.ChildNotReaped):
            snapshot_supervised(source, output, wiki="viwiki", timeout_seconds=5,
                                max_wal_growth_bytes=1024, min_free_bytes=1, max_job_bytes=1024)
    assert not output.exists() and len(list(tmp_path.glob(".history-supervisor-*"))) == 1


def test_kill_failure_is_reported_as_unreaped_child(tmp_path):
    from ingestion.collector.app import history_eks_snapshot_supervisor as supervisor

    class Stuck:
        def __init__(self, fd):
            self.fd = os.dup(fd)
        def poll(self):
            return None
        def kill(self):
            raise PermissionError("synthetic")

    fake = []
    def factory(*args, **kwargs):
        fake.append(Stuck(kwargs["stdin"]))
        return fake[-1]
    try:
        with pytest.raises(supervisor.ChildNotReaped):
            _supervise([sys.executable, "-c", "pass"], tmp_path, seconds=0.05,
                       factory=factory, job_factory=_NoopJob)
    finally:
        for item in fake:
            os.close(item.fd)


def test_supervised_snapshot_publishes_only_after_verified(tmp_path):
    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        report = snapshot_supervised(source, output, wiki="viwiki", timeout_seconds=20,
                                     max_wal_growth_bytes=1024 * 1024, min_free_bytes=1,
                                     max_job_bytes=10 * 1024 * 1024)
        assert report["wiki"] == "viwiki" and report["cutover_proven"] is False
        assert store.db.execute("SELECT wiki FROM state").fetchone() == ("viwiki",)
    assert output.is_file() and not list(tmp_path.glob(".history-supervisor-*"))


def test_failed_snapshot_never_publishes_and_cleans_only_job_directory(tmp_path):
    source, output = tmp_path / "live.sqlite", tmp_path / "snapshot.sqlite"
    sentinel = tmp_path / "untouched"
    sentinel.write_text("preserve", encoding="utf-8")
    with ContinuityStore(source) as store:
        store.bootstrap("viwiki", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", [])
        with pytest.raises(RuntimeError, match="child"):
            snapshot_supervised(source, output, wiki="enwiki", timeout_seconds=20,
                                max_wal_growth_bytes=1024 * 1024, min_free_bytes=1,
                                max_job_bytes=10 * 1024 * 1024)
        assert store.db.execute("SELECT wiki FROM state").fetchone() == ("viwiki",)
    assert not output.exists() and sentinel.read_text(encoding="utf-8") == "preserve"
    assert not list(tmp_path.glob(".history-supervisor-*"))
