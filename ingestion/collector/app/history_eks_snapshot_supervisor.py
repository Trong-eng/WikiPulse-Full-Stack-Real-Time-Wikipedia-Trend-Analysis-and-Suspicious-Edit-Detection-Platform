"""Isolated, deadline-supervised SQLite snapshot; never fences a source writer.

Verification proves consistency of one exported SQLite database only. It does
not prove a simultaneous worker/stage snapshot or authorize a cutover. The OS
must be able to schedule and terminate the child for the deadline to be enforced.
"""

import argparse
import hashlib
import json
import math
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import closing
from pathlib import Path

from ingestion.collector.app.history_continuity import APPLICATION_ID
from ingestion.collector.app.history_eks_snapshot import (
    _wal_size,
    snapshot_canonical,
    validate_capture_receipt,
)


class ChildNotReaped(RuntimeError):
    """The exact child did not exit; its work directory must be retained."""


def _is_windows():
    return sys.platform == "win32"


class _WindowsJob:
    """Keep exactly one child in a non-inheritable kill-on-close job object."""

    def __init__(self):
        if not _is_windows():
            raise RuntimeError("snapshot containment is only supported on Windows")
        import ctypes
        from ctypes import wintypes

        class BasicLimit(ctypes.Structure):
            _fields_ = [("per_process_time", ctypes.c_longlong), ("per_job_time", ctypes.c_longlong),
                        ("flags", wintypes.DWORD), ("min_working_set", ctypes.c_size_t),
                        ("max_working_set", ctypes.c_size_t), ("active_process_limit", wintypes.DWORD),
                        ("affinity", ctypes.c_size_t), ("priority_class", wintypes.DWORD),
                        ("scheduling_class", wintypes.DWORD)]

        class IoCounters(ctypes.Structure):
            _fields_ = [(name, ctypes.c_ulonglong) for name in
                        ("read_ops", "write_ops", "other_ops", "read_bytes", "write_bytes", "other_bytes")]

        class ExtendedLimit(ctypes.Structure):
            _fields_ = [("basic", BasicLimit), ("io", IoCounters), ("process_memory", ctypes.c_size_t),
                        ("job_memory", ctypes.c_size_t), ("peak_process_memory", ctypes.c_size_t),
                        ("peak_job_memory", ctypes.c_size_t)]

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
        kernel.CreateJobObjectW.restype = wintypes.HANDLE
        kernel.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
        kernel.SetInformationJobObject.restype = wintypes.BOOL
        kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        kernel.AssignProcessToJobObject.restype = wintypes.BOOL
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel.CloseHandle.restype = wintypes.BOOL
        self._kernel, self._ctypes = kernel, ctypes
        self._handle = kernel.CreateJobObjectW(None, None)
        if not self._handle:
            raise OSError(ctypes.get_last_error(), "cannot create snapshot job object")
        limits = ExtendedLimit()
        limits.basic.flags = 0x00002000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        if not kernel.SetInformationJobObject(self._handle, 9, ctypes.byref(limits), ctypes.sizeof(limits)):
            error = ctypes.get_last_error()
            kernel.CloseHandle(self._handle)
            self._handle = None
            raise OSError(error, "cannot configure snapshot job object")

    def assign(self, child):
        if not self._kernel.AssignProcessToJobObject(self._handle, int(child._handle)):
            raise OSError(self._ctypes.get_last_error(), "cannot assign snapshot child")

    def close(self):
        if self._handle:
            if not self._kernel.CloseHandle(self._handle):
                raise OSError(self._ctypes.get_last_error(), "cannot close snapshot job object")
            self._handle = None


def _stop_child(child):
    try:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=5)
    except ProcessLookupError:
        # A competing exit can race kill(); still establish that it was reaped.
        try:
            child.wait(timeout=5)
        except (subprocess.TimeoutExpired, OSError) as exc:
            raise ChildNotReaped("snapshot child did not terminate; work directory retained") from exc
    except (subprocess.TimeoutExpired, OSError) as exc:
        raise ChildNotReaped("snapshot child did not terminate; work directory retained") from exc


def _job_bytes(work_dir):
    return sum(path.stat().st_size for path in work_dir.iterdir() if path.is_file() and not path.is_symlink())


def _watch_parent():
    """Wait for containment assignment before starting any SQLite operation."""
    if os.read(0, 1) != b"G":
        os._exit(74)

    def watch():
        try:
            os.read(0, 1)
        finally:
            os._exit(74)
    threading.Thread(target=watch, name="snapshot-parent-watch", daemon=True).start()


def _run_child(command, *, stdout_path, stderr_path, deadline, source, work_dir, initial_wal_bytes,
               max_wal_growth_bytes, min_free_bytes, max_job_bytes, process_factory=subprocess.Popen,
               job_factory=_WindowsJob):
    """Run one exact child and always reap it before returning or raising."""
    def guard():
        if time.monotonic() >= deadline:
            raise TimeoutError("snapshot supervisor deadline exceeded")
        if _wal_size(source) > initial_wal_bytes + max_wal_growth_bytes:
            raise ValueError("WAL growth limit exceeded")
        if min(shutil.disk_usage(work_dir).free, shutil.disk_usage(source.parent).free) < min_free_bytes:
            raise ValueError("snapshot disk reserve breached")
        if _job_bytes(work_dir) > max_job_bytes:
            raise ValueError("snapshot work size limit exceeded")

    with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
        try:
            job = job_factory()
        except OSError as exc:
            raise RuntimeError("snapshot containment setup failed") from exc
        flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        try:
            read_fd, write_fd = os.pipe()
        except OSError:
            job.close()
            raise
        try:
            try:
                child = process_factory(command, stdin=read_fd, stdout=stdout, stderr=stderr,
                                        shell=False, creationflags=flags)
            finally:
                os.close(read_fd)
            try:
                try:
                    job.assign(child)
                except OSError as exc:
                    raise RuntimeError("snapshot containment assignment failed") from exc
                guard()
                try:
                    if os.write(write_fd, b"G") != 1:
                        raise OSError("snapshot containment handshake failed")
                except OSError as exc:
                    raise RuntimeError("snapshot containment handshake failed") from exc
                while child.poll() is None:
                    guard()
                    time.sleep(min(0.05, max(0, deadline - time.monotonic())))
                guard()
                if child.returncode:
                    raise RuntimeError("snapshot child failed")
                child.wait()
            except BaseException:
                _stop_child(child)
                raise
        finally:
            try:
                os.close(write_fd)
            finally:
                try:
                    job.close()
                except OSError as exc:
                    raise ChildNotReaped("cannot close snapshot job; work directory retained") from exc


def _read_report(path):
    if not path.is_file() or path.is_symlink() or path.stat().st_size > 65536:
        raise ValueError("invalid snapshot report")
    result = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(result, dict):
        raise ValueError("invalid snapshot report")
    return result


def _verify_snapshot(path, report, *, wiki, require_unfenced):
    if path.is_symlink() or not path.is_file():
        raise ValueError("missing snapshot")
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    receipt = report.get("capture_receipt")
    validate_capture_receipt(receipt, expected_sha256=report.get("capture_receipt_sha256"),
                             expected_wiki=wiki, expected_snapshot_sha256=digest)
    if report.get("sha256") != digest or report.get("bytes") != path.stat().st_size:
        raise ValueError("snapshot report mismatch")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        if (db.execute("PRAGMA application_id").fetchone() != (APPLICATION_ID,)
                or db.execute("PRAGMA user_version").fetchone() != (2,)
                or db.execute("PRAGMA journal_mode").fetchone() != ("delete",)
                or db.execute("PRAGMA quick_check").fetchone() != ("ok",)):
            raise ValueError("invalid snapshot database")
        state = db.execute("SELECT wiki,scope_start,tx,generation FROM state").fetchall()
        if state != [(wiki, receipt["scope_start"], receipt["tx"], receipt["generation"])]:
            raise ValueError("snapshot state does not match receipt")
        for table, field in (("reconciliation_fences", "fence_count"), ("conflicts", "conflict_count")):
            count = db.execute(f"SELECT count(*) FROM {table} WHERE wiki=?", (wiki,)).fetchone()[0]
            if count != receipt[field] or (require_unfenced and count):
                raise ValueError("snapshot fence or conflict mismatch")
    if path.stat().st_size != receipt["snapshot_bytes"]:
        raise ValueError("snapshot size does not match receipt")


def snapshot_supervised(source, output, *, wiki, timeout_seconds=600, max_wal_growth_bytes=1024**3,
                        min_free_bytes=1024**3, max_job_bytes=16 * 1024**3,
                        require_unfenced=False, wait_unfenced_seconds=0):
    """Publish a validated backup or leave the source and final destination alone."""
    if not _is_windows():
        raise RuntimeError("snapshot containment is only supported on Windows")
    if (wiki not in {"enwiki", "viwiki"} or type(timeout_seconds) not in (int, float)
            or not math.isfinite(timeout_seconds) or timeout_seconds <= 0
            or any(type(value) is not int or value < 1 for value in
                   (max_wal_growth_bytes, min_free_bytes, max_job_bytes))
            or type(require_unfenced) is not bool or type(wait_unfenced_seconds) not in (int, float)
            or not math.isfinite(wait_unfenced_seconds) or wait_unfenced_seconds < 0
            or (wait_unfenced_seconds and not require_unfenced)):
        raise ValueError("invalid supervisor configuration")
    source, output = Path(source).absolute(), Path(output).absolute()
    if any(part.is_symlink() for path in (source, output) for part in (path, *path.parents)):
        raise ValueError("symlink paths are not allowed")
    if not source.is_file() or not output.parent.is_dir():
        raise ValueError("source or output directory unavailable")
    if output.exists():
        raise FileExistsError(output)
    if min(shutil.disk_usage(output.parent).free, shutil.disk_usage(source.parent).free) < min_free_bytes:
        raise ValueError("snapshot disk reserve breached")
    deadline = time.monotonic() + timeout_seconds
    initial_wal = _wal_size(source)
    work_dir = Path(tempfile.mkdtemp(prefix=".history-supervisor-", dir=output.parent))
    preserve = False
    try:
        candidate = work_dir / "snapshot.sqlite"
        report_path = work_dir / "report.json"
        command = [sys.executable, "-m", "ingestion.collector.app.history_eks_snapshot_supervisor", "produce",
                   str(source), str(candidate), "--wiki", wiki, "--timeout-seconds", str(timeout_seconds),
                   "--max-wal-growth-bytes", str(max_wal_growth_bytes)]
        if require_unfenced:
            command.extend(["--require-unfenced", "--wait-unfenced-seconds", str(wait_unfenced_seconds)])
        common = {"deadline": deadline, "source": source, "work_dir": work_dir,
                  "initial_wal_bytes": initial_wal, "max_wal_growth_bytes": max_wal_growth_bytes,
                  "min_free_bytes": min_free_bytes, "max_job_bytes": max_job_bytes}
        _run_child(command, stdout_path=report_path, stderr_path=work_dir / "producer.err", **common)
        verify = [sys.executable, "-m", "ingestion.collector.app.history_eks_snapshot_supervisor", "verify",
                  str(candidate), str(report_path), "--wiki", wiki]
        if require_unfenced:
            verify.append("--require-unfenced")
        _run_child(verify, stdout_path=work_dir / "verify.out", stderr_path=work_dir / "verify.err", **common)
        report = _read_report(report_path)
        if time.monotonic() >= deadline:
            raise TimeoutError("snapshot supervisor deadline exceeded")
        os.link(candidate, output)
        return report
    except ChildNotReaped:
        preserve = True
        raise
    finally:
        if not preserve:
            # The directory is created by this invocation, directly beneath the
            # checked destination parent; never clean source or sibling paths.
            if work_dir.resolve().parent != output.parent.resolve() or not work_dir.name.startswith(".history-supervisor-"):
                raise ValueError("unsafe snapshot work directory")
            shutil.rmtree(work_dir)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    produce = commands.add_parser("produce")
    produce.add_argument("source", type=Path)
    produce.add_argument("snapshot", type=Path)
    produce.add_argument("--timeout-seconds", type=float, required=True)
    produce.add_argument("--max-wal-growth-bytes", type=int, required=True)
    produce.add_argument("--wait-unfenced-seconds", type=float, default=0)
    verify = commands.add_parser("verify")
    verify.add_argument("snapshot", type=Path)
    verify.add_argument("report", type=Path)
    for sub in (produce, verify):
        sub.add_argument("--wiki", choices=("enwiki", "viwiki"), required=True)
        sub.add_argument("--require-unfenced", action="store_true")
    args = parser.parse_args(argv)
    _watch_parent()
    if args.action == "produce":
        report = snapshot_canonical(args.source, args.snapshot, wiki=args.wiki,
                                    timeout_seconds=args.timeout_seconds,
                                    max_wal_growth_bytes=args.max_wal_growth_bytes,
                                    require_unfenced=args.require_unfenced,
                                    wait_unfenced_seconds=args.wait_unfenced_seconds)
        print(json.dumps(report, sort_keys=True))
    else:
        _verify_snapshot(args.snapshot.absolute(), _read_report(args.report), wiki=args.wiki,
                         require_unfenced=args.require_unfenced)


if __name__ == "__main__":
    main()
