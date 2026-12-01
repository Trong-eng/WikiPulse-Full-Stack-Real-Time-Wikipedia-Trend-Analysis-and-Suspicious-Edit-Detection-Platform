"""Copy pinned publication bytes only; no source completeness or cutover proof.

Destination must be a new directory under an exclusively controlled parent. The
source may change while copied: a copy is accepted only when it matches the
independently pinned digest and the source file identity stays stable.
"""

import hashlib
import os
import shutil
import stat
from pathlib import Path

from ingestion.collector.app.history_eks_transfer import FILES, _file, validate_manifest

CHUNK_BYTES = 1024 * 1024
CACHE_RELEASE_BYTES = 64 * 1024 * 1024
PUBLICATION_FILES = FILES - {"canonical.sqlite"}
MARKER = "_PUBLICATION_COPY_VERIFIED"


def _identity(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _path_fd_identity(info):
    # Windows can report different ctime values for path and descriptor stats.
    # Compare ctime only within the same stat mechanism before/after copy.
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def _check_path(path):
    if any(part.is_symlink() for part in (path, *path.parents)):
        raise ValueError("symlink paths are not allowed")


def _advise(fd, offset, length):
    advise = getattr(os, "posix_fadvise", None)
    advice = getattr(os, "POSIX_FADV_DONTNEED", None)
    if callable(advise) and advice is not None and length:
        try:
            advise(fd, offset, length, advice)
        except OSError:
            pass  # Advisory only; data verification remains mandatory.


def _sync(stream):
    stream.flush()
    sync = getattr(os, "fdatasync", None)
    (sync if callable(sync) else os.fsync)(stream.fileno())


def _verified_file(path, info, *, release_cache=False):
    _check_path(path)
    if not path.is_file() or path.stat().st_size != info["bytes"]:
        raise ValueError("publication copy size mismatch")
    with path.open("rb") as stream:
        if not release_cache:
            actual = hashlib.file_digest(stream, "sha256").hexdigest()
        else:
            digest, remaining, offset, pending = hashlib.sha256(), info["bytes"], 0, 0
            while remaining:
                block = stream.read(min(CHUNK_BYTES, remaining))
                if not block:
                    raise ValueError("publication copy shrank while verifying")
                digest.update(block)
                remaining -= len(block)
                pending += len(block)
                if pending >= CACHE_RELEASE_BYTES:
                    _advise(stream.fileno(), offset, pending)
                    offset += pending
                    pending = 0
            if stream.read(1):
                raise ValueError("publication copy grew while verifying")
            _advise(stream.fileno(), offset, pending)
            actual = digest.hexdigest()
    if actual != info["sha256"]:
        raise ValueError("publication copy checksum mismatch")


def _copy_one(source, output, info, *, release_cache=False):
    before = source.lstat()
    if not stat.S_ISREG(before.st_mode) or before.st_size != info["bytes"]:
        raise ValueError("invalid source file")
    output.parent.mkdir(exist_ok=True)
    with source.open("rb") as stream, output.open("xb") as target:
        opened = os.fstat(stream.fileno())
        if _path_fd_identity(opened) != _path_fd_identity(before):
            raise ValueError("source changed before copy")
        remaining, offset, pending = info["bytes"], 0, 0
        while remaining:
            block = stream.read(min(CHUNK_BYTES, remaining))
            if not block:
                raise ValueError("source shrank during copy")
            target.write(block)
            remaining -= len(block)
            pending += len(block)
            if release_cache and pending >= CACHE_RELEASE_BYTES:
                _sync(target)
                _advise(stream.fileno(), offset, pending)
                _advise(target.fileno(), offset, pending)
                offset += pending
                pending = 0
        if stream.read(1):
            raise ValueError("source grew during copy")
        if release_cache and pending:
            _sync(target)
            _advise(stream.fileno(), offset, pending)
            _advise(target.fileno(), offset, pending)
        if _identity(os.fstat(stream.fileno())) != _identity(opened):
            raise ValueError("source changed during copy")
    _check_path(source)
    if _identity(source.lstat()) != _identity(before):
        raise ValueError("source identity changed after copy")
    # A buffered reader may have already read bytes that are then rewritten on
    # disk; on Windows an immediate rewrite can also leave timestamps unchanged.
    # Re-hash the source through a fresh handle before accepting the copy.
    _verified_file(source, info, release_cache=release_cache)
    if _identity(source.lstat()) != _identity(before):
        raise ValueError("source identity changed during verification")
    _verified_file(output, info, release_cache=release_cache)


def copy_publication(root, destination, manifest, *, expected_sha256, expected_wiki, expected_version,
                     release_cache=False):
    """Create a private, byte-verified five-file copy, with no canonical data."""
    validate_manifest(manifest, expected_sha256=expected_sha256, expected_wiki=expected_wiki,
                      expected_version=expected_version)
    if type(release_cache) is not bool:
        raise ValueError("release_cache must be a boolean")
    root = Path(os.path.abspath(root))
    destination = Path(os.path.abspath(destination))
    _check_path(root)
    _check_path(destination)
    if root == destination or root in destination.parents or destination in root.parents:
        raise ValueError("source and destination must be separate")
    if not root.is_dir() or not destination.parent.is_dir():
        raise ValueError("source or destination parent is missing")
    # mkdir is exclusive: an existing path is never removed or modified.
    destination.mkdir()
    created = destination.lstat()
    try:
        for name in sorted(PUBLICATION_FILES):
            _copy_one(_file(root, name), destination.joinpath(*name.split("/")), manifest["files"][name],
                      release_cache=release_cache)
        for name in sorted(PUBLICATION_FILES):
            _verified_file(destination.joinpath(*name.split("/")), manifest["files"][name],
                           release_cache=release_cache)
        with (destination / MARKER).open("x", encoding="utf-8", newline="\n") as marker:
            marker.write(expected_sha256 + "\n")
    except BaseException:
        # Never remove an existing/replaced destination. The caller must keep
        # the parent exclusive; if identity changed leave it unmarked instead.
        try:
            current = destination.lstat()
            if (not stat.S_ISLNK(current.st_mode)
                    and (created.st_dev, created.st_ino) == (current.st_dev, current.st_ino)):
                shutil.rmtree(destination)
        except OSError:
            pass
        raise
