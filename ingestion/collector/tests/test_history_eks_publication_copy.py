"""A five-file verified copy is never a continuity or cutover proof."""
import hashlib
import json
from pathlib import Path

import pytest

from ingestion.collector.app.history_eks_transfer import FILES, build_manifest


@pytest.fixture
def bundle(tmp_path):
    root = tmp_path / "source"
    (root / "publication").mkdir(parents=True)
    for index, name in enumerate(sorted(FILES)):
        (root / name).write_bytes(bytes([index + 1]) * 64)
    manifest = build_manifest(root, wiki="viwiki", version="a" * 64)
    sha = hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return root, manifest, sha, tmp_path / "copy"


def call(bundle, **options):
    from ingestion.collector.app.history_eks_publication_copy import copy_publication
    root, manifest, sha, dest = bundle
    return copy_publication(root, dest, manifest, expected_sha256=sha,
                            expected_wiki="viwiki", expected_version="a" * 64, **options)


def test_copies_only_five_pinned_files_and_marks_bytes_only(bundle):
    root, _, sha, dest = bundle
    before = {name: (root / name).read_bytes() for name in FILES}
    call(bundle)
    expected = FILES - {"canonical.sqlite"}
    assert {p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file()} == (
        expected | {"_PUBLICATION_COPY_VERIFIED"})
    assert (dest / "_PUBLICATION_COPY_VERIFIED").read_text() == sha + "\n"
    assert all((dest / name).read_bytes() == before[name] for name in expected)
    assert all((root / name).read_bytes() == before[name] for name in FILES)


@pytest.mark.parametrize("release_cache", [False, True])
@pytest.mark.parametrize("defect", ["checksum", "missing", "size", "manifest", "traversal"])
def test_failure_removes_only_new_destination(bundle, defect, release_cache):
    root, manifest, sha, dest = bundle
    target = root / "page-index.sqlite"
    if defect == "checksum":
        target.write_bytes(b"x" * target.stat().st_size)
    elif defect == "missing":
        target.unlink()
    elif defect == "size":
        target.write_bytes(b"short")
    elif defect == "manifest":
        bundle = root, manifest, "0" * 64, dest
    else:
        manifest["files"]["../../outside"] = manifest["files"].pop("canonical.sqlite")
        sha = hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        bundle = root, manifest, sha, dest
    with pytest.raises((ValueError, OSError)):
        call(bundle, release_cache=release_cache)
    assert not dest.exists()


def test_existing_destination_is_never_modified_or_deleted(bundle):
    dest = bundle[-1]
    dest.mkdir()
    (dest / "keep").write_text("unchanged")
    with pytest.raises(FileExistsError):
        call(bundle)
    assert (dest / "keep").read_text() == "unchanged"


def test_canonical_file_is_not_required_or_copied(bundle):
    (bundle[0] / "canonical.sqlite").unlink()
    call(bundle)
    assert not (bundle[-1] / "canonical.sqlite").exists()


@pytest.mark.parametrize("release_cache", [False, True])
def test_tamper_with_finished_copy_is_detected_before_marker(bundle, monkeypatch, release_cache):
    from ingestion.collector.app import history_eks_publication_copy as module
    original = module._copy_one
    calls = []

    def corrupt_previous(source, output, info, **kwargs):
        original(source, output, info, **kwargs)
        calls.append(output)
        if len(calls) == 2:
            calls[0].write_bytes(b"x" * calls[0].stat().st_size)

    monkeypatch.setattr(module, "_copy_one", corrupt_previous)
    with pytest.raises(ValueError, match="checksum"):
        call(bundle, release_cache=release_cache)
    assert not bundle[-1].exists()


def test_wrong_identity_is_rejected_before_creating_directory(bundle):
    from ingestion.collector.app.history_eks_publication_copy import copy_publication
    root, manifest, sha, dest = bundle
    with pytest.raises(ValueError):
        copy_publication(root, dest, manifest, expected_sha256=sha,
                         expected_wiki="enwiki", expected_version="a" * 64)
    assert not dest.exists()


def test_file_descriptor_and_path_ctime_can_differ_without_mutation(bundle, monkeypatch):
    from types import SimpleNamespace

    from ingestion.collector.app import history_eks_publication_copy as module
    real_fstat = module.os.fstat

    def fstat_with_distinct_clock(fd):
        actual = real_fstat(fd)
        return SimpleNamespace(st_dev=actual.st_dev, st_ino=actual.st_ino, st_size=actual.st_size,
                               st_mtime_ns=actual.st_mtime_ns, st_ctime_ns=actual.st_ctime_ns + 1000000)

    monkeypatch.setattr(module.os, "fstat", fstat_with_distinct_clock)
    call(bundle)
    assert (bundle[-1] / "_PUBLICATION_COPY_VERIFIED").is_file()


def test_cache_release_is_opt_in_and_never_changes_bytes(bundle, monkeypatch):
    from ingestion.collector.app import history_eks_publication_copy as module
    monkeypatch.setattr(module.os, "posix_fadvise", lambda *args: pytest.fail("hint not expected"), raising=False)
    monkeypatch.setattr(module.os, "fdatasync", lambda *args: pytest.fail("sync not expected"), raising=False)
    call(bundle)
    assert (bundle[-1] / "page-index.sqlite").read_bytes() == (bundle[0] / "page-index.sqlite").read_bytes()


@pytest.mark.parametrize("value", [None, 0, 1, "true"])
def test_cache_release_requires_explicit_boolean(bundle, value):
    with pytest.raises(ValueError, match="release_cache"):
        call(bundle, release_cache=value)
    assert not bundle[-1].exists()


def test_opt_in_syncs_and_advises_bounded_ranges(bundle, monkeypatch):
    from ingestion.collector.app import history_eks_publication_copy as module
    syncs, hints, events = [], [], []
    real_fsync = module.os.fsync
    monkeypatch.setattr(module, "CHUNK_BYTES", 8)
    monkeypatch.setattr(module, "CACHE_RELEASE_BYTES", 16, raising=False)
    monkeypatch.setattr(module.os, "POSIX_FADV_DONTNEED", 4, raising=False)
    def sync(fd):
        syncs.append(fd)
        events.append(("sync", fd))
        real_fsync(fd)
    def advise(fd, offset, length, advice):
        hints.append((fd, offset, length, advice))
        events.append(("hint", fd, offset, length))
    monkeypatch.setattr(module.os, "fdatasync", sync, raising=False)
    monkeypatch.setattr(module.os, "posix_fadvise", advise, raising=False)
    call(bundle, release_cache=True)
    assert len(syncs) == 20  # Five 64-byte files, four 16-byte ranges per copy.
    assert len(hints) == 100  # Copy, source verification and two destination verification passes.
    assert all(offset in {0, 16, 32, 48} and length == 16 and advice == 4
               for _, offset, length, advice in hints)
    for index, event in enumerate(events):
        if event[0] == "sync":
            assert events[index + 1][0] == events[index + 2][0] == "hint"
            assert events[index + 2][1] == event[1]  # destination descriptor
            assert events[index + 1][2:] == events[index + 2][2:]
    assert (bundle[-1] / "page-index.sqlite").read_bytes() == (bundle[0] / "page-index.sqlite").read_bytes()


@pytest.mark.parametrize("mode", ["missing", "unsupported"])
def test_cache_hint_unavailable_is_optional(bundle, monkeypatch, mode):
    from ingestion.collector.app import history_eks_publication_copy as module
    if mode == "missing":
        monkeypatch.delattr(module.os, "posix_fadvise", raising=False)
    else:
        monkeypatch.setattr(module.os, "POSIX_FADV_DONTNEED", 4, raising=False)
        def unsupported(*args):
            raise OSError("synthetic unavailable hint")
        monkeypatch.setattr(module.os, "posix_fadvise", unsupported, raising=False)
    call(bundle, release_cache=True)
    assert (bundle[-1] / "_PUBLICATION_COPY_VERIFIED").is_file()


def test_sync_failure_fails_closed_and_removes_new_destination(bundle, monkeypatch):
    from ingestion.collector.app import history_eks_publication_copy as module
    def broken(fd):
        raise OSError("synthetic sync failure")
    monkeypatch.setattr(module.os, "fdatasync", broken, raising=False)
    with pytest.raises(OSError, match="sync failure"):
        call(bundle, release_cache=True)
    assert not bundle[-1].exists()


def test_missing_fdatasync_uses_fsync(bundle, monkeypatch):
    from ingestion.collector.app import history_eks_publication_copy as module
    calls, real_sync = [], module.os.fsync
    monkeypatch.delattr(module.os, "fdatasync", raising=False)
    def sync(fd):
        calls.append(fd)
        real_sync(fd)
    monkeypatch.setattr(module.os, "fsync", sync)
    call(bundle, release_cache=True)
    assert len(calls) == 5


def test_copy_refuses_destination_inside_source(bundle):
    root, manifest, sha, _ = bundle
    with pytest.raises(ValueError):
        call((root, manifest, sha, root / "new-copy"))
    assert not (root / "new-copy").exists()


@pytest.mark.parametrize("name", ["page-index.sqlite", "publication"])
def test_copy_rejects_source_symlink(bundle, name, tmp_path):
    root, _, _, _ = bundle
    target = root / name
    moved = tmp_path / ("moved-" + target.name)
    target.rename(moved)
    try:
        target.symlink_to(moved, target_is_directory=moved.is_dir())
    except (OSError, NotImplementedError):
        pytest.skip("symlinks unavailable")
    with pytest.raises((ValueError, OSError)):
        call(bundle)
    assert not bundle[-1].exists()


@pytest.mark.parametrize("release_cache", [False, True])
@pytest.mark.parametrize("mutation", ["truncate", "grow", "rewrite"])
def test_source_size_change_during_copy_fails_closed(bundle, monkeypatch, mutation, release_cache):
    from ingestion.collector.app import history_eks_publication_copy as module
    root, _, _, dest = bundle
    target = root / "page-index.sqlite"
    original_open = Path.open
    monkeypatch.setattr(module, "CHUNK_BYTES", 8)

    class MutatingReader:
        def __init__(self, stream):
            self.stream, self.done = stream, False
        def __enter__(self): return self
        def __exit__(self, *args): self.stream.close()
        def fileno(self): return self.stream.fileno()
        def read(self, size=-1):
            block = self.stream.read(size)
            if not self.done:
                self.done = True
                with original_open(target, "ab" if mutation == "grow" else "r+b") as stream:
                    if mutation == "grow":
                        stream.write(b"z")
                    elif mutation == "rewrite":
                        stream.seek(32)
                        stream.write(b"z")
                    else:
                        stream.truncate(8)
            return block

    def patched_open(path, mode="r", *args, **kwargs):
        stream = original_open(path, mode, *args, **kwargs)
        return MutatingReader(stream) if path == target and mode == "rb" else stream

    monkeypatch.setattr(Path, "open", patched_open)
    with pytest.raises((ValueError, OSError)):
        call(bundle, release_cache=release_cache)
    assert not dest.exists()
