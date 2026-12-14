"""Tests of part files: creation, writes, publication and cleanup."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import os
import stat
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from peers._transfer import _libc, _part, _quota
from peers._transfer._part import (
    ID_LENGTH,
    PUBLISHED_PREFIX,
    ChecksumMismatch,
    SizeMismatch,
    WriteFailed,
)
from peers._transfer._policy import Policy
from peers._transfer._quota import NoSpace
from peers._transfer._recvdir import DirError, ReceiveDir, open_receive_dir


@pytest.fixture(autouse=True)
def clean_registries() -> Iterator[None]:
    _quota._RESERVATIONS.clear()
    _quota._REGISTERED.clear()
    yield
    _quota._RESERVATIONS.clear()
    _quota._REGISTERED.clear()


def policy(**overrides: object) -> Policy:
    values: dict[str, object] = {
        "receive_dir": "",
        "receive_quota_mib": 1024,
        "min_free_mib": 0,
        "no_write_dirs": [],
        "never_send": [],
        "offer_lifetime": 1800.0,
        "resume_window": 300.0,
        "stall_timeout": 120.0,
    }
    values.update(overrides)
    return Policy(**values)  # type: ignore[arg-type]


def opened(tmp_path: Path, create: bool = True) -> ReceiveDir:
    return open_receive_dir(
        policy(),
        work_dir=str(tmp_path),
        create=create,
        report=lambda kind, detail: None,
    )


def part_names(directory: ReceiveDir) -> list[str]:
    return [n for n in os.listdir(directory.path) if n.startswith(".peers-part-")]


def make_part(directory: ReceiveDir, size: int) -> _part.Part:
    return _part.create_part(directory, directory.reserve(size, policy()))


def test_a_verified_part_is_published_under_a_random_name(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    part = make_part(directory, 1000)
    assert len(part_names(directory)) == 1
    assert all(name.startswith(".") for name in os.listdir(directory.path))
    part.write_at(0, b"x" * 1000)
    assert part.verified == 1000
    published = part.finish(hashlib.sha256(b"x" * 1000).hexdigest())
    name = os.path.basename(published)
    assert name.startswith(PUBLISHED_PREFIX)
    assert len(name) == len(PUBLISHED_PREFIX) + ID_LENGTH
    assert stat.S_IMODE(os.stat(published).st_mode) == 0o600
    assert Path(published).read_bytes() == b"x" * 1000
    assert part_names(directory) == []
    directory.close()


def test_a_taken_published_name_draws_another(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ids = iter(["p" * ID_LENGTH, "q" * ID_LENGTH, "r" * ID_LENGTH])
    monkeypatch.setattr(_part, "draw_id", lambda: next(ids))
    directory = opened(tmp_path)
    target = tmp_path / "target"
    target.write_bytes(b"original")
    taken = Path(directory.path) / (PUBLISHED_PREFIX + "q" * ID_LENGTH)
    taken.symlink_to(target)
    part = make_part(directory, 4)
    part.write_at(0, b"data")
    published = part.finish(hashlib.sha256(b"data").hexdigest())
    assert os.path.basename(published) == PUBLISHED_PREFIX + "r" * ID_LENGTH
    assert Path(published).read_bytes() == b"data"
    assert taken.is_symlink()
    assert target.read_bytes() == b"original"
    directory.close()


def test_a_write_past_the_size_changes_nothing(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    part = make_part(directory, 10)
    part.write_at(0, b"x" * 10)
    with pytest.raises(SizeMismatch):
        part.write_at(10, b"y")
    assert part.verified == 10
    part.abort()
    assert part_names(directory) == []
    directory.close()


def test_a_wrong_checksum_leaves_no_file(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    part = make_part(directory, 4)
    part.write_at(0, b"data")
    with pytest.raises(ChecksumMismatch):
        part.finish("0" * 64)
    part.abort()
    assert part_names(directory) == []
    assert list(os.scandir(directory.path)) == []


def test_a_short_file_fails_the_end_check(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    part = make_part(directory, 4)
    part.write_at(0, b"da")
    with pytest.raises(SizeMismatch):
        part.finish(hashlib.sha256(b"da").hexdigest())
    part.abort()
    directory.close()


def test_an_out_of_order_write_is_refused(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    part = make_part(directory, 10)
    part.write_at(0, b"xxxx")
    with pytest.raises(WriteFailed):
        part.write_at(6, b"yy")
    part.abort()
    directory.close()


def test_no_space_at_the_allocation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def full(fd: int, offset: int, length: int) -> None:
        raise OSError(errno.ENOSPC, "no space")

    monkeypatch.setattr(_libc, "fallocate", full)
    directory = opened(tmp_path)
    part = make_part(directory, 10)
    with pytest.raises(NoSpace):
        part.write_at(0, b"x")
    part.abort()
    assert part_names(directory) == []
    directory.close()


def test_no_space_at_the_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def full(fd: int, offset: int, length: int) -> None:
        return None

    def no_space(fd: int, data: bytes, offset: int) -> int:
        raise OSError(errno.ENOSPC, "no space")

    monkeypatch.setattr(_libc, "fallocate", full)
    monkeypatch.setattr(os, "pwrite", no_space)
    directory = opened(tmp_path)
    part = make_part(directory, 10)
    with pytest.raises(NoSpace):
        part.write_at(0, b"x")
    part.abort()
    assert part_names(directory) == []
    directory.close()


def test_a_segment_is_allocated_only_when_reached(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[int, int]] = []

    def record(fd: int, offset: int, length: int) -> None:
        calls.append((offset, length))

    monkeypatch.setattr(_part, "SEGMENT_BYTES", 4096)
    monkeypatch.setattr(_libc, "fallocate", record)
    directory = opened(tmp_path)
    part = make_part(directory, 10_000)
    part.write_at(0, b"a" * 1000)
    part.write_at(1000, b"a" * 1000)
    part.write_at(2000, b"a" * 3000)
    assert calls == [(0, 4096), (4096, 4096)]
    part.abort()
    directory.close()


def test_a_failed_creation_releases_its_reservation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)

    def full(fd: int, length: int) -> None:
        raise OSError(errno.ENOSPC, "no space")

    monkeypatch.setattr(os, "ftruncate", full)
    with pytest.raises(NoSpace):
        make_part(directory, 10)
    assert _quota._RESERVATIONS.get(_quota.directory_key(directory)) is None
    assert part_names(directory) == []
    directory.close()


def test_a_creation_refused_otherwise_is_a_write_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)

    def denied(*args: object, **kwargs: object) -> int:
        raise OSError(errno.EACCES, "denied")

    monkeypatch.setattr(os, "open", denied)
    with pytest.raises(WriteFailed):
        make_part(directory, 10)
    directory.close()


def test_a_taken_part_name_is_redrawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)
    calls = {"count": 0}
    real_open = os.open

    def flaky(
        name: str, flags: int, mode: int = 0o777, *, dir_fd: int | None = None
    ) -> int:
        if name.startswith(".peers-part-") and calls["count"] < 2:
            calls["count"] += 1
            raise FileExistsError(errno.EEXIST, "exists")
        if dir_fd is None:
            return real_open(name, flags, mode)
        return real_open(name, flags, mode, dir_fd=dir_fd)

    monkeypatch.setattr(os, "open", flaky)
    part = make_part(directory, 1)
    part.abort()
    assert calls["count"] == 2
    directory.close()


def test_the_part_mode_ignores_the_umask(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    previous = os.umask(0o777)
    try:
        part = make_part(directory, 1)
        name = part_names(directory)[0]
        path = os.path.join(directory.path, name)
        assert stat.S_IMODE(os.stat(path).st_mode) == 0o600
        part.abort()
    finally:
        os.umask(previous)
        directory.close()


def test_a_quota_exceeded_allocation_is_no_space(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def full(fd: int, offset: int, length: int) -> None:
        raise OSError(errno.EDQUOT, "quota exceeded")

    monkeypatch.setattr(_libc, "fallocate", full)
    directory = opened(tmp_path)
    part = make_part(directory, 10)
    with pytest.raises(NoSpace):
        part.write_at(0, b"x")
    part.abort()
    directory.close()


def test_a_held_lock_gives_the_last_system_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)
    calls = {"count": 0}

    def busy(fd: int, op: int) -> None:
        calls["count"] += 1
        raise OSError(errno.EWOULDBLOCK, os.strerror(errno.EWOULDBLOCK))

    monkeypatch.setattr(fcntl, "flock", busy)
    with pytest.raises(WriteFailed) as caught:
        make_part(directory, 1)
    assert str(caught.value) == "resource temporarily unavailable"
    assert calls["count"] == 8
    assert part_names(directory) == []
    directory.close()


def test_a_flock_error_other_than_busy_fails_at_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)
    calls = {"count": 0}

    def broken(fd: int, op: int) -> None:
        calls["count"] += 1
        raise OSError(errno.EIO, os.strerror(errno.EIO))

    monkeypatch.setattr(fcntl, "flock", broken)
    with pytest.raises(WriteFailed) as caught:
        make_part(directory, 1)
    assert str(caught.value) == "input/output error"
    assert calls["count"] == 1
    assert part_names(directory) == []
    directory.close()


def test_a_locked_part_name_is_redrawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)
    real_flock = fcntl.flock
    calls = {"count": 0}

    def busy(fd: int, op: int) -> None:
        if calls["count"] == 0:
            calls["count"] += 1
            raise OSError(errno.EWOULDBLOCK, "locked")
        real_flock(fd, op)

    monkeypatch.setattr(fcntl, "flock", busy)
    part = make_part(directory, 1)
    names = part_names(directory)
    assert len(names) == 1
    part.abort()
    directory.close()


def test_a_removed_part_name_is_redrawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)
    real_flock = fcntl.flock
    calls = {"count": 0}

    def remove_once(fd: int, op: int) -> None:
        real_flock(fd, op)
        if calls["count"] == 0:
            calls["count"] += 1
            names = part_names(directory)
            if names:
                os.unlink(os.path.join(directory.path, names[0]))

    monkeypatch.setattr(fcntl, "flock", remove_once)
    part = make_part(directory, 1)
    names = part_names(directory)
    assert len(names) == 1
    named = os.stat(os.path.join(directory.path, names[0]))
    held = os.fstat(part._fd)
    assert (named.st_dev, named.st_ino) == (held.st_dev, held.st_ino)
    part.abort()
    directory.close()


def test_finish_unregisters_the_inode(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    part = make_part(directory, 2)
    part.write_at(0, b"ab")
    name = part_names(directory)[0]
    file_stat = os.stat(os.path.join(directory.path, name))
    key = _quota.directory_key(directory)
    assert _quota.is_registered(key, file_stat.st_dev, file_stat.st_ino)
    part.finish(hashlib.sha256(b"ab").hexdigest())
    assert not _quota.is_registered(key, file_stat.st_dev, file_stat.st_ino)
    part.abort()
    directory.close()


def test_a_part_fifo_does_not_block_opening(tmp_path: Path) -> None:
    received = tmp_path / ".peers-received"
    received.mkdir(mode=0o700)
    os.chmod(received, 0o700)
    os.mkfifo(received / ".peers-part-fifo")
    start = time.monotonic()
    directory = opened(tmp_path)
    try:
        assert time.monotonic() - start < 1.0
    finally:
        directory.close()


def test_a_cleanup_open_error_is_a_dir_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    received = tmp_path / ".peers-received"
    received.mkdir(mode=0o700)
    os.chmod(received, 0o700)
    (received / ".peers-part-broken").write_text("x")
    real_open = os.open

    def broken(path: object, *args: object, **kwargs: object) -> int:
        if isinstance(path, str) and path.startswith(".peers-part-"):
            raise OSError(errno.EIO, "io error")
        return real_open(path, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(os, "open", broken)
    with pytest.raises(DirError) as caught:
        opened(tmp_path)
    assert "io error" in caught.value.cause.lower()


def test_cleanup_deletes_dead_parts_and_keeps_others(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    dead = Path(directory.path) / ".peers-part-dead"
    dead.write_bytes(b"x")
    ours = Path(directory.path) / ".peers-part-ours"
    ours.write_bytes(b"y")
    ours_stat = os.stat(ours)
    _quota.register_inode(
        _quota.directory_key(directory), ours_stat.st_dev, ours_stat.st_ino
    )
    ordinary = Path(directory.path) / "ordinary"
    ordinary.write_bytes(b"z")
    subdir = Path(directory.path) / ".peers-part-dir"
    subdir.mkdir()
    _part.cleanup_parts(directory)
    assert not dead.exists()
    assert ours.exists()
    assert ordinary.exists()
    assert subdir.exists()
    directory.close()


def test_cleanup_skips_an_absent_directory(tmp_path: Path) -> None:
    directory = opened(tmp_path, create=False)
    _part.cleanup_parts(directory)
    directory.close()


def test_publication_falls_back_to_a_no_replace_rename(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unsupported(*args: object, **kwargs: object) -> None:
        raise OSError(errno.EPERM, "hard links are not supported")

    monkeypatch.setattr(os, "link", unsupported)
    directory = opened(tmp_path)
    part = make_part(directory, 4)
    part.write_at(0, b"data")
    published = part.finish(hashlib.sha256(b"data").hexdigest())
    assert Path(published).read_bytes() == b"data"
    assert part_names(directory) == []
    directory.close()


def test_a_sync_failure_is_no_space_or_a_write_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)
    part = make_part(directory, 2)
    part.write_at(0, b"ab")

    def full(fd: int) -> None:
        raise OSError(errno.ENOSPC, "full")

    monkeypatch.setattr(os, "fsync", full)
    with pytest.raises(NoSpace):
        part.finish(hashlib.sha256(b"ab").hexdigest())
    part.abort()

    part = make_part(directory, 2)
    part.write_at(0, b"ab")

    def broken(fd: int) -> None:
        raise OSError(errno.EIO, "io")

    monkeypatch.setattr(os, "fsync", broken)
    with pytest.raises(WriteFailed):
        part.finish(hashlib.sha256(b"ab").hexdigest())
    part.abort()
    directory.close()


def test_a_write_failure_is_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)
    monkeypatch.setattr(_libc, "fallocate", lambda fd, offset, length: None)
    part = make_part(directory, 4)

    def zero(fd: int, data: object, offset: int) -> int:
        return 0

    monkeypatch.setattr(os, "pwrite", zero)
    with pytest.raises(WriteFailed):
        part.write_at(0, b"x")
    part.abort()

    part = make_part(directory, 4)

    def broken(fd: int, data: object, offset: int) -> int:
        raise OSError(errno.EIO, "io")

    monkeypatch.setattr(os, "pwrite", broken)
    with pytest.raises(WriteFailed):
        part.write_at(0, b"x")
    part.abort()
    directory.close()


def test_abort_tolerates_a_missing_part_file(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    part = make_part(directory, 1)
    os.unlink(os.path.join(directory.path, part_names(directory)[0]))
    part.abort()
    assert part_names(directory) == []
    directory.close()


def test_a_locked_part_file_is_kept(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    live = Path(directory.path) / ".peers-part-live"
    live.write_bytes(b"x")
    script = (
        "import fcntl, os, sys\n"
        "fd = os.open(sys.argv[1], os.O_RDWR)\n"
        "fcntl.flock(fd, fcntl.LOCK_EX)\n"
        "print('locked', flush=True)\n"
        "sys.stdin.read()\n"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", script, str(live)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        line = child.stdout.readline() if child.stdout is not None else ""
        if line.strip() != "locked":
            pytest.skip(f"the child process did not lock the file: {line!r}")
        _part.cleanup_parts(directory)
        assert live.exists()
    finally:
        if child.stdin is not None:
            child.stdin.close()
        if child.stdout is not None:
            child.stdout.close()
        try:
            child.wait(timeout=10)
        except subprocess.TimeoutExpired:
            child.terminate()
            child.wait(timeout=10)
    directory.close()


def test_a_closed_part_refuses_writes_and_finish(
    tmp_path: Path,
) -> None:
    from peers._transfer import _part, _policy, _recvdir

    policy = _policy.Policy(
        receive_dir=str(tmp_path / "r"),
        receive_quota_mib=1024,
        min_free_mib=0,
        no_write_dirs=[],
        never_send=[],
        offer_lifetime=30.0,
        resume_window=5.0,
        stall_timeout=2.0,
    )
    directory = _recvdir.open_receive_dir(
        policy, work_dir=str(tmp_path), create=True, report=lambda k, d: None
    )
    try:
        reservation = directory.reserve(4, policy)
        part = directory.create_part(reservation)
        part.abort()
        with pytest.raises(_part.WriteFailed):
            part.write_at(0, b"x")
        with pytest.raises(_part.WriteFailed):
            part.finish("0" * 64)
    finally:
        directory.close()


def test_a_write_after_abort_does_not_reach_a_reused_descriptor(
    tmp_path: Path,
) -> None:
    directory = opened(tmp_path)
    part = make_part(directory, 8)
    old_fd = part._fd
    part.abort()
    probes = [open(tmp_path / f"p{i}", "w+b") for i in range(8)]
    try:
        assert old_fd in [probe.fileno() for probe in probes]
        try:
            part.write_at(0, b"zzzz")
        except _part.WriteFailed:
            pass
        for probe in probes:
            assert probe.read() == b""
    finally:
        for probe in probes:
            probe.close()
