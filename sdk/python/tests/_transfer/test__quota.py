"""Tests of the quota, the free space, reservations and registered inodes."""

from __future__ import annotations

import errno
import os
import stat
import threading
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace

import pytest

from peers._transfer import _quota
from peers._transfer._policy import MIB, Policy
from peers._transfer._quota import NoSpace, QuotaShort, Reservation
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
        "receive_quota_mib": 10,
        "min_free_mib": 0,
        "no_write_dirs": [],
        "never_send": [],
        "offer_lifetime": 1800.0,
        "resume_window": 300.0,
        "stall_timeout": 120.0,
    }
    values.update(overrides)
    return Policy(**values)  # type: ignore[arg-type]


def opened(
    tmp_path: Path, settings: Policy | None = None, create: bool = True
) -> ReceiveDir:
    return open_receive_dir(
        settings or policy(),
        work_dir=str(tmp_path),
        create=create,
        report=lambda kind, detail: None,
    )


def write_sparse(path: Path, size: int) -> None:
    with open(path, "wb") as handle:
        handle.truncate(size)


def write_real(path: Path, size: int) -> None:
    with open(path, "wb") as handle:
        handle.write(b"\0" * size)


def test_a_quota_shortage_names_the_needed_and_available_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path, policy(receive_quota_mib=10))
    monkeypatch.setattr(_quota, "scan", lambda fd: _quota.Scan(8 * MIB, []))
    with pytest.raises(QuotaShort) as caught:
        directory.reserve(3 * MIB, policy(receive_quota_mib=10))
    assert caught.value.needed == 3 * MIB
    assert caught.value.available == 2 * MIB
    assert caught.value.limit == "files.receive_quota_mib"
    assert caught.value.text == (
        f"not enough room: {3 * MIB} bytes needed, {2 * MIB} available under "
        "files.receive_quota_mib"
    )
    monkeypatch.setattr(_quota, "scan", lambda fd: _quota.Scan(0, []))
    reservation = directory.reserve(3 * MIB, policy(receive_quota_mib=10))
    reservation.release()
    directory.close()


def test_a_free_space_shortage_keeps_the_reserve(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path, policy(receive_quota_mib=1024, min_free_mib=16))
    monkeypatch.setattr(_quota, "available_bytes", lambda path: 64 * MIB)
    with pytest.raises(NoSpace) as caught:
        directory.reserve(50 * MIB, policy(receive_quota_mib=1024, min_free_mib=16))
    assert caught.value.needed == 50 * MIB
    assert caught.value.available == 48 * MIB
    assert caught.value.limit == "files.min_free_mib"
    reservation = directory.reserve(
        40 * MIB, policy(receive_quota_mib=1024, min_free_mib=16)
    )
    reservation.release()
    directory.close()


def test_a_part_file_of_another_process_counts_at_its_length(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path, policy(receive_quota_mib=10))
    monkeypatch.setattr(
        _quota, "scan", lambda fd: _quota.Scan(5 * MIB, [(1, 2, 5 * MIB, 0)])
    )
    try:
        with pytest.raises(QuotaShort) as caught:
            directory.reserve(6 * MIB, policy(receive_quota_mib=10))
        assert caught.value.available == 5 * MIB
    finally:
        directory.close()


def test_no_size_is_refused_while_room_suffices(tmp_path: Path) -> None:
    directory = opened(tmp_path, policy(receive_quota_mib=10))
    reservation = directory.reserve(9 * MIB, policy(receive_quota_mib=10))
    reservation.release()
    directory.close()


def test_two_reservations_cannot_both_pass_the_check(tmp_path: Path) -> None:
    directory = opened(tmp_path, policy(receive_quota_mib=10))
    write_real(tmp_path / ".peers-received" / "file", 5 * MIB)
    first = directory.reserve(3 * MIB, policy(receive_quota_mib=10))
    with pytest.raises(QuotaShort):
        directory.reserve(3 * MIB, policy(receive_quota_mib=10))
    first.release()
    second = directory.reserve(3 * MIB, policy(receive_quota_mib=10))
    second.release()
    directory.close()


def test_concurrent_reservations_reserve_only_once(tmp_path: Path) -> None:
    directory = opened(tmp_path, policy(receive_quota_mib=10))
    write_real(tmp_path / ".peers-received" / "file", 5 * MIB)
    barrier = threading.Barrier(2)
    results: list[Reservation | None] = []

    def attempt() -> None:
        barrier.wait()
        try:
            results.append(directory.reserve(3 * MIB, policy(receive_quota_mib=10)))
        except QuotaShort:
            results.append(None)

    threads = [threading.Thread(target=attempt) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    kept = [result for result in results if result is not None]
    assert len(kept) == 1
    for result in kept:
        result.release()
    directory.close()


def test_reservations_count_until_released(tmp_path: Path) -> None:
    directory = opened(tmp_path, policy(receive_quota_mib=10))
    first = directory.reserve(4 * MIB, policy(receive_quota_mib=10))
    with pytest.raises(QuotaShort) as caught:
        directory.reserve(7 * MIB, policy(receive_quota_mib=10))
    assert caught.value.available == 6 * MIB
    first.release()
    second = directory.reserve(7 * MIB, policy(receive_quota_mib=10))
    second.release()
    assert _quota._RESERVATIONS.get(_quota.directory_key(directory)) is None
    directory.close()


def test_a_scan_error_is_a_directory_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)

    def broken(fd: int) -> _quota.Scan:
        raise OSError(errno.EIO, "io error")

    monkeypatch.setattr(_quota, "scan", broken)
    try:
        with pytest.raises(DirError) as caught:
            directory.reserve(1, policy())
        assert "io error" in caught.value.cause.lower()
    finally:
        directory.close()


def test_the_directory_key_is_its_device_and_inode(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    linkdir = tmp_path / "linkdir"
    linkdir.symlink_to(tmp_path)
    other = open_receive_dir(
        policy(),
        work_dir=str(linkdir),
        create=True,
        report=lambda kind, detail: None,
    )
    try:
        assert _quota.directory_key(directory) == _quota.directory_key(other)
    finally:
        other.close()
        directory.close()


def test_another_processes_unallocated_part_is_counted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path, policy(receive_quota_mib=1024, min_free_mib=16))
    monkeypatch.setattr(
        _quota, "scan", lambda fd: _quota.Scan(5 * MIB, [(1, 2, 5 * MIB, 0)])
    )
    monkeypatch.setattr(_quota, "available_bytes", lambda f: 64 * MIB)
    try:
        with pytest.raises(NoSpace) as caught:
            directory.reserve(46 * MIB, policy(receive_quota_mib=1024, min_free_mib=16))
        assert caught.value.available == 43 * MIB
    finally:
        directory.close()


def test_a_scan_stat_error_is_a_directory_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)

    class BrokenEntry:
        name = "broken"

        def stat(self, follow_symlinks: bool = False) -> object:
            raise OSError(errno.EIO, "io error")

    class FakeScan:
        def __enter__(self) -> list[BrokenEntry]:
            return [BrokenEntry()]

        def __exit__(self, *args: object) -> None:
            return None

    monkeypatch.setattr(os, "scandir", lambda fd: FakeScan())
    try:
        with pytest.raises(DirError) as caught:
            directory.reserve(1, policy())
        assert "io error" in caught.value.cause.lower()
    finally:
        directory.close()


def test_a_vanished_scan_entry_is_skipped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path)

    class Vanished:
        name = "gone"

        def stat(self, follow_symlinks: bool = False) -> object:
            raise FileNotFoundError(errno.ENOENT, "gone")

    class FakeScan:
        def __enter__(self) -> list[Vanished]:
            return [Vanished()]

        def __exit__(self, *args: object) -> None:
            return None

    monkeypatch.setattr(os, "scandir", lambda fd: FakeScan())
    try:
        reservation = directory.reserve(1, policy())
        reservation.release()
    finally:
        directory.close()


def test_a_part_whose_allocation_exceeds_its_length_has_no_tail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = opened(tmp_path, policy(receive_quota_mib=1024, min_free_mib=16))
    monkeypatch.setattr(
        _quota,
        "scan",
        lambda fd: _quota.Scan(4096, [(1, 2, 1000, 4096)]),
    )
    monkeypatch.setattr(_quota, "available_bytes", lambda f: 64 * MIB)
    try:
        with pytest.raises(NoSpace) as caught:
            directory.reserve(
                48 * MIB + 1,
                policy(receive_quota_mib=1024, min_free_mib=16),
            )
        assert caught.value.available == 48 * MIB
    finally:
        directory.close()


def test_inode_registration(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    key = _quota.directory_key(directory)
    assert _quota.is_registered(key, 1, 2) is False
    _quota.register_inode(key, 1, 2)
    assert _quota.is_registered(key, 1, 2) is True
    _quota.unregister_inode(key, 1, 2)
    assert _quota.is_registered(key, 1, 2) is False
    _quota.unregister_inode(key, 1, 2)
    _quota.commit_part(key, 3, 4, 5)
    assert _quota.is_registered(key, 4, 5) is True
    directory.close()


def test_scan_counts_allocated_bytes_and_part_lengths(tmp_path: Path) -> None:
    write_real(tmp_path / "ordinary", 4096)
    write_sparse(tmp_path / ".peers-part-sparse", 3 * MIB)
    ordinary_stat = os.stat(tmp_path / "ordinary")
    part_stat = os.stat(tmp_path / ".peers-part-sparse")
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        result = _quota.scan(fd)
    finally:
        os.close(fd)
    expected = ordinary_stat.st_blocks * 512 + part_stat.st_size
    assert result.used == expected
    assert result.parts == [
        (
            part_stat.st_dev,
            part_stat.st_ino,
            part_stat.st_size,
            part_stat.st_blocks * 512,
        )
    ]


def test_scan_counts_a_hard_link_once_at_its_part_length(tmp_path: Path) -> None:
    target = tmp_path / "ordinary"
    write_real(target, 4096)
    os.link(target, tmp_path / ".peers-part-linked")
    target_stat = os.stat(target)
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        result = _quota.scan(fd)
    finally:
        os.close(fd)
    assert result.used == target_stat.st_size
    assert result.parts == [
        (
            target_stat.st_dev,
            target_stat.st_ino,
            target_stat.st_size,
            target_stat.st_blocks * 512,
        )
    ]


class _FakeEntry:
    def __init__(
        self, name: str, device: int, inode: int, size: int, blocks: int
    ) -> None:
        self.name = name
        self._stat = SimpleNamespace(
            st_dev=device,
            st_ino=inode,
            st_size=size,
            st_blocks=blocks,
            st_mode=stat.S_IFREG,
        )

    def stat(self, follow_symlinks: bool = False) -> object:
        return self._stat


class _FakeScandir:
    def __init__(self, entries: list[_FakeEntry]) -> None:
        self._entries = entries

    def __enter__(self) -> list[_FakeEntry]:
        return self._entries

    def __exit__(self, *args: object) -> None:
        return None


def _fake_scandir(rows: list[tuple[str, int, int, int, int]]) -> _FakeScandir:
    return _FakeScandir([_FakeEntry(*row) for row in rows])


def test_scan_counts_a_part_inode_at_its_length_in_both_directions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        os,
        "scandir",
        lambda fd: _fake_scandir(
            [
                (".peers-part-allocated", 1, 10, 1000, 8),
                (".peers-part-sparse", 1, 11, 4096, 1),
            ]
        ),
    )
    result = _quota.scan(0)
    assert result.used == 1000 + 4096
    assert result.parts == [(1, 10, 1000, 4096), (1, 11, 4096, 512)]


@pytest.mark.parametrize("part_first", [True, False])
def test_scan_counts_a_linked_part_inode_once_at_its_length(
    monkeypatch: pytest.MonkeyPatch, part_first: bool
) -> None:
    part = (".peers-part-linked", 1, 10, 1000, 8)
    published = ("published", 1, 10, 1000, 8)
    rows = [part, published] if part_first else [published, part]
    monkeypatch.setattr(os, "scandir", lambda fd: _fake_scandir(rows))
    result = _quota.scan(0)
    assert result.used == 1000
    assert result.parts == [(1, 10, 1000, 4096)]


def test_scan_counts_a_non_part_file_at_its_allocated_size(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        os,
        "scandir",
        lambda fd: _fake_scandir(
            [
                ("ordinary", 1, 10, 4096, 8),
                ("sparse", 1, 11, 1_000_000, 1),
            ]
        ),
    )
    result = _quota.scan(0)
    assert result.used == 4096 + 512
    assert result.parts == []


def test_available_bytes_uses_the_fragment_size(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        os,
        "statvfs",
        lambda fd: SimpleNamespace(f_bavail=10, f_frsize=0, f_bsize=4096),
    )
    assert _quota.available_bytes(0) == 40960
    monkeypatch.setattr(
        os,
        "statvfs",
        lambda fd: SimpleNamespace(f_bavail=10, f_frsize=1024, f_bsize=4096),
    )
    assert _quota.available_bytes(0) == 10240


def test_available_bytes_is_positive(tmp_path: Path) -> None:
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        assert _quota.available_bytes(fd) > 0
    finally:
        os.close(fd)


def test_an_absent_directory_has_no_usage(tmp_path: Path) -> None:
    directory = opened(tmp_path, policy(receive_quota_mib=10), create=False)
    assert directory.absent is True
    reservation = directory.reserve(9 * MIB, policy(receive_quota_mib=10))
    reservation.release()
    directory.close()
    assert not (tmp_path / ".peers-received").exists()
