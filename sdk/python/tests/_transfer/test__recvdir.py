"""Tests of the receiving directory's resolution and its four checks."""

from __future__ import annotations

import errno
import os
import stat
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from peers._localpb import local_pb2
from peers._transfer import _libc, _quota
from peers._transfer._policy import Policy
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


def opened(
    tmp_path: Path,
    settings: Policy | None = None,
    create: bool = True,
    report: Callable[[int, str], None] | None = None,
) -> ReceiveDir:
    return open_receive_dir(
        settings or policy(),
        work_dir=str(tmp_path),
        create=create,
        report=report or (lambda kind, detail: None),
    )


def test_the_default_directory_is_created_with_mode_0700(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    try:
        expected = os.path.join(str(tmp_path), ".peers-received")
        assert directory.path == expected
        assert stat.S_IMODE(os.stat(expected).st_mode) == 0o700
    finally:
        directory.close()


def test_a_relative_directory_resolves_against_the_working_directory(
    tmp_path: Path,
) -> None:
    directory = opened(tmp_path, policy(receive_dir="incoming"))
    try:
        assert directory.path == os.path.join(str(tmp_path), "incoming")
    finally:
        directory.close()


def test_a_relative_directory_is_not_lexically_cleaned(tmp_path: Path) -> None:
    real = tmp_path / "real"
    (real / "dir").mkdir(parents=True)
    link = tmp_path / "link"
    link.symlink_to(real / "dir")
    directory = opened(tmp_path, policy(receive_dir="link/../x"))
    try:
        assert directory.path == os.path.join(str(tmp_path), "link/../x")
        assert (real / "x").is_dir()
    finally:
        directory.close()


def test_a_symbolic_link_above_the_last_component_is_allowed(
    tmp_path: Path,
) -> None:
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real)
    directory = open_receive_dir(
        policy(), work_dir=str(link), create=True, report=lambda k, d: None
    )
    try:
        assert directory.path == os.path.join(str(link), ".peers-received")
        expected = os.path.realpath(real / ".peers-received")
        assert stat.S_IMODE(os.stat(expected).st_mode) == 0o700
    finally:
        directory.close()


def test_a_symbolic_link_as_the_last_component_is_refused(
    tmp_path: Path,
) -> None:
    target = tmp_path / "target"
    target.mkdir()
    (tmp_path / ".peers-received").symlink_to(target)
    with pytest.raises(DirError) as caught:
        opened(tmp_path)
    assert caught.value.cause == "it is a symbolic link"


def test_another_owners_directory_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_euid = os.geteuid()
    monkeypatch.setattr(os, "geteuid", lambda: real_euid + 1)
    with pytest.raises(DirError) as caught:
        opened(tmp_path)
    assert caught.value.cause == "it is not owned by this account"


def test_a_group_writable_directory_is_refused(tmp_path: Path) -> None:
    (tmp_path / ".peers-received").mkdir(mode=0o770)
    os.chmod(tmp_path / ".peers-received", 0o770)
    with pytest.raises(DirError) as caught:
        opened(tmp_path)
    assert caught.value.cause == "it is writable by group or others"


def test_an_acl_that_grants_write_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_libc, "acl_grants_others_write", lambda fd, uid: True)
    with pytest.raises(DirError) as caught:
        opened(tmp_path)
    assert caught.value.cause == "its ACL lets another account write to it"


def test_a_failing_owner_uuid_mapping_refuses_the_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(fd: int, uid: int) -> bool:
        raise OSError(errno.EIO, os.strerror(errno.EIO))

    monkeypatch.setattr(_libc, "acl_grants_others_write", fail)
    with pytest.raises(DirError) as caught:
        opened(tmp_path)
    assert caught.value.cause == "input/output error"


def test_a_memory_backed_file_system_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    value = _libc._TMPFS_MAGIC if sys.platform.startswith("linux") else "tmpfs"
    monkeypatch.setattr(_libc, "filesystem_type", lambda fd: value)
    with pytest.raises(DirError) as caught:
        opened(tmp_path)
    assert caught.value.cause == "it is on a memory-backed file system"


def test_a_no_write_absolute_entry_refuses_and_reports(tmp_path: Path) -> None:
    calls: list[tuple[int, str]] = []
    with pytest.raises(DirError) as caught:
        opened(
            tmp_path,
            policy(no_write_dirs=[str(tmp_path)]),
            report=lambda kind, detail: calls.append((kind, detail)),
        )
    assert caught.value.cause == f'it is under the no-write entry "{tmp_path}"'
    assert calls == [
        (
            local_pb2.AUDIT_EVENT_KIND_FILE_WRITE_REFUSED,
            os.path.realpath(tmp_path / ".peers-received"),
        )
    ]


def test_a_no_write_component_entry_refuses(tmp_path: Path) -> None:
    with pytest.raises(DirError):
        opened(tmp_path, policy(no_write_dirs=[".peers-received"]))


def test_a_no_write_component_inside_the_path_refuses(tmp_path: Path) -> None:
    (tmp_path / ".git").mkdir()
    with pytest.raises(DirError) as caught:
        opened(tmp_path, policy(receive_dir=".git/received", no_write_dirs=[".git"]))
    assert ".git" in caught.value.cause


def test_a_missing_last_component_is_checked_without_creating(
    tmp_path: Path,
) -> None:
    directory = opened(tmp_path, create=False)
    try:
        assert directory.absent is True
        assert directory.path == os.path.join(str(tmp_path), ".peers-received")
        assert not (tmp_path / ".peers-received").exists()
    finally:
        directory.close()


def test_a_missing_last_component_meets_the_no_write_check(
    tmp_path: Path,
) -> None:
    calls: list[tuple[int, str]] = []
    with pytest.raises(DirError) as caught:
        opened(
            tmp_path,
            policy(no_write_dirs=[".peers-received"]),
            create=False,
            report=lambda kind, detail: calls.append((kind, detail)),
        )
    assert ".peers-received" in caught.value.cause
    assert calls and calls[0][0] == local_pb2.AUDIT_EVENT_KIND_FILE_WRITE_REFUSED


def test_a_regular_file_as_the_last_component_is_refused(
    tmp_path: Path,
) -> None:
    (tmp_path / ".peers-received").write_text("x")
    with pytest.raises(DirError) as caught:
        opened(tmp_path)
    assert "not a directory" in caught.value.cause


def test_a_missing_parent_is_refused(tmp_path: Path) -> None:
    with pytest.raises(DirError) as caught:
        opened(tmp_path, policy(receive_dir="missing/child"))
    assert "no such file or directory" in caught.value.cause


def test_a_failed_file_system_check_is_a_dir_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(fd: int) -> int:
        raise OSError(errno.EIO, "io error")

    monkeypatch.setattr(_libc, "filesystem_type", broken)
    with pytest.raises(DirError) as caught:
        opened(tmp_path)
    assert "io error" in caught.value.cause.lower()


def test_a_failed_parent_file_system_check_is_a_dir_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(fd: int) -> int:
        raise OSError(errno.EIO, "io error")

    monkeypatch.setattr(_libc, "filesystem_type", broken)
    with pytest.raises(DirError) as caught:
        opened(tmp_path, create=False)
    assert "io error" in caught.value.cause.lower()


def test_a_trailing_slash_is_ignored(tmp_path: Path) -> None:
    directory = opened(tmp_path, policy(receive_dir="inbox/"))
    try:
        assert directory.path == os.path.join(str(tmp_path), "inbox")
        assert (tmp_path / "inbox").is_dir()
    finally:
        directory.close()
    other = opened(tmp_path, policy(receive_dir="inbox"))
    other.close()


def test_close_is_idempotent(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    directory.close()
    directory.close()


def test_reserve_and_create_part_delegate(tmp_path: Path) -> None:
    directory = opened(tmp_path)
    try:
        reservation = directory.reserve(1, policy())
        part = directory.create_part(reservation)
        part.write_at(0, b"x")
        part.abort()
    finally:
        directory.close()
