"""Tests of the account lock check."""

import fcntl
import os
from pathlib import Path

import pytest

from peers._localclient import _runtime_lock
from peers._localclient._runtime_lock import account_lock_held


def test_a_missing_lock_file_is_not_held(tmp_path: Path) -> None:
    assert account_lock_held(str(tmp_path), os.geteuid()) is False


def test_a_lock_the_caller_can_take_is_not_held(tmp_path: Path) -> None:
    path = tmp_path / "broker.lock"
    os.close(os.open(path, os.O_RDWR | os.O_CREAT, 0o600))
    assert account_lock_held(str(tmp_path), os.geteuid()) is False


def test_a_held_lock_is_reported(tmp_path: Path) -> None:
    path = tmp_path / "broker.lock"
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert account_lock_held(str(tmp_path), os.geteuid()) is True
    finally:
        os.close(fd)


def test_a_lock_owned_by_another_account_is_not_held(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "broker.lock"
    os.close(os.open(path, os.O_RDWR | os.O_CREAT, 0o600))
    monkeypatch.setattr(_runtime_lock, "_fd_uid", lambda fd: os.geteuid() + 1)
    assert account_lock_held(str(tmp_path), os.geteuid()) is False


def test_a_path_that_is_not_a_file_is_not_held(tmp_path: Path) -> None:
    (tmp_path / "broker.lock").mkdir()
    assert account_lock_held(str(tmp_path), os.geteuid()) is False


def test_a_flock_error_is_not_held(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "broker.lock"
    os.close(os.open(path, os.O_RDWR | os.O_CREAT, 0o600))

    def broken_flock(fd: int, operation: int) -> None:
        raise OSError("flock failed")

    monkeypatch.setattr(_runtime_lock, "_flock", broken_flock)
    assert account_lock_held(str(tmp_path), os.geteuid()) is False
