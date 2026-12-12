"""The account lock that says which user Broker of an account runs."""

from __future__ import annotations

import fcntl
import os


def _fd_uid(fd: int) -> int:
    """The owner of an open lock file; a seam for tests."""
    return os.fstat(fd).st_uid


def _flock(fd: int, operation: int) -> None:
    """Take or release a flock; a seam for tests."""
    fcntl.flock(fd, operation)


def account_lock_held(runtime_dir: str, euid: int) -> bool:
    """Whether the account lock in *runtime_dir* is held by this account.

    A lock file that is missing, cannot be opened, belongs to another account,
    or can be locked by the caller counts as not held. A lock the caller obtains
    is released at once.
    """
    path = os.path.join(runtime_dir, "broker.lock")
    try:
        fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW)
    except OSError:
        return False
    try:
        if _fd_uid(fd) != euid:
            return False
        try:
            _flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        except OSError:
            return False
        _flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)
