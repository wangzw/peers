"""Fixtures for the localclient tests."""

import os
import shutil
import tempfile
from collections.abc import Iterator

import pytest

MAX_SOCKET_PATH = 103


def _socket_dir_under(base: str) -> str | None:
    directory = tempfile.mkdtemp(prefix="p788-", dir=base)
    if len(directory) + len("/broker.sock") <= MAX_SOCKET_PATH:
        return directory
    shutil.rmtree(directory, ignore_errors=True)
    return None


@pytest.fixture
def socket_dir() -> Iterator[str]:
    """A directory for a Unix socket, removed when the test ends.

    It is created under the run's temporary directory and moves to the system
    temporary directory the gate passes in PEERS_TEST_SYSTEM_TMPDIR only when
    the socket path would exceed the kernel's limit there.
    """
    directory = _socket_dir_under(tempfile.gettempdir())
    if directory is None:
        fallback = os.environ.get("PEERS_TEST_SYSTEM_TMPDIR") or tempfile.gettempdir()
        directory = _socket_dir_under(fallback)
    if directory is None:
        raise RuntimeError("no temporary directory fits a Unix socket path")
    try:
        yield directory
    finally:
        shutil.rmtree(directory, ignore_errors=True)
