"""Fixtures for the localclient tests."""

import os
import shutil
import tempfile
from collections.abc import Iterator

import pytest


@pytest.fixture
def socket_dir() -> Iterator[str]:
    """A short directory for a Unix socket, removed when the test ends.

    The gate's temporary directory is too deep for a Unix socket path, so the
    fixture creates its directory in the system temporary directory the gate
    passes in PEERS_TEST_SYSTEM_TMPDIR.
    """
    base = os.environ.get("PEERS_TEST_SYSTEM_TMPDIR") or tempfile.gettempdir()
    directory = tempfile.mkdtemp(prefix="p788-", dir=base)
    try:
        yield directory
    finally:
        shutil.rmtree(directory, ignore_errors=True)
