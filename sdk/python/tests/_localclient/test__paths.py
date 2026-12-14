"""Tests of the runtime directory and socket paths."""

import asyncio
import os
import sys
from collections.abc import Iterator

import pytest

from peers._localclient import _paths
from peers._localclient._paths import (
    fallback_base,
    fallback_base_usable,
    preferred_runtime_dir,
    run_getconf,
    runtime_dir,
    runtime_dir_candidates,
    runtime_dir_occupied,
    socket_path,
    system_runtime_dir,
    user_socket_candidates,
)

from ._support import DIR_MODE, LINK_MODE, fake_stat, lstat_from


@pytest.fixture(autouse=True)
def _fresh_getconf_cache() -> Iterator[None]:
    _paths.reset_fallback_cache()
    yield
    _paths.reset_fallback_cache()


def test_system_runtime_dir() -> None:
    assert system_runtime_dir("linux") == "/run/peers"
    assert system_runtime_dir("darwin") == "/var/run/peers"


def test_preferred_runtime_dir() -> None:
    assert preferred_runtime_dir(1001, "linux") == "/tmp/peers-1001"
    assert preferred_runtime_dir(0, "linux") == "/run/peers"
    assert preferred_runtime_dir(0, "darwin") == "/var/run/peers"


def test_socket_path() -> None:
    assert socket_path("/run/user/1001/peers") == "/run/user/1001/peers/broker.sock"


def test_runtime_dir_occupied() -> None:
    files = {
        "/tmp/own": fake_stat(uid=1001),
        "/tmp/other": fake_stat(uid=1002),
        "/tmp/plain-file": fake_stat(mode=0o100600, uid=1001),
        "/tmp/link": fake_stat(mode=LINK_MODE, uid=1001),
    }
    lstat = lstat_from(files)

    assert runtime_dir_occupied("/tmp/absent", 1001, lstat) is False
    assert runtime_dir_occupied("/tmp/own", 1001, lstat) is False
    assert runtime_dir_occupied("/tmp/other", 1001, lstat) is True
    assert runtime_dir_occupied("/tmp/plain-file", 1001, lstat) is True
    assert runtime_dir_occupied("/tmp/link", 1001, lstat) is True


def test_fallback_base_usable() -> None:
    files = {
        "/base": fake_stat(mode=DIR_MODE, uid=1001),
        "/base/group": fake_stat(mode=DIR_MODE | 0o050, uid=1001),
        "/base/other": fake_stat(mode=DIR_MODE, uid=1002),
        "/base/link": fake_stat(mode=LINK_MODE, uid=1001),
    }
    lstat = lstat_from(files)

    assert fallback_base_usable("/base", 1001, lstat) is True
    assert fallback_base_usable("/base/group", 1001, lstat) is False
    assert fallback_base_usable("/base/other", 1001, lstat) is False
    assert fallback_base_usable("/base/link", 1001, lstat) is False
    assert fallback_base_usable("/base/absent", 1001, lstat) is False


async def test_fallback_base_on_linux_asks_no_getconf() -> None:
    async def getconf(timeout: float) -> str:
        raise AssertionError("getconf must not run on Linux")

    assert await fallback_base(1001, "linux", getconf) == "/run/user/1001"


async def test_getconf_answer_is_kept_for_the_process() -> None:
    calls: list[float] = []

    async def getconf(timeout: float) -> str:
        calls.append(timeout)
        return "/private/tmp/user"

    assert await fallback_base(1001, "darwin", getconf) == "/private/tmp/user"
    assert await fallback_base(1001, "darwin", getconf) == "/private/tmp/user"
    assert calls == [5.0]


async def test_a_failed_getconf_is_asked_again() -> None:
    calls: list[float] = []

    async def getconf(timeout: float) -> str:
        calls.append(timeout)
        if len(calls) == 1:
            raise OSError("getconf is missing")
        return "/private/tmp/user"

    with pytest.raises(OSError):
        await fallback_base(1001, "darwin", getconf)
    assert await fallback_base(1001, "darwin", getconf) == "/private/tmp/user"
    assert len(calls) == 2


async def test_runtime_dir_prefers_the_unoccupied_directory() -> None:
    async def getconf(timeout: float) -> str:
        return "/private/tmp/user"

    assert await runtime_dir(1001, "linux", lambda path: fake_stat(), getconf) == (
        "/tmp/peers-1001"
    )


async def test_runtime_dir_falls_back_when_the_preferred_one_is_occupied() -> None:
    files = {
        "/tmp/peers-1001": fake_stat(uid=1002),
        "/run/user/1001": fake_stat(uid=1001),
    }

    async def getconf(timeout: float) -> str:
        raise AssertionError("getconf must not run on Linux")

    assert await runtime_dir(1001, "linux", lstat_from(files), getconf) == (
        "/run/user/1001/peers"
    )


async def test_runtime_dir_keeps_the_preferred_one_when_the_fallback_is_unusable() -> (
    None
):
    files = {
        "/tmp/peers-1001": fake_stat(uid=1002),
        "/run/user/1001": fake_stat(uid=1001, mode=DIR_MODE | 0o050),
    }

    async def getconf(timeout: float) -> str:
        raise AssertionError("getconf must not run on Linux")

    assert (
        await runtime_dir(1001, "linux", lstat_from(files), getconf)
        == "/tmp/peers-1001"
    )


async def test_runtime_dir_candidates_name_both_directories_once() -> None:
    async def getconf(timeout: float) -> str:
        raise AssertionError("getconf must not run on Linux")

    candidates = await runtime_dir_candidates(
        1001, "linux", lambda path: fake_stat(), getconf
    )
    assert candidates == ["/tmp/peers-1001", "/run/user/1001/peers"]


async def test_root_has_one_candidate() -> None:
    async def getconf(timeout: float) -> str:
        raise AssertionError("getconf must not run for root")

    assert await runtime_dir_candidates(
        0, "linux", lambda path: fake_stat(uid=0), getconf
    ) == ["/run/peers"]


async def test_user_socket_candidates() -> None:
    async def getconf(timeout: float) -> str:
        raise AssertionError("getconf must not run on Linux")

    assert await user_socket_candidates(
        1001, "linux", lambda path: fake_stat(), getconf
    ) == ["/tmp/peers-1001/broker.sock", "/run/user/1001/peers/broker.sock"]


@pytest.mark.skipif(
    sys.platform != "darwin", reason="getconf DARWIN_USER_TEMP_DIR exists only on macOS"
)
async def test_run_getconf_answers_on_macos() -> None:
    directory = await run_getconf(_paths.GETCONF_TIMEOUT)
    assert directory.startswith("/")


@pytest.mark.skipif(
    sys.platform == "darwin", reason="getconf answers DARWIN_USER_TEMP_DIR on macOS"
)
async def test_run_getconf_reports_a_failure_off_macos() -> None:
    with pytest.raises(OSError):
        await run_getconf(_paths.GETCONF_TIMEOUT)


async def test_runtime_dir_keeps_the_preferred_one_when_getconf_fails() -> None:
    async def getconf(timeout: float) -> str:
        raise OSError("getconf failed")

    files = {"/tmp/peers-1001": fake_stat(uid=1002)}
    assert await runtime_dir(1001, "darwin", lstat_from(files), getconf) == (
        "/tmp/peers-1001"
    )


async def test_runtime_dir_candidates_stop_after_a_failed_getconf() -> None:
    async def getconf(timeout: float) -> str:
        raise OSError("getconf failed")

    candidates = await runtime_dir_candidates(
        1001, "darwin", lambda path: fake_stat(), getconf
    )
    assert candidates == ["/tmp/peers-1001"]


async def test_a_cancelled_getconf_kills_its_child(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pids: list[int] = []
    created = asyncio.Event()
    real_create = asyncio.create_subprocess_exec

    async def create(*args: object, **kwargs: object) -> object:
        proc = await real_create(
            "sleep",
            "10",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        pids.append(proc.pid)
        created.set()
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", create)
    task = asyncio.ensure_future(_paths.run_getconf(5.0))
    await asyncio.wait_for(created.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0.05)
    assert pids
    with pytest.raises(ProcessLookupError):
        os.kill(pids[0], 0)
