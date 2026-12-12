"""The runtime directory and local socket paths Broker selection reads.

The rules are the ones ``localclient`` applies in Go and the ones
[config] states: no environment variable takes part.
"""

from __future__ import annotations

import asyncio
import os
import stat
from collections.abc import Awaitable, Callable

# Asking getconf for the per-user temporary directory is bounded at five
# seconds; a successful answer is kept for the process, a failure is not.
GETCONF_TIMEOUT = 5.0

_fallback_cache: dict[int, str] = {}


def reset_fallback_cache() -> None:
    """Forget getconf answers; a test calls this to isolate its host state."""
    _fallback_cache.clear()


def system_runtime_dir(platform: str) -> str:
    """The system Broker's runtime directory."""
    if platform == "darwin":
        return "/var/run/peers"
    return "/run/peers"


def preferred_runtime_dir(euid: int, platform: str) -> str:
    """The account's runtime directory before the fallback rule."""
    if euid == 0:
        return system_runtime_dir(platform)
    return f"/tmp/peers-{euid}"


def socket_path(directory: str) -> str:
    """The local socket inside a runtime directory."""
    return os.path.join(directory, "broker.sock")


async def run_getconf(timeout: float) -> str:
    """Ask macOS for the per-user temporary directory within *timeout* seconds."""
    proc = await asyncio.create_subprocess_exec(
        "/usr/bin/getconf",
        "DARWIN_USER_TEMP_DIR",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        async with asyncio.timeout(timeout):
            out, _ = await proc.communicate()
        if proc.returncode != 0:
            raise OSError(f"getconf exited with status {proc.returncode}")
        directory = out.decode().strip()
        if not directory:
            raise ValueError("getconf returned an empty per-user temporary directory")
        return directory
    finally:
        # A cancelled or timed-out caller must not leave the child running.
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def fallback_base(
    euid: int, platform: str, getconf: Callable[[float], Awaitable[str]]
) -> str:
    """The per-account base whose ``peers`` child is the fallback runtime directory."""
    if platform != "darwin":
        return f"/run/user/{euid}"
    cached = _fallback_cache.get(euid)
    if cached is not None:
        return cached
    directory = await getconf(GETCONF_TIMEOUT)
    _fallback_cache[euid] = directory
    return directory


def runtime_dir_occupied(
    path: str, euid: int, lstat: Callable[[str], os.stat_result]
) -> bool:
    """Whether another account has taken *path*; a missing path is not occupied."""
    try:
        info = lstat(path)
    except OSError:
        return False
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        return True
    return info.st_uid != euid


def fallback_base_usable(
    base: str, euid: int, lstat: Callable[[str], os.stat_result]
) -> bool:
    """Whether *base* may hold the fallback runtime directory."""
    try:
        info = lstat(base)
    except OSError:
        return False
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        return False
    if info.st_uid != euid:
        return False
    return (info.st_mode & 0o077) == 0


async def runtime_dir(
    euid: int,
    platform: str,
    lstat: Callable[[str], os.stat_result],
    getconf: Callable[[float], Awaitable[str]],
) -> str:
    """The account's runtime directory after the fallback rule."""
    preferred = preferred_runtime_dir(euid, platform)
    if euid == 0 or not runtime_dir_occupied(preferred, euid, lstat):
        return preferred
    try:
        base = await fallback_base(euid, platform, getconf)
    except (OSError, ValueError):
        return preferred
    if fallback_base_usable(base, euid, lstat):
        return os.path.join(base, "peers")
    return preferred


async def runtime_dir_candidates(
    euid: int,
    platform: str,
    lstat: Callable[[str], os.stat_result],
    getconf: Callable[[float], Awaitable[str]],
) -> list[str]:
    """The runtime directories to try, in the order the location rule names them."""
    paths = [await runtime_dir(euid, platform, lstat, getconf)]
    if euid == 0:
        return paths
    preferred = preferred_runtime_dir(euid, platform)
    if preferred not in paths:
        paths.append(preferred)
    try:
        base = await fallback_base(euid, platform, getconf)
    except (OSError, ValueError):
        return paths
    fallback = os.path.join(base, "peers")
    if fallback not in paths:
        paths.append(fallback)
    return paths


async def user_socket_candidates(
    euid: int,
    platform: str,
    lstat: Callable[[str], os.stat_result],
    getconf: Callable[[float], Awaitable[str]],
) -> list[str]:
    """The user Broker socket paths a selection probes."""
    dirs = await runtime_dir_candidates(euid, platform, lstat, getconf)
    return [socket_path(directory) for directory in dirs]
