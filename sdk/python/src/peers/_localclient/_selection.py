"""Selecting the Broker that serves the calling account."""

from __future__ import annotations

import os
from collections.abc import Awaitable, Callable
from typing import Protocol

from . import _paths
from ._connection import Kind, ProbeInfo, ProbeOutcome, Target

# A system socket that refuses connections is retried after these waits, then
# once more when ten seconds have passed in all.
SYSTEM_RETRY_WAITS = (0.25, 0.5, 1.0, 2.0, 4.0)
SYSTEM_RETRY_DEADLINE = 10.0


class SelectionError(Exception):
    """A selection found no Broker."""


class NoBrokerError(SelectionError):
    """No Broker answers for this account."""


class NoPermissionError(NoBrokerError):
    """This account may not connect to the system Broker's socket."""

    def __init__(self, path: str) -> None:
        self.path = path
        super().__init__(f"cannot reach the system Broker at {path}: permission denied")


class PeerMismatchError(SelectionError):
    """A socket is answered by an account that may not serve the Broker at its path."""

    def __init__(self, kind: Kind, path: str, uid: int, euid: int) -> None:
        self.kind = kind
        self.path = path
        self.uid = uid
        self.euid = euid
        super().__init__(f"a {kind.value} socket at {path} is served by uid {uid}")


class SelectionHost(Protocol):
    """The seams a selection reads; the connector's host supplies the real ones."""

    platform: str

    @property
    def euid(self) -> Callable[[], int]: ...

    @property
    def lstat(self) -> Callable[[str], os.stat_result]: ...

    @property
    def getconf(self) -> Callable[[float], Awaitable[str]]: ...

    @property
    def probe(self) -> Callable[[str, Kind, int], Awaitable[ProbeInfo]]: ...

    @property
    def sleep(self) -> Callable[[float], Awaitable[None]]: ...

    @property
    def lock_held(self) -> Callable[[str, int], bool]: ...


async def select_target(host: SelectionHost) -> Target:
    """Apply the selection order and return the target that holds.

    It raises :class:`NoBrokerError`, its permission subclass, or
    :class:`PeerMismatchError`; it never starts a Broker.
    """
    euid = host.euid()
    preferred, system = await _user_and_system_sockets(host, euid)
    usable: list[str] = []
    wrong_path: str | None = None
    wrong_uid = 0
    for path in preferred:
        info = await host.probe(path, Kind.USER, euid)
        if info.outcome is ProbeOutcome.OK:
            usable.append(path)
        elif info.outcome is ProbeOutcome.WRONG_PEER and wrong_path is None:
            wrong_path, wrong_uid = path, info.peer_uid or 0
    if not usable and wrong_path is not None:
        raise PeerMismatchError(Kind.USER, wrong_path, wrong_uid, euid)
    if usable:
        return Target(path=_live_user_socket(host, usable, euid), kind=Kind.USER)
    if euid == 0:
        raise NoBrokerError()
    if await _probe_system_with_retry(host, system, euid):
        return Target(path=system, kind=Kind.SYSTEM)
    raise NoBrokerError()


async def _user_and_system_sockets(
    host: SelectionHost, euid: int
) -> tuple[list[str], str]:
    candidates = await _paths.user_socket_candidates(
        euid, host.platform, host.lstat, host.getconf
    )
    system = _paths.socket_path(_paths.system_runtime_dir(host.platform))
    return candidates, system


def _live_user_socket(host: SelectionHost, paths: list[str], euid: int) -> str:
    """With two usable sockets, the account lock says which Broker runs."""
    if len(paths) == 1:
        return paths[0]
    held = [path for path in paths if host.lock_held(os.path.dirname(path), euid)]
    if len(held) == 1:
        return held[0]
    return paths[0]


async def _probe_system_with_retry(host: SelectionHost, path: str, euid: int) -> bool:
    """Probe the system socket, retrying a refused connection for ten seconds."""
    info = await host.probe(path, Kind.SYSTEM, euid)
    if info.outcome is ProbeOutcome.OK:
        return True
    if info.outcome is ProbeOutcome.WRONG_PEER:
        raise PeerMismatchError(Kind.SYSTEM, path, info.peer_uid or 0, euid)
    if info.outcome is ProbeOutcome.DENIED:
        raise NoPermissionError(path)
    if info.outcome is not ProbeOutcome.REFUSED:
        return False

    waited = 0.0
    for delay in SYSTEM_RETRY_WAITS:
        await host.sleep(delay)
        waited += delay
        ok, mismatch = await _system_probe_step(host, path, euid)
        if mismatch is not None:
            raise mismatch
        if ok:
            return True
    rest = SYSTEM_RETRY_DEADLINE - waited
    if rest > 0:
        await host.sleep(rest)
        ok, mismatch = await _system_probe_step(host, path, euid)
        if mismatch is not None:
            raise mismatch
        if ok:
            return True
    return False


async def _system_probe_step(
    host: SelectionHost, path: str, euid: int
) -> tuple[bool, PeerMismatchError | None]:
    info = await host.probe(path, Kind.SYSTEM, euid)
    if info.outcome is ProbeOutcome.OK:
        return True, None
    if info.outcome is ProbeOutcome.WRONG_PEER:
        return False, PeerMismatchError(Kind.SYSTEM, path, info.peer_uid or 0, euid)
    return False, None
