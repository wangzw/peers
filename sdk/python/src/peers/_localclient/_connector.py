"""The Python form of Go's ``localclient.Connector``.

A connector selects one Broker and dials only that target afterwards, checks the
answering account before writing a byte, exchanges ``Hello``, and turns every
failure into one :class:`BrokerUnavailableError`.
"""

from __future__ import annotations

import asyncio
import os
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum

from grpclib.exceptions import GRPCError

from .._errors import PeersError, _cause_text
from .._localpb import local_grpc, local_pb2
from . import _paths, _texts
from ._connection import (
    HELLO_TIMEOUT,
    PROTOCOL_VERSION,
    CheckedChannel,
    Kind,
    ProbeInfo,
    ProbeOutcome,
    Target,
    error_detail,
    open_channel,
    peer_may_serve,
    probe_path,
)
from ._runtime_lock import account_lock_held
from ._selection import (
    NoBrokerError,
    PeerMismatchError,
    select_target,
)


class UnavailablePhase(StrEnum):
    """Why a connector returned no connection."""

    NO_BROKER = "no_broker"
    UNAVAILABLE = "unavailable"
    REJECTED = "rejected"
    VERSION_MISMATCH = "version_mismatch"


class BrokerUnavailableError(PeersError):
    """The Broker could not be reached, or speaks another local protocol version."""

    def __init__(self, phase: UnavailablePhase, detail: str, remedy: str = "") -> None:
        self.phase = phase
        self.detail = detail
        self.remedy = remedy
        super().__init__(str(self))

    def __str__(self) -> str:
        if self.remedy:
            return f"{self.detail}. To fix it, {self.remedy}"
        return self.detail


@dataclass(frozen=True)
class HelloResult:
    """The answer to a Hello exchange."""

    compatible: bool
    broker_version: int
    level: int
    refusal: str


@dataclass(frozen=True)
class Conn:
    """A connection whose Hello succeeded and was compatible."""

    channel: CheckedChannel
    stub: local_grpc.LocalStub
    target: Target
    hello: HelloResult

    @property
    def lost_event(self) -> asyncio.Event:
        """The event set when this connection's protocol was lost."""
        return self.channel.lost_event

    def close(self) -> None:
        """Close the connection."""
        self.channel.close()


@dataclass(frozen=True)
class _Mismatch:
    """The connection and error kept after a version mismatch."""

    channel: CheckedChannel
    error: BrokerUnavailableError


Euid = Callable[[], int]
Sleep = Callable[[float], Awaitable[None]]
Getconf = Callable[[float], Awaitable[str]]
Probe = Callable[[str, Kind, int], Awaitable[ProbeInfo]]
MakeChannel = Callable[[str, int], CheckedChannel]
LockHeld = Callable[[str, int], bool]


async def _real_probe(path: str, kind: Kind, euid: int) -> ProbeInfo:
    return await probe_path(asyncio.get_running_loop(), path, kind, euid)


class _Host:
    """The seams a connector reads; the defaults are the real host's functions."""

    def __init__(
        self,
        *,
        euid: Euid = os.geteuid,
        platform: str = sys.platform,
        lstat: Callable[[str], os.stat_result] = os.lstat,
        getconf: Getconf = _paths.run_getconf,
        probe: Probe = _real_probe,
        sleep: Sleep = asyncio.sleep,
        lock_held: LockHeld = account_lock_held,
        make_channel: MakeChannel = open_channel,
    ) -> None:
        self.euid = euid
        self.platform = platform
        self.lstat = lstat
        self.getconf = getconf
        self.probe = probe
        self.sleep = sleep
        self.lock_held = lock_held
        self.make_channel = make_channel


class Connector:
    """Selects a Broker once and dials only that target afterwards."""

    def __init__(
        self,
        *,
        socket_path: str | None,
        caller: str,
        _host: _Host | None = None,
        _hello_bound: float = HELLO_TIMEOUT,
    ) -> None:
        self._socket_path = socket_path
        self._caller = caller or "this program"
        self._host = _host or _Host()
        self._protocol_version = PROTOCOL_VERSION
        self._hello_bound = _hello_bound
        self._gate = asyncio.Lock()
        self._target: Target | None = None
        self._mismatch: _Mismatch | None = None

    async def connect(self) -> Conn:
        """Return a checked connection whose Hello was compatible."""
        async with self._gate:
            if self._mismatch is not None:
                if not self._mismatch.channel.lost_event.is_set():
                    raise self._mismatch.error
                self._mismatch.channel.close()
                self._mismatch = None

            target = self._target
            if target is None:
                target = await self._select()
                self._target = target

            channel = self._host.make_channel(target.path, self._host.euid())
            stub = local_grpc.LocalStub(channel)
            try:
                hello = await self._hello(stub)
            except asyncio.CancelledError:
                channel.close()
                raise
            except BaseException as exc:
                try:
                    failure = await self._dial_failure(target, channel, exc)
                finally:
                    channel.close()
                raise failure from exc
            if not hello.compatible:
                detail = _texts.version_mismatch_detail(
                    hello.broker_version, self._caller, self._protocol_version
                )
                error = BrokerUnavailableError(
                    UnavailablePhase.VERSION_MISMATCH,
                    detail,
                    _texts.loop_remedy(target.kind, self._caller),
                )
                self._mismatch = _Mismatch(channel=channel, error=error)
                raise error
            return Conn(channel=channel, stub=stub, target=target, hello=hello)

    async def lost(self) -> BrokerUnavailableError:
        """Classify a connection that ended without the Broker's error detail."""
        target = self._target
        if target is None:
            return BrokerUnavailableError(
                UnavailablePhase.UNAVAILABLE,
                _texts.unavailable(_texts.LOOP_LOST_TEXT),
            )
        info = await self._probe_target(target)
        if info is not None:
            return self._probe_failure(target, info, _texts.LOOP_LOST_TEXT)
        return self._failure_for_target(target, _texts.LOOP_LOST_TEXT)

    async def wait_mismatch_end(self, *, cancel: asyncio.Event | None = None) -> None:
        """Wait until a connection kept after a version mismatch is lost.

        *cancel*, when given, ends the wait as well; the kept connection is
        closed either way, as Go's WaitMismatchEnd closes it when its context
        ends.
        """
        held = self._mismatch
        if held is None:
            return
        lost = self._loop_waiter(held.channel.lost_event.wait())
        waiters: set[asyncio.Future[object]] = {lost}
        stopper: asyncio.Future[object] | None = None
        if cancel is not None:
            stopper = self._loop_waiter(cancel.wait())
            waiters.add(stopper)
        try:
            await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in waiters:
                if not task.done():
                    task.cancel()
        if self._mismatch is held:
            self._mismatch = None
            held.channel.close()

    @staticmethod
    def _loop_waiter(awaitable: Awaitable[object]) -> asyncio.Future[object]:
        return asyncio.ensure_future(awaitable)

    async def _select(self) -> Target:
        if self._socket_path is not None:
            return Target(path=self._socket_path, kind=Kind.USER)
        try:
            return await select_target(self._host)
        except (NoBrokerError, PeerMismatchError) as exc:
            raise self._selection_failure(exc) from exc
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise BrokerUnavailableError(
                UnavailablePhase.UNAVAILABLE, _texts.unavailable(str(exc))
            ) from exc

    async def _hello(self, stub: local_grpc.LocalStub) -> HelloResult:
        try:
            async with asyncio.timeout(self._hello_bound):
                response = await stub.Hello(
                    local_pb2.HelloRequest(protocol_version=self._protocol_version)
                )
        except GRPCError as exc:
            detail = error_detail(exc)
            if (
                detail is not None
                and detail.code == local_pb2.ERROR_CODE_VERSION_MISMATCH
            ):
                return HelloResult(
                    compatible=False,
                    broker_version=0,
                    level=0,
                    refusal=detail.message,
                )
            raise
        version = int(response.protocol_version)
        return HelloResult(
            compatible=version == self._protocol_version,
            broker_version=version,
            level=int(response.level),
            refusal="",
        )

    async def _dial_failure(
        self, target: Target, channel: CheckedChannel, exc: BaseException
    ) -> BrokerUnavailableError:
        detail = _cause_text(exc)
        info = await self._probe_target(target)
        if info is None:
            return self._failure_for_target(target, detail)
        if info.outcome is ProbeOutcome.OK and not channel._connected:
            return BrokerUnavailableError(
                UnavailablePhase.REJECTED, self._handshake_detail(exc)
            )
        return self._probe_failure(target, info, detail)

    async def _probe_target(self, target: Target) -> ProbeInfo | None:
        if target.kind is not Kind.USER and target.kind is not Kind.SYSTEM:
            return None
        euid = self._host.euid()
        info = await self._host.probe(target.path, target.kind, euid)
        # Classification, unlike selection, accepts a socket answered by this
        # account or root whatever the target's kind: Go's inspectSocket does
        # the same in failure and lost classification.
        if (
            info.outcome is ProbeOutcome.WRONG_PEER
            and info.peer_uid is not None
            and peer_may_serve(info.peer_uid, euid)
        ):
            return ProbeInfo(ProbeOutcome.OK, info.peer_uid)
        return info

    def _selection_failure(self, exc: Exception) -> BrokerUnavailableError:
        if isinstance(exc, NoBrokerError):
            return BrokerUnavailableError(UnavailablePhase.NO_BROKER, _texts.NO_BROKER)
        if isinstance(exc, PeerMismatchError):
            return BrokerUnavailableError(
                UnavailablePhase.UNAVAILABLE,
                _texts.selection_mismatch(
                    exc.kind, exc.path, exc.uid, self._host.euid()
                ),
            )
        return BrokerUnavailableError(
            UnavailablePhase.UNAVAILABLE, _texts.unavailable(str(exc))
        )

    def _probe_failure(
        self, target: Target, info: ProbeInfo, detail: str
    ) -> BrokerUnavailableError:
        euid = self._host.euid()
        if info.outcome in (ProbeOutcome.MISSING, ProbeOutcome.REFUSED):
            if target.kind is Kind.SYSTEM:
                return BrokerUnavailableError(
                    UnavailablePhase.NO_BROKER,
                    _texts.system_broker_unavailable(euid == 0),
                )
            return BrokerUnavailableError(UnavailablePhase.NO_BROKER, _texts.NO_BROKER)
        if info.outcome is ProbeOutcome.WRONG_PEER:
            return BrokerUnavailableError(
                UnavailablePhase.UNAVAILABLE,
                _texts.mismatch_text(
                    target.kind, target.path, info.peer_uid or 0, euid
                ),
            )
        if info.outcome is ProbeOutcome.OK:
            if target.kind is Kind.SYSTEM:
                return BrokerUnavailableError(
                    UnavailablePhase.UNAVAILABLE,
                    _texts.system_broker_unresponsive(detail, self._caller),
                )
            return BrokerUnavailableError(
                UnavailablePhase.UNAVAILABLE, _texts.unavailable(detail)
            )
        if target.kind is Kind.SYSTEM:
            return BrokerUnavailableError(
                UnavailablePhase.UNAVAILABLE,
                _texts.system_broker_unreachable(target.path, detail, self._caller),
            )
        return BrokerUnavailableError(
            UnavailablePhase.UNAVAILABLE, _texts.unavailable(detail)
        )

    def _failure_for_target(
        self, target: Target, detail: str
    ) -> BrokerUnavailableError:
        if target.kind is Kind.SYSTEM:
            return BrokerUnavailableError(
                UnavailablePhase.UNAVAILABLE,
                _texts.system_broker_unresponsive(detail, self._caller),
            )
        return BrokerUnavailableError(
            UnavailablePhase.UNAVAILABLE, _texts.unavailable(detail)
        )

    def _handshake_detail(self, exc: BaseException) -> str:
        detail = error_detail(exc)
        if detail is not None:
            return detail.message
        return _texts.BROKER_REFUSED_CONNECTION
