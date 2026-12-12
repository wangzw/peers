"""In-process servers and host seams shared by the localclient tests."""

from __future__ import annotations

import asyncio
import os
import stat
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, cast

from grpclib.const import Cardinality, Handler, Status
from grpclib.exceptions import GRPCError, StreamTerminatedError
from grpclib.protocol import H2Protocol
from grpclib.server import Server, Stream

from peers._localclient._connection import Kind, ProbeInfo, ProbeOutcome
from peers._localpb import local_pb2

if TYPE_CHECKING:
    from grpclib._typing import IServable


class HelloService:
    """A Local service that answers Hello and nothing else."""

    def __init__(
        self,
        *,
        version: int = 1,
        level: int = 0,
        refusal: str | None = None,
        delay: float = 0.0,
        gate: asyncio.Event | None = None,
        error_message: str | None = None,
    ) -> None:
        self.version = version
        self.level = level
        self.refusal = refusal
        self.delay = delay
        self.gate = gate
        self.error_message = error_message
        self.calls = 0

    def __mapping__(self) -> dict[str, Handler]:
        """The one method this server answers; grpclib dispatches by name."""
        return {
            "/internal.broker.localpb.Local/Hello": Handler(
                self.Hello,
                Cardinality.UNARY_UNARY,
                local_pb2.HelloRequest,
                local_pb2.HelloResponse,
            )
        }

    async def Hello(
        self, stream: Stream[local_pb2.HelloRequest, local_pb2.HelloResponse]
    ) -> None:
        self.calls += 1
        await stream.recv_message()
        if self.gate is not None:
            await self.gate.wait()
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.refusal is not None:
            raise GRPCError(
                Status.FAILED_PRECONDITION,
                self.refusal,
                [
                    local_pb2.ErrorDetail(
                        code=local_pb2.ERROR_CODE_VERSION_MISMATCH,
                        message=self.refusal,
                    )
                ],
            )
        if self.error_message is not None:
            raise GRPCError(Status.INTERNAL, self.error_message)
        try:
            await stream.send_message(
                local_pb2.HelloResponse(
                    protocol_version=self.version,
                    level=cast("local_pb2.ServiceLevel", self.level),
                )
            )
        except asyncio.CancelledError:
            raise
        except StreamTerminatedError:
            # The client's deadline may have ended after the gate opened.
            return


class _TrackingServer(Server):
    """A grpclib server that closes its connections when it stops.

    grpclib's Server.wait_closed waits for every connection the asyncio server
    still holds, so closing only the listening socket leaves an open client
    connection waiting forever.
    """

    def __init__(self, handlers: list[IServable]) -> None:
        super().__init__(handlers)
        self._protocols: set[H2Protocol] = set()

    def _protocol_factory(self) -> H2Protocol:
        protocol = super()._protocol_factory()
        self._protocols.add(protocol)
        return protocol

    def close(self) -> None:
        super().close()
        for protocol in list(self._protocols):
            try:
                protocol.connection.close()
            except AttributeError:
                pass


class HelloServer:
    """A grpclib Local server on a Unix socket under a test directory."""

    def __init__(self, path: str, service: HelloService) -> None:
        self.path = path
        self.service = service
        self._server: Server | None = None

    @classmethod
    async def start(
        cls,
        *,
        directory: str,
        version: int = 1,
        level: int = 0,
        refusal: str | None = None,
        delay: float = 0.0,
        gate: asyncio.Event | None = None,
        error_message: str | None = None,
    ) -> HelloServer:
        service = HelloService(
            version=version,
            level=level,
            refusal=refusal,
            delay=delay,
            gate=gate,
            error_message=error_message,
        )
        server = cls(os.path.join(directory, "broker.sock"), service)
        await server._serve()
        return server

    async def _serve(self) -> None:
        self._server = _TrackingServer([cast("IServable", self.service)])
        await self._server.start(path=self.path)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
            try:
                os.unlink(self.path)
            except FileNotFoundError:
                pass

    async def restart(self) -> None:
        await self._serve()


class RawListener:
    """An AF_UNIX listener that records how many bytes each connection wrote."""

    def __init__(self, path: str) -> None:
        self.path = path
        self.connections = 0
        self.bytes: list[int] = []
        self._server: asyncio.AbstractServer | None = None
        self._changed = asyncio.Event()

    async def start(self) -> None:
        self._server = await asyncio.start_unix_server(self._handle, path=self.path)

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.connections += 1
        total = 0
        try:
            while True:
                chunk = await reader.read(65536)
                if not chunk:
                    break
                total += len(chunk)
        except (ConnectionError, OSError):
            pass
        finally:
            self.bytes.append(total)
            self._changed.set()
            writer.close()
            await writer.wait_closed()

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def wait_for_connections(self, count: int, timeout: float = 5.0) -> None:
        async def _wait() -> None:
            while len(self.bytes) < count:
                self._changed.clear()
                await self._changed.wait()

        await asyncio.wait_for(_wait(), timeout)


class ClosingListener:
    """An AF_UNIX listener that accepts a connection and closes it at once."""

    def __init__(self, path: str) -> None:
        self.path = path
        self.connections = 0
        self._server: asyncio.AbstractServer | None = None

    async def start(self) -> None:
        self._server = await asyncio.start_unix_server(self._handle, path=self.path)

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.connections += 1
        writer.close()
        await writer.wait_closed()

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None


DIR_MODE = stat.S_IFDIR | 0o700
LINK_MODE = stat.S_IFLNK | 0o777


def fake_stat(*, mode: int = DIR_MODE, uid: int = 1001) -> os.stat_result:
    """An os.stat_result with the fields the path rules read."""
    return os.stat_result((mode, 0, 0, 1, uid, 0, 0, 0, 0, 0))


def lstat_from(files: dict[str, os.stat_result]) -> Callable[[str], os.stat_result]:
    """An lstat seam that answers from *files* and raises FileNotFoundError otherwise."""

    def lstat(path: str) -> os.stat_result:
        if path in files:
            return files[path]
        raise FileNotFoundError(path)

    return lstat


@asynccontextmanager
async def running_server(
    *,
    directory: str,
    version: int = 1,
    level: int = 0,
    refusal: str | None = None,
    delay: float = 0.0,
    gate: asyncio.Event | None = None,
    error_message: str | None = None,
) -> AsyncIterator[HelloServer]:
    """A Hello server that is stopped however its test ends."""
    server = await HelloServer.start(
        directory=directory,
        version=version,
        level=level,
        refusal=refusal,
        delay=delay,
        gate=gate,
        error_message=error_message,
    )
    try:
        yield server
    finally:
        await server.stop()


@dataclass
class FakeHost:
    """The selection seams, driven by the test."""

    euid_value: int = 1001
    platform: str = "linux"
    files: dict[str, os.stat_result] = field(default_factory=dict)
    probes: dict[tuple[str, Kind], list[ProbeInfo]] = field(default_factory=dict)
    default_probe: ProbeInfo = field(
        default_factory=lambda: ProbeInfo(ProbeOutcome.MISSING)
    )
    getconf_result: str = "/private/tmp/user"
    getconf_error: Exception | None = None
    lock_held_dirs: set[str] = field(default_factory=set)

    getconf_timeouts: list[float] = field(default_factory=list)
    sleeps: list[float] = field(default_factory=list)
    probes_made: list[tuple[str, Kind]] = field(default_factory=list)
    locks_asked: list[tuple[str, int]] = field(default_factory=list)

    def euid(self) -> int:
        return self.euid_value

    def lstat(self, path: str) -> os.stat_result:
        try:
            return self.files[path]
        except KeyError:
            raise FileNotFoundError(path) from None

    async def getconf(self, timeout: float) -> str:
        self.getconf_timeouts.append(timeout)
        if self.getconf_error is not None:
            raise self.getconf_error
        return self.getconf_result

    async def probe(self, path: str, kind: Kind, euid: int) -> ProbeInfo:
        self.probes_made.append((path, kind))
        queue = self.probes.get((path, kind))
        if queue:
            return queue.pop(0)
        return self.default_probe

    async def sleep(self, delay: float) -> None:
        self.sleeps.append(delay)

    def lock_held(self, runtime_dir: str, euid: int) -> bool:
        self.locks_asked.append((runtime_dir, euid))
        return runtime_dir in self.lock_held_dirs
