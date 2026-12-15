"""The one place the Python SDK creates sockets, connects them and reads peers.

The SDK subclasses :class:`grpclib.client.Channel` and replaces the method that
creates its connection. The replacement makes an ``AF_UNIX`` stream socket,
connects it to the selected path, reads the answering process's credentials and
refuses the socket unless its uid is this account's or root; only then does it
hand the connected socket to grpclib, which writes the HTTP/2 preface. Selection
probes use the same connect-and-read code with the kind-specific check. A
direct-copy transfer creates its private listening socket and its dialed Unix
socket through the helpers below. No other module of the package opens a socket
or builds a channel.
"""

from __future__ import annotations

import asyncio
import enum
import errno
import os
import socket
import struct
import sys
import tempfile
from dataclasses import dataclass
from typing import TYPE_CHECKING

import grpclib.client
from grpclib.exceptions import GRPCError

from .._localpb import local_pb2

if TYPE_CHECKING:
    from grpclib.protocol import H2Protocol

PROTOCOL_VERSION = 1

# A selection probe, and the connect of every channel, is bounded at one
# second; a connection becoming ready and its Hello at three.
PROBE_TIMEOUT = 1.0
HELLO_TIMEOUT = 3.0

# macOS reports the peer credentials through LOCAL_PEERCRED at level SOL_LOCAL
# (0); struct xucred is 76 bytes and starts with cr_version and cr_uid.
XUCRED_VERSION = 0
XUCRED_SIZE = 76
SOL_LOCAL = 0
LOCAL_PEERCRED = 0x001


class Kind(enum.Enum):
    """The kind of Broker a target names."""

    USER = "user"
    SYSTEM = "system"


@dataclass(frozen=True)
class Target:
    """The local socket of a Broker and its kind."""

    path: str
    kind: Kind


class PeerAccountError(Exception):
    """A socket is answered by an account that may not serve a Broker at its path."""

    def __init__(self, path: str, uid: int, euid: int) -> None:
        self.path = path
        self.uid = uid
        self.euid = euid
        super().__init__(
            f"the Broker socket {path} is served by uid {uid}, "
            f"not this account ({euid}) or root"
        )


class PeerCredentialsError(Exception):
    """The peer credentials of a connected socket could not be read."""

    def __init__(self, path: str, cause: BaseException) -> None:
        self.path = path
        self.cause = cause
        super().__init__(f"cannot read the peer credentials of {path}: {cause}")


class ProbeOutcome(enum.Enum):
    """What a raw connection to a candidate socket found."""

    OK = enum.auto()
    MISSING = enum.auto()
    REFUSED = enum.auto()
    DENIED = enum.auto()
    OTHER = enum.auto()
    WRONG_PEER = enum.auto()


@dataclass(frozen=True)
class ProbeInfo:
    """The outcome of one probe and, when it connected, the answering uid."""

    outcome: ProbeOutcome
    peer_uid: int | None = None


def _xucred(sock: socket.socket) -> tuple[int, int]:
    """The macOS xucred version and uid of the socket's peer."""
    raw = sock.getsockopt(SOL_LOCAL, LOCAL_PEERCRED, XUCRED_SIZE)
    version, uid = struct.unpack_from("=II", raw, 0)
    return int(version), int(uid)


def peer_uid(sock: socket.socket) -> int:
    """Read the effective uid of the process at the other end of *sock*."""
    if sys.platform.startswith("linux"):
        raw = sock.getsockopt(
            socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i")
        )
        _pid, uid, _gid = struct.unpack("3i", raw)
        return int(uid)
    if sys.platform == "darwin":
        version, uid = _xucred(sock)
        if version != XUCRED_VERSION:
            raise OSError(
                f"the socket's xucred version is {version}, not {XUCRED_VERSION}"
            )
        return uid
    raise OSError("peer credentials are not supported on this platform")


def peer_may_serve(uid: int, euid: int) -> bool:
    """Whether the answering uid may serve a Broker socket to this account."""
    return uid == euid or uid == 0


def peer_allowed(kind: Kind, uid: int, euid: int) -> bool:
    """Whether a selection probe of *kind* accepts the answering uid."""
    if kind is Kind.SYSTEM:
        return uid == 0
    return uid == euid


def classify_os_error(exc: OSError) -> ProbeOutcome:
    """Map a connect error to a probe outcome."""
    if exc.errno in (errno.ENOENT, errno.ENOTDIR):
        return ProbeOutcome.MISSING
    # Linux reports ECONNREFUSED for a path that is not a socket, macOS
    # reports ENOTSOCK; both mean nothing accepts connections there. The
    # constants carry each platform's own values.
    if exc.errno in (errno.ECONNREFUSED, errno.ENOTSOCK):
        return ProbeOutcome.REFUSED
    if exc.errno in (errno.EPERM, errno.EACCES):
        return ProbeOutcome.DENIED
    return ProbeOutcome.OTHER


async def connect_socket(loop: asyncio.AbstractEventLoop, path: str) -> socket.socket:
    """Connect an AF_UNIX stream socket to *path* within the probe bound."""
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.setblocking(False)
    try:
        async with asyncio.timeout(PROBE_TIMEOUT):
            await loop.sock_connect(sock, path)
    except BaseException:
        sock.close()
        raise
    return sock


async def probe_path(
    loop: asyncio.AbstractEventLoop, path: str, kind: Kind, euid: int
) -> ProbeInfo:
    """Connect to *path*, read the answering uid and apply the kind's check."""
    try:
        sock = await connect_socket(loop, path)
    except TimeoutError:
        return ProbeInfo(ProbeOutcome.OTHER)
    except OSError as exc:
        return ProbeInfo(classify_os_error(exc))
    try:
        try:
            uid = peer_uid(sock)
        except OSError:
            return ProbeInfo(ProbeOutcome.OTHER)
    finally:
        sock.close()
    if not peer_allowed(kind, uid, euid):
        return ProbeInfo(ProbeOutcome.WRONG_PEER, uid)
    return ProbeInfo(ProbeOutcome.OK, uid)


class CheckedChannel(grpclib.client.Channel):
    """A grpclib channel whose every connection is a checked AF_UNIX socket."""

    def __init__(self, *, path: str, euid: int) -> None:
        super().__init__(path=path)
        self._checked_path = path
        self._euid = euid
        self._lost = asyncio.Event()
        self._lost_exception: BaseException | None = None

    @property
    def lost_event(self) -> asyncio.Event:
        """The event set when the latest connection's protocol was lost."""
        return self._lost

    @property
    def lost_exception(self) -> BaseException | None:
        """The exception the latest connection was lost with, when one was given."""
        return self._lost_exception

    async def _create_connection(self) -> H2Protocol:
        sock = await connect_socket(self._loop, self._checked_path)
        try:
            try:
                uid = peer_uid(sock)
            except OSError as exc:
                raise PeerCredentialsError(self._checked_path, exc) from exc
            if not peer_may_serve(uid, self._euid):
                raise PeerAccountError(self._checked_path, uid, self._euid)
            _, protocol = await self._loop.create_unix_connection(
                self._protocol_factory, sock=sock
            )
        except BaseException:
            sock.close()
            raise
        self._wrap_lost(protocol)
        return protocol

    def _wrap_lost(self, protocol: H2Protocol) -> None:
        self._lost = asyncio.Event()
        self._lost_exception = None
        original = protocol.connection_lost

        def connection_lost(exc: BaseException | None) -> None:
            self._lost_exception = exc
            self._lost.set()
            original(exc)

        protocol.connection_lost = connection_lost  # type: ignore[method-assign]


def open_channel(path: str, euid: int) -> CheckedChannel:
    """The SDK's only channel constructor; the callers close it when done."""
    return CheckedChannel(path=path, euid=euid)


def error_detail(exc: BaseException) -> local_pb2.ErrorDetail | None:
    """The Broker's ErrorDetail in a grpclib error, or None.

    The channel decodes ``grpc-status-details-bin`` with grpclib's protocol
    status-details codec, so a refusal arrives in ``GRPCError.details``.
    """
    if not isinstance(exc, GRPCError) or exc.details is None:
        return None
    for detail in exc.details:
        if isinstance(detail, local_pb2.ErrorDetail):
            return detail
    return None


def euid_of_process() -> int:
    """The calling process's effective uid; a seam for tests."""
    return os.geteuid()


# Direct-copy Unix sockets: a private directory of mode 0700 holding a socket of
# mode 0600, both removed when the listener closes. The longest path fits
# sun_path on Linux and macOS.
DIRECT_MAX_SOCKET_PATH = 103
DIRECT_SOCKET_NAME = "s"
DIRECT_SOCKET_DIR_PREFIX = "peers-dc-"


class DirectListener:
    """A receiving adapter's private Unix listening socket for a direct copy."""

    def __init__(self, sock: socket.socket, directory: str, path: str) -> None:
        self._sock = sock
        self.directory = directory
        self.path = path
        self._closed = False

    @property
    def sock(self) -> socket.socket:
        """The non-blocking listening socket."""
        return self._sock

    def close(self) -> None:
        """Close the socket and remove its path and directory; idempotent."""
        if self._closed:
            return
        self._closed = True
        try:
            self._sock.close()
        finally:
            try:
                os.unlink(self.path)
            except FileNotFoundError:
                pass
            try:
                os.rmdir(self.directory)
            except OSError:
                pass


def _remove_direct_dir(directory: str, path: str | None = None) -> None:
    if path is not None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
    try:
        os.rmdir(directory)
    except OSError:
        pass


def create_direct_listener() -> DirectListener:
    """Bind a private direct-copy listener under a short temporary base.

    The base is the system temporary directory, then ``/tmp`` when the first
    leaves no room for the socket path. An error creating a directory under the
    first base falls through to the next; the last error is raised when no base
    works.
    """
    bases: list[str] = []
    tmp = tempfile.gettempdir()
    if tmp:
        bases.append(tmp)
    if "/tmp" not in bases:
        bases.append("/tmp")
    last_error: OSError | None = None
    for base in bases:
        try:
            directory = tempfile.mkdtemp(prefix=DIRECT_SOCKET_DIR_PREFIX, dir=base)
        except OSError as exc:
            last_error = exc
            continue
        directory = os.path.abspath(directory)
        path = os.path.join(directory, DIRECT_SOCKET_NAME)
        if len(os.fsencode(path)) > DIRECT_MAX_SOCKET_PATH:
            _remove_direct_dir(directory)
            last_error = OSError(
                errno.ENAMETOOLONG,
                f"direct-copy socket path {path!r} exceeds "
                f"{DIRECT_MAX_SOCKET_PATH} bytes",
            )
            continue
        sock: socket.socket | None = None
        try:
            os.chmod(directory, 0o700)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.bind(path)
            os.chmod(path, 0o600)
            sock.listen(8)
            sock.setblocking(False)
            return DirectListener(sock, directory, path)
        except OSError as exc:
            if sock is not None:
                sock.close()
            _remove_direct_dir(directory, path)
            last_error = exc
    if last_error is None:
        last_error = OSError(errno.ENOENT, "no usable direct-copy socket base")
    raise last_error


def new_direct_socket() -> socket.socket:
    """Make an unconnected non-blocking Unix stream socket for a direct copy."""
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.setblocking(False)
    except OSError:
        sock.close()
        raise
    return sock


def direct_socket_from_fd(fd: int) -> socket.socket:
    """Adopt a received socketpair end as a non-blocking Unix stream socket.

    The descriptor belongs to this function once it is called: on success the
    returned socket owns it, and a failure closes it before raising.
    """
    sock: socket.socket | None = None
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM, fileno=fd)
        sock.set_inheritable(False)
        sock.setblocking(False)
    except BaseException:
        if sock is not None:
            sock.close()
        else:
            try:
                os.close(fd)
            except OSError:
                pass
        raise
    return sock


async def connect_direct(sock: socket.socket, path: str) -> None:
    """Connect a non-blocking direct-copy socket through the running loop."""
    await asyncio.get_running_loop().sock_connect(sock, path)
