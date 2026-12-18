"""Tests of the connection factory, the account check and the connection rule."""

import asyncio
import errno
import os
import socket
import stat
import sys
import tempfile
from pathlib import Path

import pytest

import peers
import peers._localclient._connection as _connection
from peers._localclient._connection import (
    HELLO_TIMEOUT,
    PROBE_TIMEOUT,
    XUCRED_VERSION,
    CheckedChannel,
    Kind,
    PeerAccountError,
    ProbeOutcome,
    classify_os_error,
    connect_socket,
    error_detail,
    open_channel,
    peer_allowed,
    peer_uid,
    probe_path,
)
from peers._localpb import local_grpc, local_pb2

from ._support import RawListener

EUID = os.geteuid()

TOKENS = (
    "socket.socket(",
    "create_connection",
    "open_connection",
    "open_unix_connection",
    "create_unix_connection",
    "sock_connect",
)


def test_peer_uid_of_a_socket_pair_is_this_process() -> None:
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        assert peer_uid(left) == EUID
    finally:
        left.close()
        right.close()


@pytest.mark.skipif(
    sys.platform != "darwin",
    reason="struct xucred exists only in macOS peer credentials",
)
def test_macos_reads_the_xucred_version_and_the_exact_uid() -> None:
    from peers._localclient._connection import _xucred

    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        version, uid = _xucred(left)
        assert version == XUCRED_VERSION
        assert uid == EUID
    finally:
        left.close()
        right.close()


@pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="SO_PEERCRED exists only on Linux"
)
def test_linux_reads_this_accounts_uid() -> None:
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        assert peer_uid(left) == EUID
    finally:
        left.close()
        right.close()


async def test_the_factory_socket_is_a_unix_socket(socket_dir: str) -> None:
    listener = RawListener(os.path.join(socket_dir, "broker.sock"))
    await listener.start()
    try:
        sock = await connect_socket(asyncio.get_running_loop(), listener.path)
        try:
            assert sock.family == socket.AF_UNIX
        finally:
            sock.close()
    finally:
        await listener.stop()


def test_classify_connect_errors() -> None:
    assert (
        classify_os_error(OSError(errno.ENOENT, "no such file")) is ProbeOutcome.MISSING
    )
    assert (
        classify_os_error(OSError(errno.ENOTDIR, "not a directory"))
        is ProbeOutcome.MISSING
    )
    assert (
        classify_os_error(OSError(errno.ECONNREFUSED, "refused"))
        is ProbeOutcome.REFUSED
    )
    assert (
        classify_os_error(OSError(errno.ENOTSOCK, "not a socket"))
        is ProbeOutcome.REFUSED
    )
    assert (
        classify_os_error(OSError(errno.EPERM, "not permitted")) is ProbeOutcome.DENIED
    )
    assert classify_os_error(OSError(errno.EACCES, "denied")) is ProbeOutcome.DENIED
    assert classify_os_error(OSError(5, "other")) is ProbeOutcome.OTHER


def test_the_contract_time_bounds() -> None:
    assert PROBE_TIMEOUT == 1.0
    assert HELLO_TIMEOUT == 3.0


def test_classify_uses_the_platform_errno_constants() -> None:
    source = Path(_connection.__file__).read_text(encoding="utf-8")
    for name in (
        "errno.ENOENT",
        "errno.ENOTDIR",
        "errno.ECONNREFUSED",
        "errno.ENOTSOCK",
        "errno.EPERM",
        "errno.EACCES",
    ):
        assert name in source
    assert "errno in (111" not in source
    assert "errno in (88" not in source


async def test_probing_a_missing_socket(socket_dir: str) -> None:
    loop = asyncio.get_running_loop()
    assert (
        await probe_path(loop, os.path.join(socket_dir, "absent.sock"), Kind.USER, EUID)
    ).outcome is ProbeOutcome.MISSING


async def test_probing_a_socket_that_refuses(socket_dir: str) -> None:
    path = os.path.join(socket_dir, "bound.sock")
    bound = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    bound.bind(path)
    try:
        loop = asyncio.get_running_loop()
        assert (
            await probe_path(loop, path, Kind.USER, EUID)
        ).outcome is ProbeOutcome.REFUSED
    finally:
        bound.close()


async def test_probing_a_user_socket_served_by_this_account(socket_dir: str) -> None:
    listener = RawListener(os.path.join(socket_dir, "broker.sock"))
    await listener.start()
    try:
        loop = asyncio.get_running_loop()
        result = await probe_path(loop, listener.path, Kind.USER, EUID)
        assert result.outcome is ProbeOutcome.OK
        assert result.peer_uid == EUID
    finally:
        await listener.stop()


async def test_probing_refuses_an_account_other_than_the_expected_one(
    socket_dir: str,
) -> None:
    listener = RawListener(os.path.join(socket_dir, "broker.sock"))
    await listener.start()
    try:
        loop = asyncio.get_running_loop()
        result = await probe_path(loop, listener.path, Kind.USER, EUID + 1)
        assert result.outcome is ProbeOutcome.WRONG_PEER
        assert result.peer_uid == EUID
    finally:
        await listener.stop()


@pytest.mark.skipif(
    EUID == 0,
    reason="the refusal path needs an answering uid that is neither expected nor root",
)
async def test_the_check_refuses_before_any_byte_is_written(socket_dir: str) -> None:
    listener = RawListener(os.path.join(socket_dir, "broker.sock"))
    await listener.start()
    channel = CheckedChannel(path=listener.path, euid=EUID + 1)
    try:
        stub = local_grpc.LocalStub(channel)
        with pytest.raises(PeerAccountError) as raised:
            await stub.Hello(local_pb2.HelloRequest(protocol_version=1))
        assert str(raised.value) == (
            f"the Broker socket {listener.path} is served by uid {EUID}, "
            f"not this account ({EUID + 1}) or root"
        )
        await listener.wait_for_connections(1)
        assert listener.bytes[0] == 0

        control = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        control.connect(listener.path)
        control.sendall(b"CONTROL-" + bytes(range(30)))
        control.close()
        await listener.wait_for_connections(2)
        assert listener.bytes[1] == 38
    finally:
        channel.close()
        await listener.stop()


def _channel_uses(text: str) -> list[str]:
    """Every call of a Channel or a class basing itself on one, by AST."""
    import ast

    findings: list[str] = []
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return findings

    def is_channel(node: ast.expr) -> bool:
        if isinstance(node, ast.Name):
            return node.id == "Channel"
        if isinstance(node, ast.Attribute):
            return node.attr == "Channel"
        return False

    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and is_channel(node.func):
            findings.append(f"call at line {node.lineno}")
        elif isinstance(node, ast.ClassDef):
            for base in node.bases:
                if is_channel(base):
                    findings.append(f"base at line {node.lineno}")
    return findings


def test_the_channel_scan_finds_every_form() -> None:
    assert _channel_uses('from grpclib import client\nclient.Channel(path="x")\n')
    assert _channel_uses('import grpclib.client as gc\ngc.Channel(path="x")\n')
    assert _channel_uses("class X(grpclib.client.Channel):\n    pass\n")
    assert _channel_uses('Channel(path="x")\n')
    assert _channel_uses("x = 1\n") == []


def test_only_the_connection_factory_opens_sockets_or_builds_a_channel() -> None:
    root = Path(peers.__file__).parent
    allowed = Path("_localclient/_connection.py")
    offenders: list[tuple[str, str]] = []
    for path in root.rglob("*.py"):
        rel = path.relative_to(root)
        if rel.parts[0] == "_localpb" or rel == allowed:
            continue
        text = path.read_text(encoding="utf-8")
        for token in TOKENS:
            if token in text:
                offenders.append((str(rel), token))
        for finding in _channel_uses(text):
            offenders.append((str(rel), finding))
    assert offenders == []


def test_error_detail_ignores_errors_without_details() -> None:
    from grpclib.const import Status
    from grpclib.exceptions import GRPCError

    assert error_detail(RuntimeError("boom")) is None
    assert error_detail(GRPCError(Status.INTERNAL, "boom")) is None


def test_peer_allowed_by_kind() -> None:
    other = EUID + 1
    assert peer_allowed(Kind.SYSTEM, 0, EUID) is True
    assert peer_allowed(Kind.SYSTEM, other, EUID) is False
    assert peer_allowed(Kind.USER, EUID, EUID) is True
    assert peer_allowed(Kind.USER, other, EUID) is False
    # As root the system socket's answering uid and the caller's are both 0;
    # another uid is refused.
    assert peer_allowed(Kind.SYSTEM, 0, 0) is True
    assert peer_allowed(Kind.SYSTEM, 1, 0) is False
    # A system socket served by the caller's own non-root uid is refused; the
    # values are fixed so the case does not depend on the account running it.
    assert peer_allowed(Kind.SYSTEM, 1001, 1001) is False


async def test_probing_reports_unreadable_credentials(
    socket_dir: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    listener = RawListener(os.path.join(socket_dir, "broker.sock"))
    await listener.start()
    try:

        def unreadable(sock: socket.socket) -> int:
            raise OSError("no credentials")

        monkeypatch.setattr(_connection, "peer_uid", unreadable)
        loop = asyncio.get_running_loop()
        result = await probe_path(loop, listener.path, Kind.USER, EUID)
        assert result.outcome is ProbeOutcome.OTHER
    finally:
        await listener.stop()


async def test_probing_reports_a_connect_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def timeout(loop: asyncio.AbstractEventLoop, path: str) -> socket.socket:
        raise TimeoutError

    monkeypatch.setattr(_connection, "connect_socket", timeout)
    result = await probe_path(
        asyncio.get_running_loop(), "/nonexistent", Kind.USER, EUID
    )
    assert result.outcome is ProbeOutcome.OTHER


async def test_a_new_channel_has_no_lost_connection() -> None:
    channel = open_channel("/nonexistent", EUID)
    try:
        assert channel.lost_exception is None
        assert not channel.lost_event.is_set()
    finally:
        channel.close()


def _short_direct_base() -> str:
    """A temporary base short enough for a direct-copy socket path.

    The gate passes the caller's system temporary directory in
    PEERS_TEST_SYSTEM_TMPDIR; /tmp is the base create_direct_listener itself
    falls back to when the configured base leaves no room for the socket path.
    """
    base = os.environ.get("PEERS_TEST_SYSTEM_TMPDIR") or tempfile.gettempdir()
    # create_direct_listener adds "/peers-dc-<8 random chars>/s" below the base.
    overhead = (
        len(os.sep)
        + len(_connection.DIRECT_SOCKET_DIR_PREFIX)
        + 8
        + len(os.sep)
        + len(_connection.DIRECT_SOCKET_NAME)
    )
    if len(os.fsencode(base)) + overhead <= _connection.DIRECT_MAX_SOCKET_PATH:
        return base
    return "/tmp"


@pytest.mark.parametrize("branch", ["fits", "falls_back"])
def test_direct_listener_is_private_and_cleaned(
    branch: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    long_base: Path | None = None
    if branch == "fits":
        base = _short_direct_base()
    else:
        long_base = tmp_path / ("a" * _connection.DIRECT_MAX_SOCKET_PATH)
        long_base.mkdir()
        base = str(long_base)
    monkeypatch.setattr(
        "peers._localclient._connection.tempfile.gettempdir", lambda: base
    )
    listener = _connection.create_direct_listener()
    try:
        assert len(listener.path) <= _connection.DIRECT_MAX_SOCKET_PATH
        if branch == "fits":
            assert listener.directory.startswith(base)
        else:
            assert os.path.dirname(listener.directory) == "/tmp"
            assert os.path.basename(listener.directory).startswith(
                _connection.DIRECT_SOCKET_DIR_PREFIX
            )
        dir_stat = os.stat(listener.directory)
        assert stat.S_IMODE(dir_stat.st_mode) == 0o700
        sock_stat = os.stat(listener.path)
        assert stat.S_ISSOCK(sock_stat.st_mode)
        assert stat.S_IMODE(sock_stat.st_mode) == 0o600
        assert listener.sock.family == socket.AF_UNIX
        assert listener.sock.getblocking() is False
    finally:
        listener.close()
    assert not os.path.exists(listener.path)
    assert not os.path.exists(listener.directory)
    listener.close()
    if long_base is not None:
        assert list(long_base.iterdir()) == []


def test_direct_listener_falls_back_from_long_tempdir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    long_base = tmp_path / ("a" * 90)
    long_base.mkdir()
    monkeypatch.setattr(
        "peers._localclient._connection.tempfile.gettempdir", lambda: str(long_base)
    )
    listener = _connection.create_direct_listener()
    try:
        assert len(listener.path) <= _connection.DIRECT_MAX_SOCKET_PATH
        assert not listener.path.startswith(str(long_base))
    finally:
        listener.close()
    assert list(long_base.iterdir()) == []


def test_new_direct_socket_is_a_nonblocking_unix_socket() -> None:
    sock = _connection.new_direct_socket()
    try:
        assert sock.family == socket.AF_UNIX
        assert sock.type == socket.SOCK_STREAM
        assert sock.getblocking() is False
    finally:
        sock.close()
