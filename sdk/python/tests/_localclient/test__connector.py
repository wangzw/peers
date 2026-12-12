"""Tests of the connector: selection, Hello, reconnection and classification."""

import asyncio
import os
import socket

import pytest

from peers._localclient import (
    PROTOCOL_VERSION,
    BrokerUnavailableError,
    Kind,
    Target,
    UnavailablePhase,
    _texts,
)
from peers._localclient._connection import (
    CheckedChannel,
    ProbeInfo,
    ProbeOutcome,
    open_channel,
    probe_path,
)
from peers._localclient._connector import (
    Connector,
    MakeChannel,
    Probe,
    _Host,
)

from ._support import ClosingListener, running_server

EUID = os.geteuid()
CALLER = "prog"


async def real_probe(path: str, kind: Kind, euid: int) -> ProbeInfo:
    return await probe_path(asyncio.get_running_loop(), path, kind, euid)


async def failing_getconf(timeout: float) -> str:
    raise AssertionError("getconf must not run")


async def no_sleep(delay: float) -> None:
    return None


def no_files(path: str) -> os.stat_result:
    raise FileNotFoundError(path)


def make_host(
    *,
    euid: int = EUID,
    probe: Probe | None = None,
    make_channel: MakeChannel | None = None,
) -> _Host:
    return _Host(
        euid=lambda: euid,
        platform="linux",
        lstat=no_files,
        getconf=failing_getconf,
        probe=probe or real_probe,
        sleep=no_sleep,
        lock_held=lambda runtime_dir, euid: False,
        make_channel=make_channel or open_channel,
    )


async def test_connect_returns_a_checked_hello_connection(socket_dir: str) -> None:
    calls: list[tuple[str, int]] = []

    def counting_channel(path: str, euid: int) -> CheckedChannel:
        calls.append((path, euid))
        return open_channel(path, euid)

    async with running_server(directory=socket_dir, level=1) as server:
        connector = Connector(
            socket_path=server.path,
            caller=CALLER,
            _host=make_host(make_channel=counting_channel),
        )
        conn = await connector.connect()
        try:
            assert conn.hello.compatible is True
            assert conn.hello.broker_version == PROTOCOL_VERSION
            assert conn.hello.level == 1
            assert conn.target == Target(server.path, Kind.USER)
            assert calls == [(server.path, EUID)]
        finally:
            conn.close()


async def test_a_reconnection_checks_the_account_again(socket_dir: str) -> None:
    calls: list[tuple[str, int]] = []

    def counting_channel(path: str, euid: int) -> CheckedChannel:
        calls.append((path, euid))
        return open_channel(path, euid)

    async with running_server(directory=socket_dir) as server:
        connector = Connector(
            socket_path=server.path,
            caller=CALLER,
            _host=make_host(make_channel=counting_channel),
        )
        conn = await connector.connect()
        await server.stop()
        await asyncio.wait_for(conn.lost_event.wait(), 5)
        conn.close()
        await server.restart()
        conn2 = await connector.connect()
        try:
            assert len(calls) == 2
            assert not conn2.lost_event.is_set()
        finally:
            conn2.close()


async def test_hello_is_bounded(socket_dir: str) -> None:
    gate = asyncio.Event()
    async with running_server(directory=socket_dir, gate=gate) as server:
        connector = Connector(
            socket_path=server.path,
            caller=CALLER,
            _host=make_host(),
            _hello_bound=0.05,
        )
        with pytest.raises(BrokerUnavailableError) as raised:
            await connector.connect()
        assert raised.value.phase is UnavailablePhase.UNAVAILABLE
        # A bound that expires raises a bare TimeoutError; the text still names
        # a cause rather than leaving "the Broker is unavailable: ; ...".
        assert raised.value.detail == _texts.unavailable("TimeoutError: timed out")
        gate.set()
        await asyncio.sleep(0)


async def test_a_cancelled_connect_propagates_the_cancellation(socket_dir: str) -> None:
    gate = asyncio.Event()
    async with running_server(directory=socket_dir, gate=gate) as server:
        connector = Connector(socket_path=server.path, caller=CALLER, _host=make_host())
        task = asyncio.ensure_future(connector.connect())
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert task.cancelled()
        gate.set()
        await asyncio.sleep(0)


async def test_a_bound_socket_that_refuses_is_no_broker(socket_dir: str) -> None:
    path = os.path.join(socket_dir, "bound.sock")
    bound = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    bound.bind(path)
    try:
        connector = Connector(socket_path=path, caller=CALLER, _host=make_host())
        with pytest.raises(BrokerUnavailableError) as raised:
            await connector.connect()
        assert raised.value.phase is UnavailablePhase.NO_BROKER
        assert raised.value.detail == _texts.NO_BROKER
        # The failure fixed the target, so lost() classifies it the same way.
        assert (await connector.lost()).detail == _texts.NO_BROKER
    finally:
        bound.close()


async def test_a_different_version_answered_is_a_mismatch_until_the_connection_ends(
    socket_dir: str,
) -> None:
    calls: list[str] = []

    def counting_channel(path: str, euid: int) -> CheckedChannel:
        calls.append(path)
        return open_channel(path, euid)

    async with running_server(directory=socket_dir, version=2) as server:
        connector = Connector(
            socket_path=server.path,
            caller=CALLER,
            _host=make_host(make_channel=counting_channel),
        )
        with pytest.raises(BrokerUnavailableError) as raised:
            await connector.connect()
        error = raised.value
        assert error.phase is UnavailablePhase.VERSION_MISMATCH
        assert error.detail == _texts.version_mismatch_detail(
            2, CALLER, PROTOCOL_VERSION
        )
        assert error.remedy == _texts.loop_remedy(Kind.USER, CALLER)

        with pytest.raises(BrokerUnavailableError) as again:
            await connector.connect()
        assert again.value is error
        assert len(calls) == 1

        await server.stop()
        await asyncio.wait_for(connector.wait_mismatch_end(), 5)
        server.service.version = 1
        await server.restart()
        conn = await connector.connect()
        try:
            assert len(calls) == 2
            assert conn.hello.compatible is True
        finally:
            conn.close()


async def test_a_version_mismatch_refusal_is_a_mismatch(socket_dir: str) -> None:
    async with running_server(
        directory=socket_dir, refusal="local protocol version 1 is not supported"
    ) as server:
        connector = Connector(socket_path=server.path, caller=CALLER, _host=make_host())
        with pytest.raises(BrokerUnavailableError) as raised:
            await connector.connect()
        assert raised.value.phase is UnavailablePhase.VERSION_MISMATCH
        assert raised.value.detail == _texts.version_mismatch_detail(
            0, CALLER, PROTOCOL_VERSION
        )
        await server.stop()
        await asyncio.wait_for(connector.wait_mismatch_end(), 5)


async def test_a_connection_closed_during_the_handshake_is_rejected(
    socket_dir: str,
) -> None:
    listener = ClosingListener(os.path.join(socket_dir, "broker.sock"))
    await listener.start()
    connector = Connector(socket_path=listener.path, caller=CALLER, _host=make_host())
    try:
        with pytest.raises(BrokerUnavailableError) as raised:
            await connector.connect()
        assert raised.value.phase is UnavailablePhase.REJECTED
        assert raised.value.detail == _texts.BROKER_REFUSED_CONNECTION
    finally:
        await listener.stop()


async def test_a_missing_socket_is_no_broker(socket_dir: str) -> None:
    connector = Connector(
        socket_path=os.path.join(socket_dir, "absent.sock"),
        caller=CALLER,
        _host=make_host(),
    )
    with pytest.raises(BrokerUnavailableError) as raised:
        await connector.connect()
    assert raised.value.phase is UnavailablePhase.NO_BROKER
    assert raised.value.detail == _texts.NO_BROKER


async def test_lost_before_selection_is_unavailable() -> None:
    connector = Connector(socket_path=None, caller=CALLER, _host=make_host())
    error = await connector.lost()
    assert error.phase is UnavailablePhase.UNAVAILABLE
    assert error.detail == _texts.unavailable(_texts.LOOP_LOST_TEXT)


async def test_wait_mismatch_end_without_a_mismatch_returns() -> None:
    connector = Connector(socket_path="/nonexistent", caller=CALLER, _host=make_host())
    await connector.wait_mismatch_end()


async def test_lost_accepts_a_socket_served_by_root_for_a_user_target() -> None:
    async def root_peer(path: str, kind: Kind, euid: int) -> ProbeInfo:
        return ProbeInfo(ProbeOutcome.WRONG_PEER, 0)

    connector = Connector(
        socket_path=None, caller=CALLER, _host=make_host(probe=root_peer)
    )
    connector._target = Target("/run/peers/broker.sock", Kind.USER)
    error = await connector.lost()
    assert error.phase is UnavailablePhase.UNAVAILABLE
    assert error.detail == _texts.unavailable(_texts.LOOP_LOST_TEXT)


async def test_selection_finding_nothing_is_no_broker() -> None:
    async def missing(path: str, kind: Kind, euid: int) -> ProbeInfo:
        return ProbeInfo(ProbeOutcome.MISSING)

    connector = Connector(
        socket_path=None, caller=CALLER, _host=make_host(probe=missing)
    )
    with pytest.raises(BrokerUnavailableError) as raised:
        await connector.connect()
    assert raised.value.phase is UnavailablePhase.NO_BROKER
    assert raised.value.detail == _texts.NO_BROKER


async def test_a_user_socket_answered_by_another_account_at_selection() -> None:
    async def wrong(path: str, kind: Kind, euid: int) -> ProbeInfo:
        return ProbeInfo(ProbeOutcome.WRONG_PEER, 2002)

    connector = Connector(
        socket_path=None,
        caller=CALLER,
        _host=make_host(euid=1001, probe=wrong),
    )
    with pytest.raises(BrokerUnavailableError) as raised:
        await connector.connect()
    assert raised.value.phase is UnavailablePhase.UNAVAILABLE
    assert raised.value.detail == _texts.mismatch_text(
        Kind.USER, "/tmp/peers-1001/broker.sock", 2002, 1001
    )


async def test_a_system_socket_answered_by_another_account_at_selection() -> None:
    async def wrong_system(path: str, kind: Kind, euid: int) -> ProbeInfo:
        if kind is Kind.SYSTEM:
            return ProbeInfo(ProbeOutcome.WRONG_PEER, 2002)
        return ProbeInfo(ProbeOutcome.MISSING)

    connector = Connector(
        socket_path=None,
        caller=CALLER,
        _host=make_host(euid=1001, probe=wrong_system),
    )
    with pytest.raises(BrokerUnavailableError) as raised:
        await connector.connect()
    assert raised.value.detail == _texts.selection_mismatch(
        Kind.SYSTEM, "/run/peers/broker.sock", 2002, 1001
    )


async def test_an_unexpected_selection_failure_is_unavailable() -> None:
    async def boom(path: str, kind: Kind, euid: int) -> ProbeInfo:
        raise RuntimeError("boom")

    connector = Connector(socket_path=None, caller=CALLER, _host=make_host(probe=boom))
    with pytest.raises(BrokerUnavailableError) as raised:
        await connector.connect()
    assert raised.value.detail == _texts.unavailable("boom")


def system_connector(path: str, probe: Probe, *, euid: int = EUID) -> Connector:
    connector = Connector(
        socket_path=path, caller=CALLER, _host=make_host(euid=euid, probe=probe)
    )
    connector._target = Target(path, Kind.SYSTEM)
    return connector


async def test_a_missing_system_socket_is_no_broker(socket_dir: str) -> None:
    async def missing(path: str, kind: Kind, euid: int) -> ProbeInfo:
        return ProbeInfo(ProbeOutcome.MISSING)

    connector = system_connector(
        os.path.join(socket_dir, "absent.sock"), missing, euid=1001
    )
    with pytest.raises(BrokerUnavailableError) as raised:
        await connector.connect()
    assert raised.value.phase is UnavailablePhase.NO_BROKER
    assert raised.value.detail == _texts.system_broker_unavailable(False)


async def test_a_denied_system_socket_is_unreachable(socket_dir: str) -> None:
    async def denied(path: str, kind: Kind, euid: int) -> ProbeInfo:
        return ProbeInfo(ProbeOutcome.DENIED)

    connector = system_connector(os.path.join(socket_dir, "absent.sock"), denied)
    with pytest.raises(BrokerUnavailableError) as raised:
        await connector.connect()
    assert raised.value.phase is UnavailablePhase.UNAVAILABLE
    assert raised.value.detail.startswith("cannot reach the system Broker at ")


async def test_an_answering_system_broker_that_fails_hello_is_unresponsive(
    socket_dir: str,
) -> None:
    async def ok(path: str, kind: Kind, euid: int) -> ProbeInfo:
        return ProbeInfo(ProbeOutcome.OK, 0)

    async with running_server(directory=socket_dir, error_message="boom") as server:
        connector = system_connector(server.path, ok)
        with pytest.raises(BrokerUnavailableError) as raised:
            await connector.connect()
        assert raised.value.phase is UnavailablePhase.UNAVAILABLE
        assert raised.value.detail.startswith(
            "the system Broker is running but is not answering: "
        )
        assert "boom" in raised.value.detail


async def test_an_answering_system_socket_answered_by_another_account(
    socket_dir: str,
) -> None:
    async def wrong(path: str, kind: Kind, euid: int) -> ProbeInfo:
        return ProbeInfo(ProbeOutcome.WRONG_PEER, 2002)

    connector = system_connector(os.path.join(socket_dir, "absent.sock"), wrong)
    with pytest.raises(BrokerUnavailableError) as raised:
        await connector.connect()
    assert raised.value.detail == _texts.mismatch_text(
        Kind.SYSTEM, os.path.join(socket_dir, "absent.sock"), 2002, EUID
    )


async def test_a_user_broker_that_fails_hello_is_unavailable(socket_dir: str) -> None:
    async with running_server(directory=socket_dir, error_message="boom") as server:
        connector = Connector(socket_path=server.path, caller=CALLER, _host=make_host())
        with pytest.raises(BrokerUnavailableError) as raised:
            await connector.connect()
        assert raised.value.phase is UnavailablePhase.UNAVAILABLE
        assert raised.value.detail.startswith("the Broker is unavailable: ")
        assert "boom" in raised.value.detail
