"""Tests of the Broker selection rules through the host seams."""

import pytest

from peers._localclient._connection import Kind, ProbeInfo, ProbeOutcome, Target
from peers._localclient._selection import (
    NoBrokerError,
    NoPermissionError,
    PeerMismatchError,
    select_target,
)

from ._support import FakeHost, fake_stat

PREFERRED = "/tmp/peers-1001/broker.sock"
FALLBACK = "/run/user/1001/peers/broker.sock"
SYSTEM = "/run/peers/broker.sock"
EUID = 1001


def info(outcome: ProbeOutcome, uid: int | None = None) -> ProbeInfo:
    return ProbeInfo(outcome, uid)


async def test_one_usable_user_socket_wins() -> None:
    host = FakeHost(
        probes={
            (PREFERRED, Kind.USER): [info(ProbeOutcome.OK, EUID)],
            (FALLBACK, Kind.USER): [info(ProbeOutcome.MISSING)],
        }
    )
    assert await select_target(host) == Target(PREFERRED, Kind.USER)
    assert host.probes_made == [(PREFERRED, Kind.USER), (FALLBACK, Kind.USER)]


async def test_both_usable_with_one_lock_held_selects_that_socket() -> None:
    host = FakeHost(
        probes={
            (PREFERRED, Kind.USER): [info(ProbeOutcome.OK, EUID)],
            (FALLBACK, Kind.USER): [info(ProbeOutcome.OK, EUID)],
        },
        lock_held_dirs={"/run/user/1001/peers"},
    )
    assert await select_target(host) == Target(FALLBACK, Kind.USER)


async def test_both_usable_without_a_lock_selects_the_location_rule_socket() -> None:
    host = FakeHost(
        probes={
            (PREFERRED, Kind.USER): [info(ProbeOutcome.OK, EUID)],
            (FALLBACK, Kind.USER): [info(ProbeOutcome.OK, EUID)],
        }
    )
    assert await select_target(host) == Target(PREFERRED, Kind.USER)


async def test_a_wrong_account_beside_a_usable_socket_does_not_change_the_choice() -> (
    None
):
    host = FakeHost(
        probes={
            (PREFERRED, Kind.USER): [info(ProbeOutcome.OK, EUID)],
            (FALLBACK, Kind.USER): [info(ProbeOutcome.WRONG_PEER, 1002)],
        }
    )
    assert await select_target(host) == Target(PREFERRED, Kind.USER)


async def test_no_usable_socket_beside_a_wrong_account_is_a_mismatch() -> None:
    host = FakeHost(
        probes={
            (PREFERRED, Kind.USER): [info(ProbeOutcome.MISSING)],
            (FALLBACK, Kind.USER): [info(ProbeOutcome.WRONG_PEER, 1002)],
        }
    )
    with pytest.raises(PeerMismatchError) as raised:
        await select_target(host)
    assert raised.value.kind is Kind.USER
    assert raised.value.path == FALLBACK
    assert raised.value.uid == 1002


async def test_the_system_broker_is_used_when_no_user_broker_answers() -> None:
    host = FakeHost(
        probes={(SYSTEM, Kind.SYSTEM): [info(ProbeOutcome.OK, 0)]},
    )
    assert await select_target(host) == Target(SYSTEM, Kind.SYSTEM)


async def test_a_system_socket_answered_by_another_account_is_a_mismatch() -> None:
    host = FakeHost(
        probes={(SYSTEM, Kind.SYSTEM): [info(ProbeOutcome.WRONG_PEER, EUID)]},
    )
    with pytest.raises(PeerMismatchError) as raised:
        await select_target(host)
    assert raised.value.kind is Kind.SYSTEM


async def test_a_system_socket_this_account_may_not_use_is_a_permission_error() -> None:
    host = FakeHost(probes={(SYSTEM, Kind.SYSTEM): [info(ProbeOutcome.DENIED)]})
    with pytest.raises(NoPermissionError) as raised:
        await select_target(host)
    assert raised.value.path == SYSTEM
    assert isinstance(raised.value, NoBrokerError)


async def test_a_missing_system_socket_is_no_broker() -> None:
    host = FakeHost(probes={(SYSTEM, Kind.SYSTEM): [info(ProbeOutcome.MISSING)]})
    with pytest.raises(NoBrokerError):
        await select_target(host)


async def test_a_refused_system_socket_is_retried_with_the_documented_waits() -> None:
    host = FakeHost(
        probes={
            (SYSTEM, Kind.SYSTEM): [
                info(ProbeOutcome.REFUSED),
                info(ProbeOutcome.REFUSED),
                info(ProbeOutcome.OK, 0),
            ]
        }
    )
    assert await select_target(host) == Target(SYSTEM, Kind.SYSTEM)
    assert host.sleeps == [0.25, 0.5]


async def test_a_system_socket_refused_for_ten_seconds_is_no_broker() -> None:
    host = FakeHost(
        probes={
            (SYSTEM, Kind.SYSTEM): [info(ProbeOutcome.REFUSED)] * 7,
        }
    )
    with pytest.raises(NoBrokerError):
        await select_target(host)
    assert host.sleeps == [0.25, 0.5, 1.0, 2.0, 4.0, 2.25]


async def test_a_system_socket_that_answers_after_the_last_wait() -> None:
    host = FakeHost(
        probes={
            (SYSTEM, Kind.SYSTEM): [
                info(ProbeOutcome.REFUSED),
                info(ProbeOutcome.REFUSED),
                info(ProbeOutcome.REFUSED),
                info(ProbeOutcome.REFUSED),
                info(ProbeOutcome.REFUSED),
                info(ProbeOutcome.REFUSED),
                info(ProbeOutcome.OK, 0),
            ]
        }
    )
    assert await select_target(host) == Target(SYSTEM, Kind.SYSTEM)
    assert host.sleeps == [0.25, 0.5, 1.0, 2.0, 4.0, 2.25]


async def test_a_wrong_account_during_the_retries_ends_them_at_once() -> None:
    host = FakeHost(
        probes={
            (SYSTEM, Kind.SYSTEM): [
                info(ProbeOutcome.REFUSED),
                info(ProbeOutcome.WRONG_PEER, EUID),
            ]
        }
    )
    with pytest.raises(PeerMismatchError):
        await select_target(host)
    assert host.sleeps == [0.25]


async def test_root_selects_the_system_socket_as_its_user_socket() -> None:
    host = FakeHost(
        euid_value=0,
        probes={(SYSTEM, Kind.USER): [info(ProbeOutcome.OK, 0)]},
    )
    assert await select_target(host) == Target(SYSTEM, Kind.USER)
    assert host.probes_made == [(SYSTEM, Kind.USER)]


async def test_root_with_no_socket_has_no_broker() -> None:
    host = FakeHost(euid_value=0)
    with pytest.raises(NoBrokerError):
        await select_target(host)
    assert host.probes_made == [(SYSTEM, Kind.USER)]


async def test_an_occupied_preferred_directory_selects_the_fallback() -> None:
    host = FakeHost(
        files={
            "/tmp/peers-1001": fake_stat(uid=1002),
            "/run/user/1001": fake_stat(uid=EUID),
        },
        probes={(FALLBACK, Kind.USER): [info(ProbeOutcome.OK, EUID)]},
    )
    assert await select_target(host) == Target(FALLBACK, Kind.USER)
