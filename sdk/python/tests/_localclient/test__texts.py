"""Tests of the texts the selection and connection produce."""

from peers._localclient import _texts
from peers._localclient._connection import Kind


def test_no_broker_text() -> None:
    assert _texts.NO_BROKER == (
        "no Broker is available for this account; if a system Broker is installed on this "
        "host, ask the administrator to start it. Otherwise start a user Broker with "
        "`peers-broker install`, or run `peers-broker run` in a terminal."
    )


def test_unavailable_text() -> None:
    assert _texts.unavailable("boom") == (
        "the Broker is unavailable: boom; retrying in the background."
    )


def test_system_broker_unavailable_texts() -> None:
    assert _texts.system_broker_unavailable(False) == (
        "the system Broker is unavailable; ask the administrator to start it"
    )
    assert _texts.system_broker_unavailable(True) == (
        "the system Broker is unavailable; start it with `peers-broker start`"
    )


def test_system_broker_unresponsive_text() -> None:
    assert _texts.system_broker_unresponsive("boom", "prog") == (
        "the system Broker is running but is not answering: boom; prog retries in the "
        "background, and if this persists, ask the administrator to check it."
    )


def test_system_broker_unreachable_text() -> None:
    assert _texts.system_broker_unreachable(
        "/run/peers/broker.sock", "boom", "prog"
    ) == (
        "cannot reach the system Broker at /run/peers/broker.sock: boom; prog retries in "
        "the background."
    )


def test_version_mismatch_details() -> None:
    assert _texts.version_mismatch_detail(2, "prog", 1) == (
        "the running Broker speaks local protocol version 2; prog speaks version 1"
    )
    assert _texts.version_mismatch_detail(0, "prog", 1) == (
        "the running Broker speaks a different local protocol version; prog speaks version 1"
    )


def test_loop_remedies() -> None:
    assert _texts.loop_remedy(Kind.USER, "prog") == (
        "restart the Broker of this account with the same peers version as prog, either with "
        "`peers-broker install` or by running `peers-broker run` in a terminal; prog reconnects "
        "by itself"
    )
    assert _texts.loop_remedy(Kind.SYSTEM, "prog") == (
        "ask the administrator to restart the Broker system service with the same peers "
        "version as prog; prog reconnects by itself"
    )


def test_mismatch_texts() -> None:
    assert _texts.mismatch_text(Kind.USER, "/tmp/s", 1002, 1001) == (
        "the user Broker socket /tmp/s is served by uid 1002, not this account (1001)"
    )
    assert _texts.mismatch_text(Kind.SYSTEM, "/run/peers/broker.sock", 1002, 1001) == (
        "the system Broker socket /run/peers/broker.sock is served by uid 1002, not root"
    )


def test_selection_mismatch_appends_the_no_broker_text_for_the_system_socket() -> None:
    user = _texts.selection_mismatch(Kind.USER, "/tmp/s", 1002, 1001)
    assert user == _texts.mismatch_text(Kind.USER, "/tmp/s", 1002, 1001)
    system = _texts.selection_mismatch(
        Kind.SYSTEM, "/run/peers/broker.sock", 1002, 1001
    )
    assert system == (
        _texts.mismatch_text(Kind.SYSTEM, "/run/peers/broker.sock", 1002, 1001)
        + "; "
        + _texts.NO_BROKER
    )


def test_the_remaining_constants() -> None:
    assert _texts.BROKER_REFUSED_CONNECTION == (
        "the Broker is running but refused this connection; this account or the whole host "
        "may have reached its connection limit, so retry shortly."
    )
    assert (
        _texts.LOOP_LOST_TEXT == "the connection to the Broker was lost; reconnecting"
    )
