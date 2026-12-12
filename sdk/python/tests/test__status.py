"""Tests of the enums and their wire conversions."""

from peers._localpb import local_pb2
from peers._status import (
    Code,
    Direction,
    Outcome,
    Phase,
    Status,
    code_from_value,
    code_name,
    outcome_to_proto,
    reason_name,
    registration_status,
    relay_reason_name,
    report_status,
    status_from_proto,
)


def test_code_numbers_equal_the_error_code_enum() -> None:
    for member in Code:
        assert int(member) == int(getattr(local_pb2, f"ERROR_CODE_{member.name}"))


def test_code_names_and_unknown_numbers() -> None:
    assert code_name(Code.NOT_FOUND) == "not_found"
    assert code_name(Code.RELAY_FAILED) == "relay_failed"
    assert code_name(99) == "99"
    assert code_from_value(3) is Code.NOT_FOUND
    assert code_from_value(99) == 99


def test_status_names() -> None:
    assert Outcome.ACCEPTED.value == "accepted"
    assert Phase.REGISTERED.value == "registered"
    assert Status.WAITING.value == "waiting"
    assert Direction.INCOMING.value == "incoming"


def test_status_from_proto() -> None:
    assert status_from_proto(None) is Status.UNSET
    assert status_from_proto(0) is Status.UNKNOWN
    assert status_from_proto(1) is Status.IDLE
    assert status_from_proto(2) is Status.BUSY
    assert status_from_proto(3) is Status.WAITING
    assert status_from_proto(4) is Status.SHELL
    assert status_from_proto(9) is Status.UNKNOWN


def test_registration_and_report_status() -> None:
    assert registration_status(Status.UNSET) is None
    assert registration_status(Status.IDLE) == local_pb2.AGENT_STATUS_IDLE
    assert registration_status(Status.UNKNOWN) == local_pb2.AGENT_STATUS_UNSPECIFIED
    assert report_status(Status.UNSET) == local_pb2.AGENT_STATUS_UNSPECIFIED
    assert report_status(Status.BUSY) == local_pb2.AGENT_STATUS_BUSY


def test_outcome_to_proto() -> None:
    assert outcome_to_proto(Outcome.ACCEPTED) == local_pb2.DELIVERY_OUTCOME_ACCEPTED
    assert (
        outcome_to_proto(Outcome.NOT_ACCEPTED)
        == local_pb2.DELIVERY_OUTCOME_NOT_ACCEPTED
    )
    assert outcome_to_proto(Outcome.UNCERTAIN) == local_pb2.DELIVERY_OUTCOME_UNCERTAIN


def test_reason_names() -> None:
    assert reason_name(local_pb2.NOT_REGISTERED_REASON_UNSPECIFIED) == ""
    assert (
        reason_name(local_pb2.NOT_REGISTERED_REASON_BROKER_DEGRADED)
        == "broker_degraded"
    )
    assert reason_name(99) == "99"


def test_relay_reason_names() -> None:
    assert relay_reason_name(local_pb2.RELAY_FAILURE_REASON_UNSPECIFIED) == ""
    assert relay_reason_name(local_pb2.RELAY_FAILURE_REASON_NO_KEY) == "no_key"
    assert relay_reason_name(99) == "99"
