"""The SDK's enums and their conversions to the local interface's values."""

from __future__ import annotations

from enum import IntEnum, StrEnum

from ._localpb import local_pb2


class Code(IntEnum):
    """A Broker error code, with the number of its ``localpb.ErrorCode``."""

    UNSPECIFIED = 0
    INVALID_ARGUMENT = 1
    TOO_LARGE = 2
    NOT_FOUND = 3
    AMBIGUOUS = 4
    NOT_VISIBLE = 5
    PEER_UNREACHABLE = 6
    INBOX_UNWRITABLE = 7
    DELIVERY_UNKNOWN = 8
    PAIRING_REJECTED = 9
    PERMISSION_DENIED = 11
    NOT_REGISTERED = 12
    VERSION_MISMATCH = 13
    QUOTA_EXCEEDED = 14
    INTERNAL = 15
    BROKER_OFFLINE = 18
    BROKER_DEGRADED = 19
    RELAY_FAILED = 20
    CONNECTION_LOST = 21
    REFUSED = 22
    BUSY = 23


def code_from_value(value: int) -> Code | int:
    """The code member for *value*, or the number when no member has it."""
    try:
        return Code(value)
    except ValueError:
        return int(value)


def code_name(code: Code | int) -> str:
    """The code's name, lowercase, or its decimal number when unknown."""
    if isinstance(code, Code):
        return code.name.lower()
    return str(code)


class Outcome(StrEnum):
    """What a handler decided about a delivery."""

    ACCEPTED = "accepted"
    NOT_ACCEPTED = "not_accepted"
    UNCERTAIN = "uncertain"


class Phase(StrEnum):
    """The phase of one agent."""

    CONNECTING = "connecting"
    WAITING = "waiting"
    REGISTERED = "registered"
    REFUSED = "refused"
    CLOSED = "closed"


class Status(StrEnum):
    """An agent's reported status; ``UNSET`` declares none."""

    UNSET = "unset"
    UNKNOWN = "unknown"
    IDLE = "idle"
    BUSY = "busy"
    WAITING = "waiting"
    SHELL = "shell"


class Direction(StrEnum):
    """Whether a record describes a delivery or a send."""

    INCOMING = "incoming"
    OUTGOING = "outgoing"


def status_from_proto(value: int | None) -> Status:
    """Convert a wire status; an absent value is UNSET and 0 is UNKNOWN."""
    if value is None:
        return Status.UNSET
    return {
        1: Status.IDLE,
        2: Status.BUSY,
        3: Status.WAITING,
        4: Status.SHELL,
    }.get(int(value), Status.UNKNOWN)


def registration_status(status: Status) -> int | None:
    """Convert a status stated at registration; UNSET states none."""
    if status is Status.UNSET:
        return None
    return report_status(status)


def report_status(status: Status) -> int:
    """Convert a status a program reports; UNSET reports AGENT_STATUS_UNSPECIFIED."""
    return {
        Status.IDLE: local_pb2.AGENT_STATUS_IDLE,
        Status.BUSY: local_pb2.AGENT_STATUS_BUSY,
        Status.WAITING: local_pb2.AGENT_STATUS_WAITING,
        Status.SHELL: local_pb2.AGENT_STATUS_SHELL,
    }.get(status, local_pb2.AGENT_STATUS_UNSPECIFIED)


def outcome_to_proto(outcome: Outcome) -> int:
    """Convert a handler's outcome to its wire value."""
    return {
        Outcome.ACCEPTED: local_pb2.DELIVERY_OUTCOME_ACCEPTED,
        Outcome.NOT_ACCEPTED: local_pb2.DELIVERY_OUTCOME_NOT_ACCEPTED,
        Outcome.UNCERTAIN: local_pb2.DELIVERY_OUTCOME_UNCERTAIN,
    }.get(outcome, local_pb2.DELIVERY_OUTCOME_UNCERTAIN)


def reason_name(value: int) -> str:
    """A not_registered reason as the local interface spells it after its prefix."""
    if value == local_pb2.NOT_REGISTERED_REASON_UNSPECIFIED:
        return ""
    try:
        name = str(local_pb2.NotRegisteredReason.Name(value))
    except ValueError:
        return str(value)
    return name.removeprefix("NOT_REGISTERED_REASON_").lower()


def relay_reason_name(value: int) -> str:
    """A relay failure reason as the local interface spells it after its prefix."""
    if value == local_pb2.RELAY_FAILURE_REASON_UNSPECIFIED:
        return ""
    try:
        name = str(local_pb2.RelayFailureReason.Name(value))
    except ValueError:
        return str(value)
    return name.removeprefix("RELAY_FAILURE_REASON_").lower()
