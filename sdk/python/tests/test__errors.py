"""Tests of the SDK's error classes and its own texts."""

from typing import cast

from grpclib.const import Status
from grpclib.exceptions import GRPCError

from peers._errors import (
    CLIENT_CLOSED_TEXT,
    DELIVERY_UNKNOWN_TEXT,
    EARLIER_SESSION_ID_TEXT,
    EMPTY_TOPIC_NAME_TEXT,
    LISTING_NOT_MADE_TEXT,
    LOADING_TOPICS_TEXT,
    MEMORY_WITHOUT_SESSION_TEXT,
    NAME_TEXT,
    NO_DEFAULT_TOPIC_TEXT,
    NOT_REGISTERED_TEXT,
    NOT_SESSION_BOUND_TEXT,
    OLDER_BROKER_TEXT,
    REMEMBERED_SESSION_ID_TEXT,
    REPORT_CLOSING_TEXT,
    REPORT_PANICKED_TEXT,
    REPORT_TIME_LIMIT_TEXT,
    REPORT_WAITED_TEXT,
    SAME_PROCESS_TEXT,
    SEND_NOT_MADE_TEXT,
    SESSION_FAILED_TEXT,
    SESSION_ID_TEXT,
    SESSION_PROCESS_TEXT,
    SESSION_WITH_TOPICS_TEXT,
    STABLE_ID_TEXT,
    BrokerError,
    DeliveryUnknownError,
    InvalidArgumentError,
    PeersError,
    VersionMismatchError,
    _cause_text,
    client_closed_error,
    delivery_unknown_error,
    earlier_session_id_error,
    loading_topics_error,
    map_broker_error,
    memory_without_session_error,
    no_default_topic_error,
    not_registered_error,
    not_session_bound_error,
    older_broker_error,
    remembered_session_id_error,
    same_process_error,
    session_failed_error,
    session_id_error,
    session_process_error,
    session_with_topics_error,
    stable_id_error,
)
from peers._localclient import BrokerUnavailableError, UnavailablePhase
from peers._localpb import local_pb2
from peers._status import Code

CODE_CLASSES = {
    Code.UNSPECIFIED: "UnspecifiedError",
    Code.INVALID_ARGUMENT: "InvalidArgumentError",
    Code.TOO_LARGE: "TooLargeError",
    Code.NOT_FOUND: "NotFoundError",
    Code.AMBIGUOUS: "AmbiguousError",
    Code.NOT_VISIBLE: "NotVisibleError",
    Code.PEER_UNREACHABLE: "PeerUnreachableError",
    Code.INBOX_UNWRITABLE: "InboxUnwritableError",
    Code.DELIVERY_UNKNOWN: "DeliveryUnknownError",
    Code.PAIRING_REJECTED: "PairingRejectedError",
    Code.PERMISSION_DENIED: "PermissionDeniedError",
    Code.NOT_REGISTERED: "NotRegisteredError",
    Code.VERSION_MISMATCH: "VersionMismatchError",
    Code.QUOTA_EXCEEDED: "QuotaExceededError",
    Code.INTERNAL: "InternalError",
    Code.BROKER_OFFLINE: "BrokerOfflineError",
    Code.BROKER_DEGRADED: "BrokerDegradedError",
    Code.RELAY_FAILED: "RelayFailedError",
    Code.CONNECTION_LOST: "ConnectionLostError",
    Code.REFUSED: "RefusedError",
    Code.BUSY: "BusyError",
}


def refusal(code: Code, message: str = "refused") -> GRPCError:
    detail = local_pb2.ErrorDetail(
        code=getattr(local_pb2, f"ERROR_CODE_{code.name}"), message=message
    )
    return GRPCError(Status.FAILED_PRECONDITION, message, [detail])


def test_each_code_maps_to_its_own_class() -> None:
    mapped = {code: map_broker_error(refusal(code)) for code in CODE_CLASSES}
    for code, error in mapped.items():
        assert type(error).__name__ == CODE_CLASSES[code]
        assert isinstance(error, BrokerError)
        for other_code, other in mapped.items():
            if other_code is code:
                continue
            assert not isinstance(error, type(other)), (
                f"{type(error).__name__} matched {type(other).__name__}"
            )


def test_an_unknown_code_keeps_its_number() -> None:
    detail = local_pb2.ErrorDetail(code=cast("local_pb2.ErrorCode", 99), message="odd")
    error = map_broker_error(GRPCError(Status.INTERNAL, "odd", [detail]))
    assert isinstance(error, BrokerError)
    assert error.code == 99
    assert str(error) == "99: odd"


def test_map_broker_error_returns_other_errors_unchanged() -> None:
    plain = RuntimeError("boom")
    assert map_broker_error(plain) is plain
    without_detail = GRPCError(Status.INTERNAL, "boom")
    assert map_broker_error(without_detail) is without_detail


def test_the_broker_error_text() -> None:
    error = InvalidArgumentError(code=Code.INVALID_ARGUMENT, message="bad")
    assert str(error) == "invalid_argument: bad"


def test_delivery_unknown_texts() -> None:
    answered = map_broker_error(refusal(Code.DELIVERY_UNKNOWN, "lost"))
    assert isinstance(answered, DeliveryUnknownError)
    assert answered.broker_answered is True
    assert str(answered) == "delivery_unknown: lost"

    self_made = delivery_unknown_error("the connection dropped")
    assert self_made.broker_answered is False
    assert str(self_made) == DELIVERY_UNKNOWN_TEXT.format(
        cause="the connection dropped"
    )
    assert not str(self_made).startswith("delivery_unknown:")


def test_version_mismatch_carries_the_connector_error() -> None:
    unavailable = BrokerUnavailableError(
        UnavailablePhase.VERSION_MISMATCH, "the detail", "the remedy"
    )
    error = VersionMismatchError(
        code=Code.VERSION_MISMATCH, message="ignored", unavailable=unavailable
    )
    assert error.unavailable is unavailable
    assert str(error) == str(unavailable) == "the detail. To fix it, the remedy"


def test_a_relay_failure_carries_its_reason() -> None:
    detail = local_pb2.ErrorDetail(
        code=local_pb2.ERROR_CODE_RELAY_FAILED,
        message="relay failed",
        relay_reason=local_pb2.RELAY_FAILURE_REASON_NO_KEY,
    )
    error = map_broker_error(GRPCError(Status.UNAVAILABLE, "relay failed", [detail]))
    assert isinstance(error, BrokerError)
    assert error.relay_reason == "no_key"


def test_an_unknown_relay_reason_is_rendered() -> None:
    detail = local_pb2.ErrorDetail(
        code=local_pb2.ERROR_CODE_RELAY_FAILED,
        message="relay failed",
        relay_reason=cast("local_pb2.RelayFailureReason", 99),
    )
    error = map_broker_error(GRPCError(Status.UNAVAILABLE, "relay failed", [detail]))
    assert isinstance(error, BrokerError)
    assert error.relay_reason == "99"


def test_peers_error_is_an_exception() -> None:
    error = PeersError("boom")
    assert isinstance(error, Exception)
    assert str(error) == "boom"


def test_broker_provenance_is_hexadecimal() -> None:
    detail = local_pb2.ErrorDetail(
        code=local_pb2.ERROR_CODE_NOT_FOUND,
        message="no",
        originating_broker_fingerprint=b"\xab\xcd",
    )
    error = map_broker_error(GRPCError(Status.NOT_FOUND, "no", [detail]))
    assert isinstance(error, BrokerError)
    assert error.broker == "abcd"


def test_the_helper_errors() -> None:
    assert isinstance(not_registered_error(), BrokerError)
    assert str(not_registered_error()) == f"not_registered: {NOT_REGISTERED_TEXT}"
    assert str(no_default_topic_error()) == (
        f"invalid_argument: {NO_DEFAULT_TOPIC_TEXT}"
    )
    assert str(stable_id_error()) == f"invalid_argument: {STABLE_ID_TEXT}"
    assert str(older_broker_error()) == f"version_mismatch: {OLDER_BROKER_TEXT}"
    assert str(client_closed_error()) == CLIENT_CLOSED_TEXT
    assert str(loading_topics_error(OSError("disk"))) == (
        "loading the agent's topics: disk"
    )


def test_a_bare_grpc_status_renders_as_a_stable_cause() -> None:
    assert _cause_text(GRPCError(Status.DEADLINE_EXCEEDED, None, None)) == (
        "Deadline exceeded"
    )
    assert _cause_text(GRPCError(Status.UNAVAILABLE)) == "unavailable"
    assert _cause_text(GRPCError(Status.INTERNAL, "boom")) == "boom"
    assert _cause_text(TimeoutError()) == "TimeoutError: timed out"


def test_the_design_texts() -> None:
    assert NAME_TEXT == "the name {rule}"
    assert STABLE_ID_TEXT == (
        "the stable identifier string must be 1 to 512 bytes of UTF-8 without control "
        "or format characters"
    )
    assert CLIENT_CLOSED_TEXT == "the client is closed"
    assert LOADING_TOPICS_TEXT == "loading the agent's topics: {cause}"
    assert NOT_REGISTERED_TEXT == "the agent is not registered with the Broker"
    assert NO_DEFAULT_TOPIC_TEXT == (
        "this agent has no default topic; pass a topic name"
    )
    assert EMPTY_TOPIC_NAME_TEXT == "the topic name must not be empty"
    assert SEND_NOT_MADE_TEXT == "the send was not made: {cause}"
    assert LISTING_NOT_MADE_TEXT == "the listing was not made: {cause}"
    assert DELIVERY_UNKNOWN_TEXT == (
        "the send ended without the Broker's answer, so the message may already have "
        "been delivered: {cause}"
    )
    assert OLDER_BROKER_TEXT == (
        "the running Broker is an older peers than this adapter; restart it with the "
        "installed peers"
    )
    assert REPORT_WAITED_TEXT == "waited past its time limit"
    assert REPORT_TIME_LIMIT_TEXT == "time limit reached"
    assert REPORT_PANICKED_TEXT == "handler panicked"
    assert REPORT_CLOSING_TEXT == "closing"


def test_the_session_texts() -> None:
    assert SESSION_WITH_TOPICS_TEXT == (
        "an agent registered with its session takes its topics from the Broker; "
        "give it no topics to join"
    )
    assert MEMORY_WITHOUT_SESSION_TEXT == (
        "an agent registered without its session takes no session memory"
    )
    assert SESSION_ID_TEXT == (
        "the session id must be 1 to 256 bytes of UTF-8 without control or "
        "format characters"
    )
    assert EARLIER_SESSION_ID_TEXT == (
        "the earlier session id must be 1 to 256 bytes of UTF-8 without control "
        "or format characters"
    )
    assert REMEMBERED_SESSION_ID_TEXT == (
        "the remembered session id must be 1 to 256 bytes of UTF-8 without "
        "control or format characters"
    )
    assert SESSION_PROCESS_TEXT == (
        "the session report must give a positive process id and start time"
    )
    assert SAME_PROCESS_TEXT == (
        "every registration of this agent must report the same process"
    )
    assert SESSION_FAILED_TEXT == "the session report could not be made: {cause}"
    assert NOT_SESSION_BOUND_TEXT == ("this agent was registered without its session")


def test_the_session_helper_errors() -> None:
    cases = [
        (session_with_topics_error(), SESSION_WITH_TOPICS_TEXT),
        (memory_without_session_error(), MEMORY_WITHOUT_SESSION_TEXT),
        (session_id_error(), SESSION_ID_TEXT),
        (earlier_session_id_error(), EARLIER_SESSION_ID_TEXT),
        (remembered_session_id_error(), REMEMBERED_SESSION_ID_TEXT),
        (session_process_error(), SESSION_PROCESS_TEXT),
        (same_process_error(), SAME_PROCESS_TEXT),
        (not_session_bound_error(), NOT_SESSION_BOUND_TEXT),
    ]
    for error, text in cases:
        assert isinstance(error, InvalidArgumentError)
        assert error.code is Code.INVALID_ARGUMENT
        assert error.message == text
        assert str(error) == f"invalid_argument: {text}"

    cause = OSError("disk")
    failed = session_failed_error(cause)
    assert isinstance(failed, InvalidArgumentError)
    assert failed.code is Code.INVALID_ARGUMENT
    assert failed.message == "the session report could not be made: disk"
    assert failed.__cause__ is cause
    assert session_failed_error(RuntimeError()).message == (
        "the session report could not be made: RuntimeError"
    )
    assert session_failed_error(TimeoutError()).message == (
        "the session report could not be made: TimeoutError"
    )
    assert session_failed_error(GRPCError(Status.UNAVAILABLE)).message == (
        "the session report could not be made: GRPCError"
    )
    assert session_failed_error(GRPCError(Status.INTERNAL, "boom")).message == (
        "the session report could not be made: boom"
    )
