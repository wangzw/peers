"""The SDK's error classes and the texts only the SDK produces."""

from __future__ import annotations

from typing import TYPE_CHECKING

from grpclib.const import Status
from grpclib.exceptions import GRPCError

from ._localpb import local_pb2
from ._status import (
    Code,
    code_from_value,
    code_name,
    relay_reason_name,
)

if TYPE_CHECKING:
    from ._localclient import BrokerUnavailableError

# The texts of design-sdk.md "Texts the SDK Produces", the only place they are
# spelled. A text ending in <cause> is completed with the language's rendering
# of the underlying error.
NAME_TEXT = "the name {rule}"
STABLE_ID_TEXT = (
    "the stable identifier string must be 1 to 512 bytes of UTF-8 without "
    "control or format characters"
)
CLIENT_CLOSED_TEXT = "the client is closed"
LOADING_TOPICS_TEXT = "loading the agent's topics: {cause}"
NOT_REGISTERED_TEXT = "the agent is not registered with the Broker"
NO_DEFAULT_TOPIC_TEXT = "this agent has no default topic; pass a topic name"
EMPTY_TOPIC_NAME_TEXT = "the topic name must not be empty"
SEND_NOT_MADE_TEXT = "the send was not made: {cause}"
LISTING_NOT_MADE_TEXT = "the listing was not made: {cause}"
DELIVERY_UNKNOWN_TEXT = (
    "the send ended without the Broker's answer, so the message may already have "
    "been delivered: {cause}"
)
OLDER_BROKER_TEXT = (
    "the running Broker is an older peers than this adapter; restart it with the "
    "installed peers"
)
SESSION_WITH_TOPICS_TEXT = (
    "an agent registered with its session takes its topics from the Broker; "
    "give it no topics to join"
)
MEMORY_WITHOUT_SESSION_TEXT = (
    "an agent registered without its session takes no session memory"
)
SESSION_ID_TEXT = (
    "the session id must be 1 to 256 bytes of UTF-8 without control or format "
    "characters"
)
EARLIER_SESSION_ID_TEXT = (
    "the earlier session id must be 1 to 256 bytes of UTF-8 without control or "
    "format characters"
)
REMEMBERED_SESSION_ID_TEXT = (
    "the remembered session id must be 1 to 256 bytes of UTF-8 without control "
    "or format characters"
)
SESSION_PROCESS_TEXT = (
    "the session report must give a positive process id and start time"
)
SAME_PROCESS_TEXT = "every registration of this agent must report the same process"
SESSION_FAILED_TEXT = "the session report could not be made: {cause}"
NOT_SESSION_BOUND_TEXT = "this agent was registered without its session"

# Delivery report details; they reach only the Broker's debug log.
REPORT_WAITED_TEXT = "waited past its time limit"
REPORT_TIME_LIMIT_TEXT = "time limit reached"
REPORT_PANICKED_TEXT = "handler panicked"
REPORT_CLOSING_TEXT = "closing"


def _cause_text(exc: BaseException) -> str:
    """A non-empty, stable rendering of a cause, for texts that name one.

    A gRPC error without a message renders as its status, not as grpclib's
    argument tuple: the same deadline failure arrives as TimeoutError on some
    versions and as a bare GRPCError on others.
    """
    if isinstance(exc, GRPCError):
        if exc.message:
            return str(exc.message)
        if exc.status is Status.DEADLINE_EXCEEDED:
            return "Deadline exceeded"
        return exc.status.name.lower()
    text = str(exc)
    if text:
        return text
    return f"{type(exc).__name__}: timed out"


def _session_cause_text(exc: BaseException) -> str:
    """A session callback failure's cause, naming the type when its message is empty."""
    if isinstance(exc, GRPCError):
        if exc.message:
            return str(exc.message)
        return type(exc).__name__
    text = str(exc)
    if text:
        return text
    return type(exc).__name__


class PeersError(Exception):
    """The base of every error the SDK raises on its own."""


class BrokerError(PeersError):
    """One Broker refusal, carrying the Broker's code, text and provenance."""

    def __init__(
        self,
        *,
        code: Code | int,
        reason: str = "",
        message: str = "",
        broker: str = "",
        relay_reason: str = "",
    ) -> None:
        self.code = code
        self.reason = reason
        self.message = message
        self.broker = broker
        self.relay_reason = relay_reason
        super().__init__()

    def __str__(self) -> str:
        return f"{code_name(self.code)}: {self.message}"


class UnspecifiedError(BrokerError):
    """A refusal of code unspecified."""


class InvalidArgumentError(BrokerError):
    """A refusal of code invalid_argument."""


class TooLargeError(BrokerError):
    """A refusal of code too_large."""


class NotFoundError(BrokerError):
    """A refusal of code not_found."""


class AmbiguousError(BrokerError):
    """A refusal of code ambiguous."""


class NotVisibleError(BrokerError):
    """A refusal of code not_visible."""


class PeerUnreachableError(BrokerError):
    """A refusal of code peer_unreachable."""


class InboxUnwritableError(BrokerError):
    """A refusal of code inbox_unwritable."""


class DeliveryUnknownError(BrokerError):
    """A send that ended without the Broker's answer, or the Broker's refusal."""

    def __init__(
        self,
        *,
        broker_answered: bool,
        code: Code | int,
        reason: str = "",
        message: str = "",
        broker: str = "",
        relay_reason: str = "",
    ) -> None:
        self.broker_answered = broker_answered
        super().__init__(
            code=code,
            reason=reason,
            message=message,
            broker=broker,
            relay_reason=relay_reason,
        )

    def __str__(self) -> str:
        if not self.broker_answered:
            return self.message
        return super().__str__()


class PairingRejectedError(BrokerError):
    """A refusal of code pairing_rejected."""


class PermissionDeniedError(BrokerError):
    """A refusal of code permission_denied."""


class NotRegisteredError(BrokerError):
    """A refusal of code not_registered."""


class VersionMismatchError(BrokerError):
    """An incompatible local protocol version, from the Broker or from Hello."""

    def __init__(
        self,
        *,
        unavailable: BrokerUnavailableError | None = None,
        code: Code | int,
        reason: str = "",
        message: str = "",
        broker: str = "",
        relay_reason: str = "",
    ) -> None:
        self.unavailable = unavailable
        super().__init__(
            code=code,
            reason=reason,
            message=message,
            broker=broker,
            relay_reason=relay_reason,
        )

    def __str__(self) -> str:
        if self.unavailable is not None:
            return str(self.unavailable)
        return super().__str__()


class QuotaExceededError(BrokerError):
    """A refusal of code quota_exceeded."""


class InternalError(BrokerError):
    """A refusal of code internal."""


class BrokerOfflineError(BrokerError):
    """A refusal of code broker_offline."""


class BrokerDegradedError(BrokerError):
    """A refusal of code broker_degraded."""


class RelayFailedError(BrokerError):
    """A refusal of code relay_failed."""


class ConnectionLostError(BrokerError):
    """A refusal of code connection_lost."""


class RefusedError(BrokerError):
    """A refusal of code refused."""


class BusyError(BrokerError):
    """A refusal of code busy."""


_CODE_CLASSES: dict[Code, type[BrokerError]] = {
    Code.UNSPECIFIED: UnspecifiedError,
    Code.INVALID_ARGUMENT: InvalidArgumentError,
    Code.TOO_LARGE: TooLargeError,
    Code.NOT_FOUND: NotFoundError,
    Code.AMBIGUOUS: AmbiguousError,
    Code.NOT_VISIBLE: NotVisibleError,
    Code.PEER_UNREACHABLE: PeerUnreachableError,
    Code.INBOX_UNWRITABLE: InboxUnwritableError,
    Code.DELIVERY_UNKNOWN: DeliveryUnknownError,
    Code.PAIRING_REJECTED: PairingRejectedError,
    Code.PERMISSION_DENIED: PermissionDeniedError,
    Code.NOT_REGISTERED: NotRegisteredError,
    Code.VERSION_MISMATCH: VersionMismatchError,
    Code.QUOTA_EXCEEDED: QuotaExceededError,
    Code.INTERNAL: InternalError,
    Code.BROKER_OFFLINE: BrokerOfflineError,
    Code.BROKER_DEGRADED: BrokerDegradedError,
    Code.RELAY_FAILED: RelayFailedError,
    Code.CONNECTION_LOST: ConnectionLostError,
    Code.REFUSED: RefusedError,
    Code.BUSY: BusyError,
}


def _detail_of(exc: BaseException) -> local_pb2.ErrorDetail | None:
    if not isinstance(exc, GRPCError) or exc.details is None:
        return None
    for detail in exc.details:
        if isinstance(detail, local_pb2.ErrorDetail):
            return detail
    return None


def map_broker_error(exc: BaseException) -> BaseException:
    """The BrokerError of *exc*'s ErrorDetail, or *exc* unchanged without one."""
    detail = _detail_of(exc)
    if detail is None:
        return exc
    code = code_from_value(int(detail.code))
    message = detail.message
    broker = detail.originating_broker_fingerprint.hex()
    relay_reason = (
        relay_reason_name(int(detail.relay_reason)) if code == Code.RELAY_FAILED else ""
    )
    if code == Code.DELIVERY_UNKNOWN:
        return DeliveryUnknownError(
            broker_answered=True, code=code, message=message, broker=broker
        )
    if code == Code.VERSION_MISMATCH:
        return VersionMismatchError(
            unavailable=None, code=code, message=message, broker=broker
        )
    if isinstance(code, Code):
        return _CODE_CLASSES[code](
            code=code, message=message, broker=broker, relay_reason=relay_reason
        )
    return BrokerError(
        code=code, message=message, broker=broker, relay_reason=relay_reason
    )


def not_registered_error() -> NotRegisteredError:
    """The local refusal every typed operation returns while not registered."""
    return NotRegisteredError(code=Code.NOT_REGISTERED, message=NOT_REGISTERED_TEXT)


def no_default_topic_error() -> InvalidArgumentError:
    """The local refusal of a topic call with an empty name."""
    return InvalidArgumentError(
        code=Code.INVALID_ARGUMENT, message=NO_DEFAULT_TOPIC_TEXT
    )


def empty_topic_name_error() -> InvalidArgumentError:
    """The local refusal of a topic send with an empty name."""
    return InvalidArgumentError(
        code=Code.INVALID_ARGUMENT, message=EMPTY_TOPIC_NAME_TEXT
    )


def stable_id_error() -> InvalidArgumentError:
    """The local refusal of a stable identifier outside its rule."""
    return InvalidArgumentError(code=Code.INVALID_ARGUMENT, message=STABLE_ID_TEXT)


def session_with_topics_error() -> InvalidArgumentError:
    """The local refusal of a session-bound agent given topics to join."""
    return InvalidArgumentError(
        code=Code.INVALID_ARGUMENT, message=SESSION_WITH_TOPICS_TEXT
    )


def memory_without_session_error() -> InvalidArgumentError:
    """The local refusal of session memory given without a session."""
    return InvalidArgumentError(
        code=Code.INVALID_ARGUMENT, message=MEMORY_WITHOUT_SESSION_TEXT
    )


def session_id_error() -> InvalidArgumentError:
    """The local refusal of a session id outside its rule."""
    return InvalidArgumentError(code=Code.INVALID_ARGUMENT, message=SESSION_ID_TEXT)


def earlier_session_id_error() -> InvalidArgumentError:
    """The local refusal of an earlier session id outside its rule."""
    return InvalidArgumentError(
        code=Code.INVALID_ARGUMENT, message=EARLIER_SESSION_ID_TEXT
    )


def remembered_session_id_error() -> InvalidArgumentError:
    """The local refusal of a remembered session id outside its rule."""
    return InvalidArgumentError(
        code=Code.INVALID_ARGUMENT, message=REMEMBERED_SESSION_ID_TEXT
    )


def session_process_error() -> InvalidArgumentError:
    """The local refusal of a report whose process id or start time is not positive."""
    return InvalidArgumentError(
        code=Code.INVALID_ARGUMENT, message=SESSION_PROCESS_TEXT
    )


def same_process_error() -> InvalidArgumentError:
    """The local refusal of a report naming another process than the agent's."""
    return InvalidArgumentError(code=Code.INVALID_ARGUMENT, message=SAME_PROCESS_TEXT)


def session_failed_error(cause: BaseException) -> InvalidArgumentError:
    """The local refusal of a session callback that failed to make a report."""
    error = InvalidArgumentError(
        code=Code.INVALID_ARGUMENT,
        message=SESSION_FAILED_TEXT.format(cause=_session_cause_text(cause)),
    )
    error.__cause__ = cause
    return error


def not_session_bound_error() -> InvalidArgumentError:
    """The local refusal of report_session on a plain agent."""
    return InvalidArgumentError(
        code=Code.INVALID_ARGUMENT, message=NOT_SESSION_BOUND_TEXT
    )


def older_broker_error() -> VersionMismatchError:
    """The refusal of a Broker that answers RegisterAgent as unimplemented."""
    return VersionMismatchError(
        code=Code.VERSION_MISMATCH, message=OLDER_BROKER_TEXT, unavailable=None
    )


def delivery_unknown_error(cause: str) -> DeliveryUnknownError:
    """A send the SDK produced itself and cannot know the fate of."""
    return DeliveryUnknownError(
        code=Code.DELIVERY_UNKNOWN,
        message=DELIVERY_UNKNOWN_TEXT.format(cause=cause),
        broker_answered=False,
    )


def client_closed_error() -> PeersError:
    """A registration attempted through a closed Client."""
    return PeersError(CLIENT_CLOSED_TEXT)


def loading_topics_error(cause: BaseException) -> PeersError:
    """A Store.load_topics failure at registration."""
    return PeersError(LOADING_TOPICS_TEXT.format(cause=cause))
