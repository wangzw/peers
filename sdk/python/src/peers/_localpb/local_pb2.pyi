import datetime

from google.protobuf import duration_pb2 as _duration_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ServiceLevel(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    SERVICE_LEVEL_UNSPECIFIED: _ClassVar[ServiceLevel]
    SERVICE_LEVEL_USER: _ClassVar[ServiceLevel]
    SERVICE_LEVEL_SYSTEM: _ClassVar[ServiceLevel]
    SERVICE_LEVEL_EMBEDDED: _ClassVar[ServiceLevel]

class DeliveryOutcome(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    DELIVERY_OUTCOME_UNSPECIFIED: _ClassVar[DeliveryOutcome]
    DELIVERY_OUTCOME_ACCEPTED: _ClassVar[DeliveryOutcome]
    DELIVERY_OUTCOME_NOT_ACCEPTED: _ClassVar[DeliveryOutcome]
    DELIVERY_OUTCOME_UNCERTAIN: _ClassVar[DeliveryOutcome]

class NotRegisteredReason(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    NOT_REGISTERED_REASON_UNSPECIFIED: _ClassVar[NotRegisteredReason]
    NOT_REGISTERED_REASON_SESSION_RECORD_NOT_FOUND: _ClassVar[NotRegisteredReason]
    NOT_REGISTERED_REASON_NAME_UNUSABLE: _ClassVar[NotRegisteredReason]
    NOT_REGISTERED_REASON_SOCKET_NOT_OWNED: _ClassVar[NotRegisteredReason]
    NOT_REGISTERED_REASON_SOCKET_PATH_MISSING: _ClassVar[NotRegisteredReason]
    NOT_REGISTERED_REASON_BROKER_DEGRADED: _ClassVar[NotRegisteredReason]
    NOT_REGISTERED_REASON_ACCOUNT_HELPER_FAILED: _ClassVar[NotRegisteredReason]

class AgentStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    AGENT_STATUS_UNSPECIFIED: _ClassVar[AgentStatus]
    AGENT_STATUS_IDLE: _ClassVar[AgentStatus]
    AGENT_STATUS_BUSY: _ClassVar[AgentStatus]
    AGENT_STATUS_WAITING: _ClassVar[AgentStatus]
    AGENT_STATUS_SHELL: _ClassVar[AgentStatus]

class RelayState(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RELAY_STATE_UNSPECIFIED: _ClassVar[RelayState]
    RELAY_STATE_REGISTERED: _ClassVar[RelayState]
    RELAY_STATE_REGISTERING: _ClassVar[RelayState]
    RELAY_STATE_REGISTRATION_FAILED: _ClassVar[RelayState]
    RELAY_STATE_REGISTRATION_OFF: _ClassVar[RelayState]

class LinkPath(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    LINK_PATH_UNSPECIFIED: _ClassVar[LinkPath]
    LINK_PATH_DIRECT: _ClassVar[LinkPath]
    LINK_PATH_RELAYED: _ClassVar[LinkPath]

class PeerReachability(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    PEER_REACHABILITY_UNSPECIFIED: _ClassVar[PeerReachability]
    PEER_REACHABILITY_CONNECTED: _ClassVar[PeerReachability]
    PEER_REACHABILITY_RECONNECTING: _ClassVar[PeerReachability]
    PEER_REACHABILITY_UNREACHABLE: _ClassVar[PeerReachability]

class BrokerStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    BROKER_STATUS_UNSPECIFIED: _ClassVar[BrokerStatus]
    BROKER_STATUS_CONNECTED: _ClassVar[BrokerStatus]
    BROKER_STATUS_CONNECTABLE: _ClassVar[BrokerStatus]
    BROKER_STATUS_NOT_DIRECTLY_REACHABLE: _ClassVar[BrokerStatus]

class PeerRole(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    PEER_ROLE_UNSPECIFIED: _ClassVar[PeerRole]
    PEER_ROLE_DIALER: _ClassVar[PeerRole]
    PEER_ROLE_ACCEPTOR: _ClassVar[PeerRole]

class LinkState(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    LINK_STATE_UNSPECIFIED: _ClassVar[LinkState]
    LINK_STATE_DIALING: _ClassVar[LinkState]
    LINK_STATE_WAITING: _ClassVar[LinkState]
    LINK_STATE_HANDSHAKING: _ClassVar[LinkState]
    LINK_STATE_ESTABLISHED: _ClassVar[LinkState]
    LINK_STATE_BACKOFF: _ClassVar[LinkState]
    LINK_STATE_REJECTED: _ClassVar[LinkState]
    LINK_STATE_STOPPED: _ClassVar[LinkState]

class ConnectLinkOutcome(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CONNECT_LINK_OUTCOME_UNSPECIFIED: _ClassVar[ConnectLinkOutcome]
    CONNECT_LINK_OUTCOME_ESTABLISHED: _ClassVar[ConnectLinkOutcome]
    CONNECT_LINK_OUTCOME_FAILED: _ClassVar[ConnectLinkOutcome]
    CONNECT_LINK_OUTCOME_NOT_ESTABLISHED: _ClassVar[ConnectLinkOutcome]

class DegradedLevel(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    DEGRADED_LEVEL_UNSPECIFIED: _ClassVar[DegradedLevel]
    DEGRADED_LEVEL_LOCAL_ONLY: _ClassVar[DegradedLevel]
    DEGRADED_LEVEL_DIAGNOSTICS_ONLY: _ClassVar[DegradedLevel]

class AuditEventKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    AUDIT_EVENT_KIND_UNSPECIFIED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_CONFIG_SET: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_CONFIG_FILE_CHANGED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_PAIRING_KEY_CREATED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_PAIRING_SUCCEEDED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_PAIRING_FAILED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_LINK_UP: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_LINK_DOWN: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_UNPAIRED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_CONNECTION_REJECTED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_REJECTED_BY_PEER: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_LOCAL_ALIAS_ASSIGNED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_CONFIG_REJECTED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_UPDATE_APPLIED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_UPDATE_FAILED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_ADDRESS_LIST_REFUSED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_CARD_INVALID: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_FILE_SEND_REFUSED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_FILE_WRITE_REFUSED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED: _ClassVar[AuditEventKind]
    AUDIT_EVENT_KIND_PEER_ADDED: _ClassVar[AuditEventKind]

class ErrorCode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ERROR_CODE_UNSPECIFIED: _ClassVar[ErrorCode]
    ERROR_CODE_INVALID_ARGUMENT: _ClassVar[ErrorCode]
    ERROR_CODE_TOO_LARGE: _ClassVar[ErrorCode]
    ERROR_CODE_NOT_FOUND: _ClassVar[ErrorCode]
    ERROR_CODE_AMBIGUOUS: _ClassVar[ErrorCode]
    ERROR_CODE_NOT_VISIBLE: _ClassVar[ErrorCode]
    ERROR_CODE_PEER_UNREACHABLE: _ClassVar[ErrorCode]
    ERROR_CODE_INBOX_UNWRITABLE: _ClassVar[ErrorCode]
    ERROR_CODE_DELIVERY_UNKNOWN: _ClassVar[ErrorCode]
    ERROR_CODE_PAIRING_REJECTED: _ClassVar[ErrorCode]
    ERROR_CODE_PERMISSION_DENIED: _ClassVar[ErrorCode]
    ERROR_CODE_NOT_REGISTERED: _ClassVar[ErrorCode]
    ERROR_CODE_VERSION_MISMATCH: _ClassVar[ErrorCode]
    ERROR_CODE_QUOTA_EXCEEDED: _ClassVar[ErrorCode]
    ERROR_CODE_INTERNAL: _ClassVar[ErrorCode]
    ERROR_CODE_BROKER_OFFLINE: _ClassVar[ErrorCode]
    ERROR_CODE_BROKER_DEGRADED: _ClassVar[ErrorCode]
    ERROR_CODE_RELAY_FAILED: _ClassVar[ErrorCode]
    ERROR_CODE_CONNECTION_LOST: _ClassVar[ErrorCode]
    ERROR_CODE_REFUSED: _ClassVar[ErrorCode]
    ERROR_CODE_BUSY: _ClassVar[ErrorCode]

class RelayFailureReason(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RELAY_FAILURE_REASON_UNSPECIFIED: _ClassVar[RelayFailureReason]
    RELAY_FAILURE_REASON_UNREACHABLE: _ClassVar[RelayFailureReason]
    RELAY_FAILURE_REASON_CERTIFICATE_UNVERIFIED: _ClassVar[RelayFailureReason]
    RELAY_FAILURE_REASON_KEY_REJECTED: _ClassVar[RelayFailureReason]
    RELAY_FAILURE_REASON_NO_KEY: _ClassVar[RelayFailureReason]
    RELAY_FAILURE_REASON_TARGET_NOT_REGISTERED: _ClassVar[RelayFailureReason]
    RELAY_FAILURE_REASON_WRONG_ENDPOINT: _ClassVar[RelayFailureReason]
    RELAY_FAILURE_REASON_USER_LIMIT: _ClassVar[RelayFailureReason]
    RELAY_FAILURE_REASON_CANNOT_JOIN: _ClassVar[RelayFailureReason]
    RELAY_FAILURE_REASON_RELAY_FULL: _ClassVar[RelayFailureReason]
    RELAY_FAILURE_REASON_QUOTA_EXHAUSTED: _ClassVar[RelayFailureReason]

class TransferPath(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    TRANSFER_PATH_UNSPECIFIED: _ClassVar[TransferPath]
    TRANSFER_PATH_DIRECT: _ClassVar[TransferPath]
    TRANSFER_PATH_RELAYED: _ClassVar[TransferPath]
    TRANSFER_PATH_LOCAL: _ClassVar[TransferPath]
SERVICE_LEVEL_UNSPECIFIED: ServiceLevel
SERVICE_LEVEL_USER: ServiceLevel
SERVICE_LEVEL_SYSTEM: ServiceLevel
SERVICE_LEVEL_EMBEDDED: ServiceLevel
DELIVERY_OUTCOME_UNSPECIFIED: DeliveryOutcome
DELIVERY_OUTCOME_ACCEPTED: DeliveryOutcome
DELIVERY_OUTCOME_NOT_ACCEPTED: DeliveryOutcome
DELIVERY_OUTCOME_UNCERTAIN: DeliveryOutcome
NOT_REGISTERED_REASON_UNSPECIFIED: NotRegisteredReason
NOT_REGISTERED_REASON_SESSION_RECORD_NOT_FOUND: NotRegisteredReason
NOT_REGISTERED_REASON_NAME_UNUSABLE: NotRegisteredReason
NOT_REGISTERED_REASON_SOCKET_NOT_OWNED: NotRegisteredReason
NOT_REGISTERED_REASON_SOCKET_PATH_MISSING: NotRegisteredReason
NOT_REGISTERED_REASON_BROKER_DEGRADED: NotRegisteredReason
NOT_REGISTERED_REASON_ACCOUNT_HELPER_FAILED: NotRegisteredReason
AGENT_STATUS_UNSPECIFIED: AgentStatus
AGENT_STATUS_IDLE: AgentStatus
AGENT_STATUS_BUSY: AgentStatus
AGENT_STATUS_WAITING: AgentStatus
AGENT_STATUS_SHELL: AgentStatus
RELAY_STATE_UNSPECIFIED: RelayState
RELAY_STATE_REGISTERED: RelayState
RELAY_STATE_REGISTERING: RelayState
RELAY_STATE_REGISTRATION_FAILED: RelayState
RELAY_STATE_REGISTRATION_OFF: RelayState
LINK_PATH_UNSPECIFIED: LinkPath
LINK_PATH_DIRECT: LinkPath
LINK_PATH_RELAYED: LinkPath
PEER_REACHABILITY_UNSPECIFIED: PeerReachability
PEER_REACHABILITY_CONNECTED: PeerReachability
PEER_REACHABILITY_RECONNECTING: PeerReachability
PEER_REACHABILITY_UNREACHABLE: PeerReachability
BROKER_STATUS_UNSPECIFIED: BrokerStatus
BROKER_STATUS_CONNECTED: BrokerStatus
BROKER_STATUS_CONNECTABLE: BrokerStatus
BROKER_STATUS_NOT_DIRECTLY_REACHABLE: BrokerStatus
PEER_ROLE_UNSPECIFIED: PeerRole
PEER_ROLE_DIALER: PeerRole
PEER_ROLE_ACCEPTOR: PeerRole
LINK_STATE_UNSPECIFIED: LinkState
LINK_STATE_DIALING: LinkState
LINK_STATE_WAITING: LinkState
LINK_STATE_HANDSHAKING: LinkState
LINK_STATE_ESTABLISHED: LinkState
LINK_STATE_BACKOFF: LinkState
LINK_STATE_REJECTED: LinkState
LINK_STATE_STOPPED: LinkState
CONNECT_LINK_OUTCOME_UNSPECIFIED: ConnectLinkOutcome
CONNECT_LINK_OUTCOME_ESTABLISHED: ConnectLinkOutcome
CONNECT_LINK_OUTCOME_FAILED: ConnectLinkOutcome
CONNECT_LINK_OUTCOME_NOT_ESTABLISHED: ConnectLinkOutcome
DEGRADED_LEVEL_UNSPECIFIED: DegradedLevel
DEGRADED_LEVEL_LOCAL_ONLY: DegradedLevel
DEGRADED_LEVEL_DIAGNOSTICS_ONLY: DegradedLevel
AUDIT_EVENT_KIND_UNSPECIFIED: AuditEventKind
AUDIT_EVENT_KIND_CONFIG_SET: AuditEventKind
AUDIT_EVENT_KIND_CONFIG_FILE_CHANGED: AuditEventKind
AUDIT_EVENT_KIND_PAIRING_KEY_CREATED: AuditEventKind
AUDIT_EVENT_KIND_PAIRING_SUCCEEDED: AuditEventKind
AUDIT_EVENT_KIND_PAIRING_FAILED: AuditEventKind
AUDIT_EVENT_KIND_LINK_UP: AuditEventKind
AUDIT_EVENT_KIND_LINK_DOWN: AuditEventKind
AUDIT_EVENT_KIND_UNPAIRED: AuditEventKind
AUDIT_EVENT_KIND_CONNECTION_REJECTED: AuditEventKind
AUDIT_EVENT_KIND_REJECTED_BY_PEER: AuditEventKind
AUDIT_EVENT_KIND_LOCAL_ALIAS_ASSIGNED: AuditEventKind
AUDIT_EVENT_KIND_CONFIG_REJECTED: AuditEventKind
AUDIT_EVENT_KIND_UPDATE_APPLIED: AuditEventKind
AUDIT_EVENT_KIND_UPDATE_FAILED: AuditEventKind
AUDIT_EVENT_KIND_ADDRESS_LIST_REFUSED: AuditEventKind
AUDIT_EVENT_KIND_CARD_INVALID: AuditEventKind
AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED: AuditEventKind
AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH: AuditEventKind
AUDIT_EVENT_KIND_FILE_SEND_REFUSED: AuditEventKind
AUDIT_EVENT_KIND_FILE_WRITE_REFUSED: AuditEventKind
AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED: AuditEventKind
AUDIT_EVENT_KIND_PEER_ADDED: AuditEventKind
ERROR_CODE_UNSPECIFIED: ErrorCode
ERROR_CODE_INVALID_ARGUMENT: ErrorCode
ERROR_CODE_TOO_LARGE: ErrorCode
ERROR_CODE_NOT_FOUND: ErrorCode
ERROR_CODE_AMBIGUOUS: ErrorCode
ERROR_CODE_NOT_VISIBLE: ErrorCode
ERROR_CODE_PEER_UNREACHABLE: ErrorCode
ERROR_CODE_INBOX_UNWRITABLE: ErrorCode
ERROR_CODE_DELIVERY_UNKNOWN: ErrorCode
ERROR_CODE_PAIRING_REJECTED: ErrorCode
ERROR_CODE_PERMISSION_DENIED: ErrorCode
ERROR_CODE_NOT_REGISTERED: ErrorCode
ERROR_CODE_VERSION_MISMATCH: ErrorCode
ERROR_CODE_QUOTA_EXCEEDED: ErrorCode
ERROR_CODE_INTERNAL: ErrorCode
ERROR_CODE_BROKER_OFFLINE: ErrorCode
ERROR_CODE_BROKER_DEGRADED: ErrorCode
ERROR_CODE_RELAY_FAILED: ErrorCode
ERROR_CODE_CONNECTION_LOST: ErrorCode
ERROR_CODE_REFUSED: ErrorCode
ERROR_CODE_BUSY: ErrorCode
RELAY_FAILURE_REASON_UNSPECIFIED: RelayFailureReason
RELAY_FAILURE_REASON_UNREACHABLE: RelayFailureReason
RELAY_FAILURE_REASON_CERTIFICATE_UNVERIFIED: RelayFailureReason
RELAY_FAILURE_REASON_KEY_REJECTED: RelayFailureReason
RELAY_FAILURE_REASON_NO_KEY: RelayFailureReason
RELAY_FAILURE_REASON_TARGET_NOT_REGISTERED: RelayFailureReason
RELAY_FAILURE_REASON_WRONG_ENDPOINT: RelayFailureReason
RELAY_FAILURE_REASON_USER_LIMIT: RelayFailureReason
RELAY_FAILURE_REASON_CANNOT_JOIN: RelayFailureReason
RELAY_FAILURE_REASON_RELAY_FULL: RelayFailureReason
RELAY_FAILURE_REASON_QUOTA_EXHAUSTED: RelayFailureReason
TRANSFER_PATH_UNSPECIFIED: TransferPath
TRANSFER_PATH_DIRECT: TransferPath
TRANSFER_PATH_RELAYED: TransferPath
TRANSFER_PATH_LOCAL: TransferPath

class HelloRequest(_message.Message):
    __slots__ = ("protocol_version",)
    PROTOCOL_VERSION_FIELD_NUMBER: _ClassVar[int]
    protocol_version: int
    def __init__(self, protocol_version: _Optional[int] = ...) -> None: ...

class HelloResponse(_message.Message):
    __slots__ = ("protocol_version", "level")
    PROTOCOL_VERSION_FIELD_NUMBER: _ClassVar[int]
    LEVEL_FIELD_NUMBER: _ClassVar[int]
    protocol_version: int
    level: ServiceLevel
    def __init__(self, protocol_version: _Optional[int] = ..., level: _Optional[_Union[ServiceLevel, str]] = ...) -> None: ...

class RegisterRequest(_message.Message):
    __slots__ = ("inbox_socket_path",)
    INBOX_SOCKET_PATH_FIELD_NUMBER: _ClassVar[int]
    inbox_socket_path: str
    def __init__(self, inbox_socket_path: _Optional[str] = ...) -> None: ...

class RegisterResponse(_message.Message):
    __slots__ = ("registration_complete", "not_registered", "agent_changed")
    REGISTRATION_COMPLETE_FIELD_NUMBER: _ClassVar[int]
    NOT_REGISTERED_FIELD_NUMBER: _ClassVar[int]
    AGENT_CHANGED_FIELD_NUMBER: _ClassVar[int]
    registration_complete: RegistrationComplete
    not_registered: RegistrationProblem
    agent_changed: AgentChangedEvent
    def __init__(self, registration_complete: _Optional[_Union[RegistrationComplete, _Mapping]] = ..., not_registered: _Optional[_Union[RegistrationProblem, _Mapping]] = ..., agent_changed: _Optional[_Union[AgentChangedEvent, _Mapping]] = ...) -> None: ...

class AgentUp(_message.Message):
    __slots__ = ("registration", "name_report", "status_report", "delivery_report", "session_report")
    REGISTRATION_FIELD_NUMBER: _ClassVar[int]
    NAME_REPORT_FIELD_NUMBER: _ClassVar[int]
    STATUS_REPORT_FIELD_NUMBER: _ClassVar[int]
    DELIVERY_REPORT_FIELD_NUMBER: _ClassVar[int]
    SESSION_REPORT_FIELD_NUMBER: _ClassVar[int]
    registration: Registration
    name_report: NameReport
    status_report: StatusReport
    delivery_report: DeliveryReport
    session_report: SessionReport
    def __init__(self, registration: _Optional[_Union[Registration, _Mapping]] = ..., name_report: _Optional[_Union[NameReport, _Mapping]] = ..., status_report: _Optional[_Union[StatusReport, _Mapping]] = ..., delivery_report: _Optional[_Union[DeliveryReport, _Mapping]] = ..., session_report: _Optional[_Union[SessionReport, _Mapping]] = ...) -> None: ...

class Registration(_message.Message):
    __slots__ = ("name", "stable_id", "inbox_socket_path", "status", "session")
    NAME_FIELD_NUMBER: _ClassVar[int]
    STABLE_ID_FIELD_NUMBER: _ClassVar[int]
    INBOX_SOCKET_PATH_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    SESSION_FIELD_NUMBER: _ClassVar[int]
    name: str
    stable_id: str
    inbox_socket_path: str
    status: AgentStatus
    session: SessionReport
    def __init__(self, name: _Optional[str] = ..., stable_id: _Optional[str] = ..., inbox_socket_path: _Optional[str] = ..., status: _Optional[_Union[AgentStatus, str]] = ..., session: _Optional[_Union[SessionReport, _Mapping]] = ...) -> None: ...

class NameReport(_message.Message):
    __slots__ = ("name",)
    NAME_FIELD_NUMBER: _ClassVar[int]
    name: str
    def __init__(self, name: _Optional[str] = ...) -> None: ...

class StatusReport(_message.Message):
    __slots__ = ("status",)
    STATUS_FIELD_NUMBER: _ClassVar[int]
    status: AgentStatus
    def __init__(self, status: _Optional[_Union[AgentStatus, str]] = ...) -> None: ...

class DeliveryReport(_message.Message):
    __slots__ = ("delivery_id", "outcome", "detail")
    DELIVERY_ID_FIELD_NUMBER: _ClassVar[int]
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    delivery_id: int
    outcome: DeliveryOutcome
    detail: str
    def __init__(self, delivery_id: _Optional[int] = ..., outcome: _Optional[_Union[DeliveryOutcome, str]] = ..., detail: _Optional[str] = ...) -> None: ...

class AgentDown(_message.Message):
    __slots__ = ("registration_complete", "not_registered", "agent_changed", "delivery", "session_value")
    REGISTRATION_COMPLETE_FIELD_NUMBER: _ClassVar[int]
    NOT_REGISTERED_FIELD_NUMBER: _ClassVar[int]
    AGENT_CHANGED_FIELD_NUMBER: _ClassVar[int]
    DELIVERY_FIELD_NUMBER: _ClassVar[int]
    SESSION_VALUE_FIELD_NUMBER: _ClassVar[int]
    registration_complete: RegistrationComplete
    not_registered: RegistrationProblem
    agent_changed: AgentChangedEvent
    delivery: Delivery
    session_value: SessionValue
    def __init__(self, registration_complete: _Optional[_Union[RegistrationComplete, _Mapping]] = ..., not_registered: _Optional[_Union[RegistrationProblem, _Mapping]] = ..., agent_changed: _Optional[_Union[AgentChangedEvent, _Mapping]] = ..., delivery: _Optional[_Union[Delivery, _Mapping]] = ..., session_value: _Optional[_Union[SessionValue, _Mapping]] = ...) -> None: ...

class Delivery(_message.Message):
    __slots__ = ("delivery_id", "message_id", "sender", "text", "time_limit_ms", "file", "sender_unique_address", "sender_allowed")
    DELIVERY_ID_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_ID_FIELD_NUMBER: _ClassVar[int]
    SENDER_FIELD_NUMBER: _ClassVar[int]
    TEXT_FIELD_NUMBER: _ClassVar[int]
    TIME_LIMIT_MS_FIELD_NUMBER: _ClassVar[int]
    FILE_FIELD_NUMBER: _ClassVar[int]
    SENDER_UNIQUE_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    SENDER_ALLOWED_FIELD_NUMBER: _ClassVar[int]
    delivery_id: int
    message_id: str
    sender: str
    text: str
    time_limit_ms: int
    file: FileMessage
    sender_unique_address: str
    sender_allowed: bool
    def __init__(self, delivery_id: _Optional[int] = ..., message_id: _Optional[str] = ..., sender: _Optional[str] = ..., text: _Optional[str] = ..., time_limit_ms: _Optional[int] = ..., file: _Optional[_Union[FileMessage, _Mapping]] = ..., sender_unique_address: _Optional[str] = ..., sender_allowed: _Optional[bool] = ...) -> None: ...

class RegistrationComplete(_message.Message):
    __slots__ = ("agent_id", "agent_address", "auto_join", "agent_unique_address", "agent_sender_field", "session_scan_interval")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    AUTO_JOIN_FIELD_NUMBER: _ClassVar[int]
    AGENT_UNIQUE_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    AGENT_SENDER_FIELD_FIELD_NUMBER: _ClassVar[int]
    SESSION_SCAN_INTERVAL_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    agent_address: str
    auto_join: bool
    agent_unique_address: str
    agent_sender_field: str
    session_scan_interval: _duration_pb2.Duration
    def __init__(self, agent_id: _Optional[str] = ..., agent_address: _Optional[str] = ..., auto_join: _Optional[bool] = ..., agent_unique_address: _Optional[str] = ..., agent_sender_field: _Optional[str] = ..., session_scan_interval: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class SessionReport(_message.Message):
    __slots__ = ("pid", "started_at_ms", "session_id", "continued_from", "default_topics", "memory")
    PID_FIELD_NUMBER: _ClassVar[int]
    STARTED_AT_MS_FIELD_NUMBER: _ClassVar[int]
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    CONTINUED_FROM_FIELD_NUMBER: _ClassVar[int]
    DEFAULT_TOPICS_FIELD_NUMBER: _ClassVar[int]
    MEMORY_FIELD_NUMBER: _ClassVar[int]
    pid: int
    started_at_ms: int
    session_id: str
    continued_from: str
    default_topics: _containers.RepeatedScalarFieldContainer[str]
    memory: SessionValue
    def __init__(self, pid: _Optional[int] = ..., started_at_ms: _Optional[int] = ..., session_id: _Optional[str] = ..., continued_from: _Optional[str] = ..., default_topics: _Optional[_Iterable[str]] = ..., memory: _Optional[_Union[SessionValue, _Mapping]] = ...) -> None: ...

class SessionValue(_message.Message):
    __slots__ = ("session_id", "name", "topics", "updated_at_ms")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    TOPICS_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_MS_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    name: str
    topics: _containers.RepeatedCompositeFieldContainer[SessionTopic]
    updated_at_ms: int
    def __init__(self, session_id: _Optional[str] = ..., name: _Optional[str] = ..., topics: _Optional[_Iterable[_Union[SessionTopic, _Mapping]]] = ..., updated_at_ms: _Optional[int] = ...) -> None: ...

class SessionTopic(_message.Message):
    __slots__ = ("name", "is_public", "description")
    NAME_FIELD_NUMBER: _ClassVar[int]
    IS_PUBLIC_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    name: str
    is_public: bool
    description: str
    def __init__(self, name: _Optional[str] = ..., is_public: _Optional[bool] = ..., description: _Optional[str] = ...) -> None: ...

class RegistrationProblem(_message.Message):
    __slots__ = ("reason", "detail")
    REASON_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    reason: NotRegisteredReason
    detail: str
    def __init__(self, reason: _Optional[_Union[NotRegisteredReason, str]] = ..., detail: _Optional[str] = ...) -> None: ...

class AgentChangedEvent(_message.Message):
    __slots__ = ("agent_id", "agent_address", "status", "previous_name", "agent_unique_address", "agent_sender_field")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    PREVIOUS_NAME_FIELD_NUMBER: _ClassVar[int]
    AGENT_UNIQUE_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    AGENT_SENDER_FIELD_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    agent_address: str
    status: AgentStatus
    previous_name: str
    agent_unique_address: str
    agent_sender_field: str
    def __init__(self, agent_id: _Optional[str] = ..., agent_address: _Optional[str] = ..., status: _Optional[_Union[AgentStatus, str]] = ..., previous_name: _Optional[str] = ..., agent_unique_address: _Optional[str] = ..., agent_sender_field: _Optional[str] = ...) -> None: ...

class ListAgentsRequest(_message.Message):
    __slots__ = ("agent_id", "topic", "broker", "name")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    TOPIC_FIELD_NUMBER: _ClassVar[int]
    BROKER_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    topic: str
    broker: str
    name: str
    def __init__(self, agent_id: _Optional[str] = ..., topic: _Optional[str] = ..., broker: _Optional[str] = ..., name: _Optional[str] = ...) -> None: ...

class ListAgentsResponse(_message.Message):
    __slots__ = ("self_address", "agents", "self_unique_address", "self_sender_field")
    SELF_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    AGENTS_FIELD_NUMBER: _ClassVar[int]
    SELF_UNIQUE_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    SELF_SENDER_FIELD_FIELD_NUMBER: _ClassVar[int]
    self_address: str
    agents: _containers.RepeatedCompositeFieldContainer[AgentEntry]
    self_unique_address: str
    self_sender_field: str
    def __init__(self, self_address: _Optional[str] = ..., agents: _Optional[_Iterable[_Union[AgentEntry, _Mapping]]] = ..., self_unique_address: _Optional[str] = ..., self_sender_field: _Optional[str] = ...) -> None: ...

class AgentEntry(_message.Message):
    __slots__ = ("address", "shared_topics", "status", "previous_name", "account", "unique_address")
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    SHARED_TOPICS_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    PREVIOUS_NAME_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_FIELD_NUMBER: _ClassVar[int]
    UNIQUE_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    address: str
    shared_topics: _containers.RepeatedScalarFieldContainer[str]
    status: AgentStatus
    previous_name: str
    account: str
    unique_address: str
    def __init__(self, address: _Optional[str] = ..., shared_topics: _Optional[_Iterable[str]] = ..., status: _Optional[_Union[AgentStatus, str]] = ..., previous_name: _Optional[str] = ..., account: _Optional[str] = ..., unique_address: _Optional[str] = ...) -> None: ...

class SendRequest(_message.Message):
    __slots__ = ("agent_id", "to_address", "message", "file", "message_id")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    TO_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    FILE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_ID_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    to_address: str
    message: str
    file: FileMessage
    message_id: str
    def __init__(self, agent_id: _Optional[str] = ..., to_address: _Optional[str] = ..., message: _Optional[str] = ..., file: _Optional[_Union[FileMessage, _Mapping]] = ..., message_id: _Optional[str] = ...) -> None: ...

class SendResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class JoinTopicRequest(_message.Message):
    __slots__ = ("agent_id", "name", "is_public", "description")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    IS_PUBLIC_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    name: str
    is_public: bool
    description: str
    def __init__(self, agent_id: _Optional[str] = ..., name: _Optional[str] = ..., is_public: _Optional[bool] = ..., description: _Optional[str] = ...) -> None: ...

class JoinTopicResponse(_message.Message):
    __slots__ = ("topics",)
    TOPICS_FIELD_NUMBER: _ClassVar[int]
    topics: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, topics: _Optional[_Iterable[str]] = ...) -> None: ...

class LeaveTopicRequest(_message.Message):
    __slots__ = ("agent_id", "name")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    name: str
    def __init__(self, agent_id: _Optional[str] = ..., name: _Optional[str] = ...) -> None: ...

class LeaveTopicResponse(_message.Message):
    __slots__ = ("topics",)
    TOPICS_FIELD_NUMBER: _ClassVar[int]
    topics: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, topics: _Optional[_Iterable[str]] = ...) -> None: ...

class ListTopicsRequest(_message.Message):
    __slots__ = ("agent_id",)
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    def __init__(self, agent_id: _Optional[str] = ...) -> None: ...

class ListTopicsResponse(_message.Message):
    __slots__ = ("joined_topics", "public_topics")
    JOINED_TOPICS_FIELD_NUMBER: _ClassVar[int]
    PUBLIC_TOPICS_FIELD_NUMBER: _ClassVar[int]
    joined_topics: _containers.RepeatedScalarFieldContainer[str]
    public_topics: _containers.RepeatedCompositeFieldContainer[PublicTopic]
    def __init__(self, joined_topics: _Optional[_Iterable[str]] = ..., public_topics: _Optional[_Iterable[_Union[PublicTopic, _Mapping]]] = ...) -> None: ...

class PublicTopic(_message.Message):
    __slots__ = ("name", "description", "publisher_fingerprint", "publisher_alias", "declarers")
    NAME_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    PUBLISHER_FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    PUBLISHER_ALIAS_FIELD_NUMBER: _ClassVar[int]
    DECLARERS_FIELD_NUMBER: _ClassVar[int]
    name: str
    description: str
    publisher_fingerprint: str
    publisher_alias: str
    declarers: int
    def __init__(self, name: _Optional[str] = ..., description: _Optional[str] = ..., publisher_fingerprint: _Optional[str] = ..., publisher_alias: _Optional[str] = ..., declarers: _Optional[int] = ...) -> None: ...

class ListBrokersRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class ListBrokersResponse(_message.Message):
    __slots__ = ("brokers", "local", "relays")
    BROKERS_FIELD_NUMBER: _ClassVar[int]
    LOCAL_FIELD_NUMBER: _ClassVar[int]
    RELAYS_FIELD_NUMBER: _ClassVar[int]
    brokers: _containers.RepeatedCompositeFieldContainer[BrokerInfo]
    local: LocalBrokerState
    relays: _containers.RepeatedCompositeFieldContainer[RelayInfo]
    def __init__(self, brokers: _Optional[_Iterable[_Union[BrokerInfo, _Mapping]]] = ..., local: _Optional[_Union[LocalBrokerState, _Mapping]] = ..., relays: _Optional[_Iterable[_Union[RelayInfo, _Mapping]]] = ...) -> None: ...

class LocalBrokerState(_message.Message):
    __slots__ = ("offline", "degraded")
    OFFLINE_FIELD_NUMBER: _ClassVar[int]
    DEGRADED_FIELD_NUMBER: _ClassVar[int]
    offline: bool
    degraded: DegradedState
    def __init__(self, offline: _Optional[bool] = ..., degraded: _Optional[_Union[DegradedState, _Mapping]] = ...) -> None: ...

class BrokerInfo(_message.Message):
    __slots__ = ("alias", "fingerprint", "advertised_addresses", "is_peer", "status", "role", "status_detail", "link_state", "link_path", "relay_address", "reachability", "reachability_since", "ephemeral")
    ALIAS_FIELD_NUMBER: _ClassVar[int]
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    ADVERTISED_ADDRESSES_FIELD_NUMBER: _ClassVar[int]
    IS_PEER_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    ROLE_FIELD_NUMBER: _ClassVar[int]
    STATUS_DETAIL_FIELD_NUMBER: _ClassVar[int]
    LINK_STATE_FIELD_NUMBER: _ClassVar[int]
    LINK_PATH_FIELD_NUMBER: _ClassVar[int]
    RELAY_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    REACHABILITY_FIELD_NUMBER: _ClassVar[int]
    REACHABILITY_SINCE_FIELD_NUMBER: _ClassVar[int]
    EPHEMERAL_FIELD_NUMBER: _ClassVar[int]
    alias: str
    fingerprint: bytes
    advertised_addresses: _containers.RepeatedCompositeFieldContainer[AdvertisedAddress]
    is_peer: bool
    status: BrokerStatus
    role: PeerRole
    status_detail: str
    link_state: LinkState
    link_path: LinkPath
    relay_address: str
    reachability: PeerReachability
    reachability_since: _timestamp_pb2.Timestamp
    ephemeral: bool
    def __init__(self, alias: _Optional[str] = ..., fingerprint: _Optional[bytes] = ..., advertised_addresses: _Optional[_Iterable[_Union[AdvertisedAddress, _Mapping]]] = ..., is_peer: _Optional[bool] = ..., status: _Optional[_Union[BrokerStatus, str]] = ..., role: _Optional[_Union[PeerRole, str]] = ..., status_detail: _Optional[str] = ..., link_state: _Optional[_Union[LinkState, str]] = ..., link_path: _Optional[_Union[LinkPath, str]] = ..., relay_address: _Optional[str] = ..., reachability: _Optional[_Union[PeerReachability, str]] = ..., reachability_since: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., ephemeral: _Optional[bool] = ...) -> None: ...

class RelayInfo(_message.Message):
    __slots__ = ("name", "address", "state", "detail", "waiting_until", "relay_asked_until", "dial_waiting_until", "notice", "relay_user", "stopped", "proxy")
    NAME_FIELD_NUMBER: _ClassVar[int]
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    WAITING_UNTIL_FIELD_NUMBER: _ClassVar[int]
    RELAY_ASKED_UNTIL_FIELD_NUMBER: _ClassVar[int]
    DIAL_WAITING_UNTIL_FIELD_NUMBER: _ClassVar[int]
    NOTICE_FIELD_NUMBER: _ClassVar[int]
    RELAY_USER_FIELD_NUMBER: _ClassVar[int]
    STOPPED_FIELD_NUMBER: _ClassVar[int]
    PROXY_FIELD_NUMBER: _ClassVar[int]
    name: str
    address: str
    state: RelayState
    detail: str
    waiting_until: _timestamp_pb2.Timestamp
    relay_asked_until: _timestamp_pb2.Timestamp
    dial_waiting_until: _timestamp_pb2.Timestamp
    notice: str
    relay_user: RelayUser
    stopped: bool
    proxy: str
    def __init__(self, name: _Optional[str] = ..., address: _Optional[str] = ..., state: _Optional[_Union[RelayState, str]] = ..., detail: _Optional[str] = ..., waiting_until: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., relay_asked_until: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., dial_waiting_until: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., notice: _Optional[str] = ..., relay_user: _Optional[_Union[RelayUser, _Mapping]] = ..., stopped: _Optional[bool] = ..., proxy: _Optional[str] = ...) -> None: ...

class RelayUser(_message.Message):
    __slots__ = ("name", "key_id", "limits", "usage", "as_of")
    NAME_FIELD_NUMBER: _ClassVar[int]
    KEY_ID_FIELD_NUMBER: _ClassVar[int]
    LIMITS_FIELD_NUMBER: _ClassVar[int]
    USAGE_FIELD_NUMBER: _ClassVar[int]
    AS_OF_FIELD_NUMBER: _ClassVar[int]
    name: str
    key_id: str
    limits: RelayLimits
    usage: RelayUsage
    as_of: _timestamp_pb2.Timestamp
    def __init__(self, name: _Optional[str] = ..., key_id: _Optional[str] = ..., limits: _Optional[_Union[RelayLimits, _Mapping]] = ..., usage: _Optional[_Union[RelayUsage, _Mapping]] = ..., as_of: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class RelayLimits(_message.Message):
    __slots__ = ("registrations", "relayed_connections", "control_connections", "attempts_per_minute", "dials_per_target_per_minute", "bandwidth", "quota", "quota_period")
    REGISTRATIONS_FIELD_NUMBER: _ClassVar[int]
    RELAYED_CONNECTIONS_FIELD_NUMBER: _ClassVar[int]
    CONTROL_CONNECTIONS_FIELD_NUMBER: _ClassVar[int]
    ATTEMPTS_PER_MINUTE_FIELD_NUMBER: _ClassVar[int]
    DIALS_PER_TARGET_PER_MINUTE_FIELD_NUMBER: _ClassVar[int]
    BANDWIDTH_FIELD_NUMBER: _ClassVar[int]
    QUOTA_FIELD_NUMBER: _ClassVar[int]
    QUOTA_PERIOD_FIELD_NUMBER: _ClassVar[int]
    registrations: int
    relayed_connections: int
    control_connections: int
    attempts_per_minute: int
    dials_per_target_per_minute: int
    bandwidth: int
    quota: int
    quota_period: str
    def __init__(self, registrations: _Optional[int] = ..., relayed_connections: _Optional[int] = ..., control_connections: _Optional[int] = ..., attempts_per_minute: _Optional[int] = ..., dials_per_target_per_minute: _Optional[int] = ..., bandwidth: _Optional[int] = ..., quota: _Optional[int] = ..., quota_period: _Optional[str] = ...) -> None: ...

class RelayUsage(_message.Message):
    __slots__ = ("registrations", "relayed_connections", "control_connections", "bytes_sent", "quota_used", "quota_resets_at")
    REGISTRATIONS_FIELD_NUMBER: _ClassVar[int]
    RELAYED_CONNECTIONS_FIELD_NUMBER: _ClassVar[int]
    CONTROL_CONNECTIONS_FIELD_NUMBER: _ClassVar[int]
    BYTES_SENT_FIELD_NUMBER: _ClassVar[int]
    QUOTA_USED_FIELD_NUMBER: _ClassVar[int]
    QUOTA_RESETS_AT_FIELD_NUMBER: _ClassVar[int]
    registrations: int
    relayed_connections: int
    control_connections: int
    bytes_sent: int
    quota_used: int
    quota_resets_at: _timestamp_pb2.Timestamp
    def __init__(self, registrations: _Optional[int] = ..., relayed_connections: _Optional[int] = ..., control_connections: _Optional[int] = ..., bytes_sent: _Optional[int] = ..., quota_used: _Optional[int] = ..., quota_resets_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class ConnectRequest(_message.Message):
    __slots__ = ("address", "key", "agent_id")
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    address: str
    key: str
    agent_id: str
    def __init__(self, address: _Optional[str] = ..., key: _Optional[str] = ..., agent_id: _Optional[str] = ...) -> None: ...

class ConnectResponse(_message.Message):
    __slots__ = ("alias", "fingerprint", "shown_host", "link_outcome", "link_path", "relay_address", "status_detail")
    ALIAS_FIELD_NUMBER: _ClassVar[int]
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    SHOWN_HOST_FIELD_NUMBER: _ClassVar[int]
    LINK_OUTCOME_FIELD_NUMBER: _ClassVar[int]
    LINK_PATH_FIELD_NUMBER: _ClassVar[int]
    RELAY_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    STATUS_DETAIL_FIELD_NUMBER: _ClassVar[int]
    alias: str
    fingerprint: bytes
    shown_host: str
    link_outcome: ConnectLinkOutcome
    link_path: LinkPath
    relay_address: str
    status_detail: str
    def __init__(self, alias: _Optional[str] = ..., fingerprint: _Optional[bytes] = ..., shown_host: _Optional[str] = ..., link_outcome: _Optional[_Union[ConnectLinkOutcome, str]] = ..., link_path: _Optional[_Union[LinkPath, str]] = ..., relay_address: _Optional[str] = ..., status_detail: _Optional[str] = ...) -> None: ...

class RedialRequest(_message.Message):
    __slots__ = ("broker", "agent_id")
    BROKER_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    broker: str
    agent_id: str
    def __init__(self, broker: _Optional[str] = ..., agent_id: _Optional[str] = ...) -> None: ...

class RedialResponse(_message.Message):
    __slots__ = ("alias", "fingerprint", "link_outcome", "link_path", "relay_address", "status_detail", "role")
    ALIAS_FIELD_NUMBER: _ClassVar[int]
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    LINK_OUTCOME_FIELD_NUMBER: _ClassVar[int]
    LINK_PATH_FIELD_NUMBER: _ClassVar[int]
    RELAY_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    STATUS_DETAIL_FIELD_NUMBER: _ClassVar[int]
    ROLE_FIELD_NUMBER: _ClassVar[int]
    alias: str
    fingerprint: bytes
    link_outcome: ConnectLinkOutcome
    link_path: LinkPath
    relay_address: str
    status_detail: str
    role: PeerRole
    def __init__(self, alias: _Optional[str] = ..., fingerprint: _Optional[bytes] = ..., link_outcome: _Optional[_Union[ConnectLinkOutcome, str]] = ..., link_path: _Optional[_Union[LinkPath, str]] = ..., relay_address: _Optional[str] = ..., status_detail: _Optional[str] = ..., role: _Optional[_Union[PeerRole, str]] = ...) -> None: ...

class DisconnectRequest(_message.Message):
    __slots__ = ("broker", "agent_id")
    BROKER_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    broker: str
    agent_id: str
    def __init__(self, broker: _Optional[str] = ..., agent_id: _Optional[str] = ...) -> None: ...

class DisconnectResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class CreatePairingKeyRequest(_message.Message):
    __slots__ = ("agent_id", "lifetime")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    LIFETIME_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    lifetime: _duration_pb2.Duration
    def __init__(self, agent_id: _Optional[str] = ..., lifetime: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class CreatePairingKeyResponse(_message.Message):
    __slots__ = ("key", "expires_at", "shown_addresses", "lifetime")
    KEY_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    SHOWN_ADDRESSES_FIELD_NUMBER: _ClassVar[int]
    LIFETIME_FIELD_NUMBER: _ClassVar[int]
    key: str
    expires_at: _timestamp_pb2.Timestamp
    shown_addresses: _containers.RepeatedScalarFieldContainer[str]
    lifetime: _duration_pb2.Duration
    def __init__(self, key: _Optional[str] = ..., expires_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., shown_addresses: _Optional[_Iterable[str]] = ..., lifetime: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class ExportCardRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class ExportCardResponse(_message.Message):
    __slots__ = ("card", "fingerprint", "alias", "addresses")
    CARD_FIELD_NUMBER: _ClassVar[int]
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    ALIAS_FIELD_NUMBER: _ClassVar[int]
    ADDRESSES_FIELD_NUMBER: _ClassVar[int]
    card: str
    fingerprint: str
    alias: str
    addresses: _containers.RepeatedCompositeFieldContainer[AdvertisedAddress]
    def __init__(self, card: _Optional[str] = ..., fingerprint: _Optional[str] = ..., alias: _Optional[str] = ..., addresses: _Optional[_Iterable[_Union[AdvertisedAddress, _Mapping]]] = ...) -> None: ...

class AddPeerRequest(_message.Message):
    __slots__ = ("card", "role", "agent_id")
    CARD_FIELD_NUMBER: _ClassVar[int]
    ROLE_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    card: str
    role: PeerRole
    agent_id: str
    def __init__(self, card: _Optional[str] = ..., role: _Optional[_Union[PeerRole, str]] = ..., agent_id: _Optional[str] = ...) -> None: ...

class AddPeerResponse(_message.Message):
    __slots__ = ("fingerprint", "alias", "role", "replaced", "usable", "relays_without_entry")
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    ALIAS_FIELD_NUMBER: _ClassVar[int]
    ROLE_FIELD_NUMBER: _ClassVar[int]
    REPLACED_FIELD_NUMBER: _ClassVar[int]
    USABLE_FIELD_NUMBER: _ClassVar[int]
    RELAYS_WITHOUT_ENTRY_FIELD_NUMBER: _ClassVar[int]
    fingerprint: str
    alias: str
    role: PeerRole
    replaced: bool
    usable: bool
    relays_without_entry: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, fingerprint: _Optional[str] = ..., alias: _Optional[str] = ..., role: _Optional[_Union[PeerRole, str]] = ..., replaced: _Optional[bool] = ..., usable: _Optional[bool] = ..., relays_without_entry: _Optional[_Iterable[str]] = ...) -> None: ...

class GetConfigRequest(_message.Message):
    __slots__ = ("key",)
    KEY_FIELD_NUMBER: _ClassVar[int]
    key: str
    def __init__(self, key: _Optional[str] = ...) -> None: ...

class GetConfigResponse(_message.Message):
    __slots__ = ("entries",)
    ENTRIES_FIELD_NUMBER: _ClassVar[int]
    entries: _containers.RepeatedCompositeFieldContainer[ConfigEntry]
    def __init__(self, entries: _Optional[_Iterable[_Union[ConfigEntry, _Mapping]]] = ...) -> None: ...

class ConfigEntry(_message.Message):
    __slots__ = ("key", "value")
    KEY_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    key: str
    value: ConfigValue
    def __init__(self, key: _Optional[str] = ..., value: _Optional[_Union[ConfigValue, _Mapping]] = ...) -> None: ...

class ConfigValue(_message.Message):
    __slots__ = ("string_value", "bool_value", "int_value", "duration_value", "string_list_value", "secret_is_set")
    STRING_VALUE_FIELD_NUMBER: _ClassVar[int]
    BOOL_VALUE_FIELD_NUMBER: _ClassVar[int]
    INT_VALUE_FIELD_NUMBER: _ClassVar[int]
    DURATION_VALUE_FIELD_NUMBER: _ClassVar[int]
    STRING_LIST_VALUE_FIELD_NUMBER: _ClassVar[int]
    SECRET_IS_SET_FIELD_NUMBER: _ClassVar[int]
    string_value: str
    bool_value: bool
    int_value: int
    duration_value: _duration_pb2.Duration
    string_list_value: StringList
    secret_is_set: bool
    def __init__(self, string_value: _Optional[str] = ..., bool_value: _Optional[bool] = ..., int_value: _Optional[int] = ..., duration_value: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., string_list_value: _Optional[_Union[StringList, _Mapping]] = ..., secret_is_set: _Optional[bool] = ...) -> None: ...

class StringList(_message.Message):
    __slots__ = ("values",)
    VALUES_FIELD_NUMBER: _ClassVar[int]
    values: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, values: _Optional[_Iterable[str]] = ...) -> None: ...

class SetConfigRequest(_message.Message):
    __slots__ = ("key", "value", "agent_id")
    KEY_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    key: str
    value: str
    agent_id: str
    def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ..., agent_id: _Optional[str] = ...) -> None: ...

class SetConfigResponse(_message.Message):
    __slots__ = ("old_value", "new_value")
    OLD_VALUE_FIELD_NUMBER: _ClassVar[int]
    NEW_VALUE_FIELD_NUMBER: _ClassVar[int]
    old_value: ConfigValue
    new_value: ConfigValue
    def __init__(self, old_value: _Optional[_Union[ConfigValue, _Mapping]] = ..., new_value: _Optional[_Union[ConfigValue, _Mapping]] = ...) -> None: ...

class StatusRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class StatusResponse(_message.Message):
    __slots__ = ("agents", "available_version", "current_version", "offline", "degraded", "alias", "fingerprint", "advertised_addresses", "relays", "obsolete_keys", "config_digest", "relays_digest", "ignored_relays_section", "file_security_events")
    AGENTS_FIELD_NUMBER: _ClassVar[int]
    AVAILABLE_VERSION_FIELD_NUMBER: _ClassVar[int]
    CURRENT_VERSION_FIELD_NUMBER: _ClassVar[int]
    OFFLINE_FIELD_NUMBER: _ClassVar[int]
    DEGRADED_FIELD_NUMBER: _ClassVar[int]
    ALIAS_FIELD_NUMBER: _ClassVar[int]
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    ADVERTISED_ADDRESSES_FIELD_NUMBER: _ClassVar[int]
    RELAYS_FIELD_NUMBER: _ClassVar[int]
    OBSOLETE_KEYS_FIELD_NUMBER: _ClassVar[int]
    CONFIG_DIGEST_FIELD_NUMBER: _ClassVar[int]
    RELAYS_DIGEST_FIELD_NUMBER: _ClassVar[int]
    IGNORED_RELAYS_SECTION_FIELD_NUMBER: _ClassVar[int]
    FILE_SECURITY_EVENTS_FIELD_NUMBER: _ClassVar[int]
    agents: _containers.RepeatedCompositeFieldContainer[AgentStatusEntry]
    available_version: str
    current_version: str
    offline: bool
    degraded: DegradedState
    alias: str
    fingerprint: bytes
    advertised_addresses: _containers.RepeatedCompositeFieldContainer[AdvertisedAddress]
    relays: _containers.RepeatedCompositeFieldContainer[RelayInfo]
    obsolete_keys: _containers.RepeatedScalarFieldContainer[str]
    config_digest: str
    relays_digest: str
    ignored_relays_section: str
    file_security_events: FileSecurityEvents
    def __init__(self, agents: _Optional[_Iterable[_Union[AgentStatusEntry, _Mapping]]] = ..., available_version: _Optional[str] = ..., current_version: _Optional[str] = ..., offline: _Optional[bool] = ..., degraded: _Optional[_Union[DegradedState, _Mapping]] = ..., alias: _Optional[str] = ..., fingerprint: _Optional[bytes] = ..., advertised_addresses: _Optional[_Iterable[_Union[AdvertisedAddress, _Mapping]]] = ..., relays: _Optional[_Iterable[_Union[RelayInfo, _Mapping]]] = ..., obsolete_keys: _Optional[_Iterable[str]] = ..., config_digest: _Optional[str] = ..., relays_digest: _Optional[str] = ..., ignored_relays_section: _Optional[str] = ..., file_security_events: _Optional[_Union[FileSecurityEvents, _Mapping]] = ...) -> None: ...

class DegradedState(_message.Message):
    __slots__ = ("level", "step", "reason", "fix")
    LEVEL_FIELD_NUMBER: _ClassVar[int]
    STEP_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    FIX_FIELD_NUMBER: _ClassVar[int]
    level: DegradedLevel
    step: str
    reason: str
    fix: str
    def __init__(self, level: _Optional[_Union[DegradedLevel, str]] = ..., step: _Optional[str] = ..., reason: _Optional[str] = ..., fix: _Optional[str] = ...) -> None: ...

class UpdateStatusRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class UpdateStatusResponse(_message.Message):
    __slots__ = ("current_version", "available_version", "release_url")
    CURRENT_VERSION_FIELD_NUMBER: _ClassVar[int]
    AVAILABLE_VERSION_FIELD_NUMBER: _ClassVar[int]
    RELEASE_URL_FIELD_NUMBER: _ClassVar[int]
    current_version: str
    available_version: str
    release_url: str
    def __init__(self, current_version: _Optional[str] = ..., available_version: _Optional[str] = ..., release_url: _Optional[str] = ...) -> None: ...

class AgentStatusEntry(_message.Message):
    __slots__ = ("agent_id", "account", "address", "topics", "status", "previous_name")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_FIELD_NUMBER: _ClassVar[int]
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    TOPICS_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    PREVIOUS_NAME_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    account: str
    address: str
    topics: _containers.RepeatedScalarFieldContainer[str]
    status: AgentStatus
    previous_name: str
    def __init__(self, agent_id: _Optional[str] = ..., account: _Optional[str] = ..., address: _Optional[str] = ..., topics: _Optional[_Iterable[str]] = ..., status: _Optional[_Union[AgentStatus, str]] = ..., previous_name: _Optional[str] = ...) -> None: ...

class AuditRequest(_message.Message):
    __slots__ = ("since", "limit")
    SINCE_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    since: _timestamp_pb2.Timestamp
    limit: int
    def __init__(self, since: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., limit: _Optional[int] = ...) -> None: ...

class AuditEvent(_message.Message):
    __slots__ = ("time", "event", "actor", "account", "peer", "key", "old_value", "new_value", "count", "detail", "target")
    TIME_FIELD_NUMBER: _ClassVar[int]
    EVENT_FIELD_NUMBER: _ClassVar[int]
    ACTOR_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_FIELD_NUMBER: _ClassVar[int]
    PEER_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    OLD_VALUE_FIELD_NUMBER: _ClassVar[int]
    NEW_VALUE_FIELD_NUMBER: _ClassVar[int]
    COUNT_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    TARGET_FIELD_NUMBER: _ClassVar[int]
    time: _timestamp_pb2.Timestamp
    event: AuditEventKind
    actor: str
    account: str
    peer: PeerRef
    key: str
    old_value: ConfigValue
    new_value: ConfigValue
    count: int
    detail: str
    target: TargetRef
    def __init__(self, time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., event: _Optional[_Union[AuditEventKind, str]] = ..., actor: _Optional[str] = ..., account: _Optional[str] = ..., peer: _Optional[_Union[PeerRef, _Mapping]] = ..., key: _Optional[str] = ..., old_value: _Optional[_Union[ConfigValue, _Mapping]] = ..., new_value: _Optional[_Union[ConfigValue, _Mapping]] = ..., count: _Optional[int] = ..., detail: _Optional[str] = ..., target: _Optional[_Union[TargetRef, _Mapping]] = ...) -> None: ...

class PeerRef(_message.Message):
    __slots__ = ("fingerprint", "alias")
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    ALIAS_FIELD_NUMBER: _ClassVar[int]
    fingerprint: bytes
    alias: str
    def __init__(self, fingerprint: _Optional[bytes] = ..., alias: _Optional[str] = ...) -> None: ...

class ErrorDetail(_message.Message):
    __slots__ = ("code", "message", "originating_broker_fingerprint", "relay_reason")
    CODE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ORIGINATING_BROKER_FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    RELAY_REASON_FIELD_NUMBER: _ClassVar[int]
    code: ErrorCode
    message: str
    originating_broker_fingerprint: bytes
    relay_reason: RelayFailureReason
    def __init__(self, code: _Optional[_Union[ErrorCode, str]] = ..., message: _Optional[str] = ..., originating_broker_fingerprint: _Optional[bytes] = ..., relay_reason: _Optional[_Union[RelayFailureReason, str]] = ...) -> None: ...

class AdvertisedAddress(_message.Message):
    __slots__ = ("kind", "addr")
    KIND_FIELD_NUMBER: _ClassVar[int]
    ADDR_FIELD_NUMBER: _ClassVar[int]
    kind: str
    addr: str
    def __init__(self, kind: _Optional[str] = ..., addr: _Optional[str] = ...) -> None: ...

class FileMessage(_message.Message):
    __slots__ = ("offer_id", "offer", "accept", "decline", "content", "result")
    OFFER_ID_FIELD_NUMBER: _ClassVar[int]
    OFFER_FIELD_NUMBER: _ClassVar[int]
    ACCEPT_FIELD_NUMBER: _ClassVar[int]
    DECLINE_FIELD_NUMBER: _ClassVar[int]
    CONTENT_FIELD_NUMBER: _ClassVar[int]
    RESULT_FIELD_NUMBER: _ClassVar[int]
    offer_id: str
    offer: FileOffer
    accept: FileAccept
    decline: FileDecline
    content: FileContent
    result: FileResult
    def __init__(self, offer_id: _Optional[str] = ..., offer: _Optional[_Union[FileOffer, _Mapping]] = ..., accept: _Optional[_Union[FileAccept, _Mapping]] = ..., decline: _Optional[_Union[FileDecline, _Mapping]] = ..., content: _Optional[_Union[FileContent, _Mapping]] = ..., result: _Optional[_Union[FileResult, _Mapping]] = ...) -> None: ...

class FileOffer(_message.Message):
    __slots__ = ("path", "path_bytes", "real_path", "real_path_bytes", "name", "name_bytes", "path_type", "size", "sha256", "mode", "owner", "modified", "delivery", "key", "expires_in_ms", "note", "media_type")
    PATH_FIELD_NUMBER: _ClassVar[int]
    PATH_BYTES_FIELD_NUMBER: _ClassVar[int]
    REAL_PATH_FIELD_NUMBER: _ClassVar[int]
    REAL_PATH_BYTES_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    NAME_BYTES_FIELD_NUMBER: _ClassVar[int]
    PATH_TYPE_FIELD_NUMBER: _ClassVar[int]
    SIZE_FIELD_NUMBER: _ClassVar[int]
    SHA256_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    OWNER_FIELD_NUMBER: _ClassVar[int]
    MODIFIED_FIELD_NUMBER: _ClassVar[int]
    DELIVERY_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_IN_MS_FIELD_NUMBER: _ClassVar[int]
    NOTE_FIELD_NUMBER: _ClassVar[int]
    MEDIA_TYPE_FIELD_NUMBER: _ClassVar[int]
    path: str
    path_bytes: bytes
    real_path: str
    real_path_bytes: bytes
    name: str
    name_bytes: bytes
    path_type: str
    size: int
    sha256: str
    mode: int
    owner: FileOwner
    modified: str
    delivery: str
    key: bytes
    expires_in_ms: int
    note: str
    media_type: str
    def __init__(self, path: _Optional[str] = ..., path_bytes: _Optional[bytes] = ..., real_path: _Optional[str] = ..., real_path_bytes: _Optional[bytes] = ..., name: _Optional[str] = ..., name_bytes: _Optional[bytes] = ..., path_type: _Optional[str] = ..., size: _Optional[int] = ..., sha256: _Optional[str] = ..., mode: _Optional[int] = ..., owner: _Optional[_Union[FileOwner, _Mapping]] = ..., modified: _Optional[str] = ..., delivery: _Optional[str] = ..., key: _Optional[bytes] = ..., expires_in_ms: _Optional[int] = ..., note: _Optional[str] = ..., media_type: _Optional[str] = ...) -> None: ...

class FileOwner(_message.Message):
    __slots__ = ("uid", "name")
    UID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    uid: int
    name: str
    def __init__(self, uid: _Optional[int] = ..., name: _Optional[str] = ...) -> None: ...

class FileAccept(_message.Message):
    __slots__ = ("token", "key", "local_direct_copy")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    LOCAL_DIRECT_COPY_FIELD_NUMBER: _ClassVar[int]
    token: bytes
    key: bytes
    local_direct_copy: LocalDirectCopy
    def __init__(self, token: _Optional[bytes] = ..., key: _Optional[bytes] = ..., local_direct_copy: _Optional[_Union[LocalDirectCopy, _Mapping]] = ...) -> None: ...

class LocalDirectCopy(_message.Message):
    __slots__ = ("socket_path", "token")
    SOCKET_PATH_FIELD_NUMBER: _ClassVar[int]
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    socket_path: str
    token: bytes
    def __init__(self, socket_path: _Optional[str] = ..., token: _Optional[bytes] = ...) -> None: ...

class DirectCopyMessage(_message.Message):
    __slots__ = ("source", "progress", "outcome")
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    PROGRESS_FIELD_NUMBER: _ClassVar[int]
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    source: DirectCopySource
    progress: DirectCopyProgress
    outcome: DirectCopyOutcome
    def __init__(self, source: _Optional[_Union[DirectCopySource, _Mapping]] = ..., progress: _Optional[_Union[DirectCopyProgress, _Mapping]] = ..., outcome: _Optional[_Union[DirectCopyOutcome, _Mapping]] = ...) -> None: ...

class DirectCopySource(_message.Message):
    __slots__ = ("offer_id", "token", "size", "sha256", "block_sha256", "stat")
    OFFER_ID_FIELD_NUMBER: _ClassVar[int]
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    SIZE_FIELD_NUMBER: _ClassVar[int]
    SHA256_FIELD_NUMBER: _ClassVar[int]
    BLOCK_SHA256_FIELD_NUMBER: _ClassVar[int]
    STAT_FIELD_NUMBER: _ClassVar[int]
    offer_id: str
    token: bytes
    size: int
    sha256: str
    block_sha256: _containers.RepeatedScalarFieldContainer[bytes]
    stat: DirectCopyStat
    def __init__(self, offer_id: _Optional[str] = ..., token: _Optional[bytes] = ..., size: _Optional[int] = ..., sha256: _Optional[str] = ..., block_sha256: _Optional[_Iterable[bytes]] = ..., stat: _Optional[_Union[DirectCopyStat, _Mapping]] = ...) -> None: ...

class DirectCopyStat(_message.Message):
    __slots__ = ("dev", "ino", "size", "mode", "uid", "gid", "mtime_sec", "mtime_nsec", "ctime_sec", "ctime_nsec")
    DEV_FIELD_NUMBER: _ClassVar[int]
    INO_FIELD_NUMBER: _ClassVar[int]
    SIZE_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    UID_FIELD_NUMBER: _ClassVar[int]
    GID_FIELD_NUMBER: _ClassVar[int]
    MTIME_SEC_FIELD_NUMBER: _ClassVar[int]
    MTIME_NSEC_FIELD_NUMBER: _ClassVar[int]
    CTIME_SEC_FIELD_NUMBER: _ClassVar[int]
    CTIME_NSEC_FIELD_NUMBER: _ClassVar[int]
    dev: int
    ino: int
    size: int
    mode: int
    uid: int
    gid: int
    mtime_sec: int
    mtime_nsec: int
    ctime_sec: int
    ctime_nsec: int
    def __init__(self, dev: _Optional[int] = ..., ino: _Optional[int] = ..., size: _Optional[int] = ..., mode: _Optional[int] = ..., uid: _Optional[int] = ..., gid: _Optional[int] = ..., mtime_sec: _Optional[int] = ..., mtime_nsec: _Optional[int] = ..., ctime_sec: _Optional[int] = ..., ctime_nsec: _Optional[int] = ...) -> None: ...

class DirectCopyProgress(_message.Message):
    __slots__ = ("verified_offset",)
    VERIFIED_OFFSET_FIELD_NUMBER: _ClassVar[int]
    verified_offset: int
    def __init__(self, verified_offset: _Optional[int] = ...) -> None: ...

class DirectCopyOutcome(_message.Message):
    __slots__ = ("outcome", "reason", "bytes")
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    BYTES_FIELD_NUMBER: _ClassVar[int]
    outcome: str
    reason: str
    bytes: int
    def __init__(self, outcome: _Optional[str] = ..., reason: _Optional[str] = ..., bytes: _Optional[int] = ...) -> None: ...

class FileDecline(_message.Message):
    __slots__ = ("reason", "note")
    REASON_FIELD_NUMBER: _ClassVar[int]
    NOTE_FIELD_NUMBER: _ClassVar[int]
    reason: str
    note: str
    def __init__(self, reason: _Optional[str] = ..., note: _Optional[str] = ...) -> None: ...

class FileContent(_message.Message):
    __slots__ = ("token", "raw", "name", "media_type")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    RAW_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    MEDIA_TYPE_FIELD_NUMBER: _ClassVar[int]
    token: bytes
    raw: bytes
    name: str
    media_type: str
    def __init__(self, token: _Optional[bytes] = ..., raw: _Optional[bytes] = ..., name: _Optional[str] = ..., media_type: _Optional[str] = ...) -> None: ...

class FileResult(_message.Message):
    __slots__ = ("outcome", "reason", "bytes", "security_warning")
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    BYTES_FIELD_NUMBER: _ClassVar[int]
    SECURITY_WARNING_FIELD_NUMBER: _ClassVar[int]
    outcome: str
    reason: str
    bytes: int
    security_warning: bool
    def __init__(self, outcome: _Optional[str] = ..., reason: _Optional[str] = ..., bytes: _Optional[int] = ..., security_warning: _Optional[bool] = ...) -> None: ...

class TransferUp(_message.Message):
    __slots__ = ("open", "record")
    OPEN_FIELD_NUMBER: _ClassVar[int]
    RECORD_FIELD_NUMBER: _ClassVar[int]
    open: TransferOpen
    record: bytes
    def __init__(self, open: _Optional[_Union[TransferOpen, _Mapping]] = ..., record: _Optional[bytes] = ...) -> None: ...

class TransferOpen(_message.Message):
    __slots__ = ("agent_id", "offer_id", "peer_address", "direct_transport")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    OFFER_ID_FIELD_NUMBER: _ClassVar[int]
    PEER_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    DIRECT_TRANSPORT_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    offer_id: str
    peer_address: str
    direct_transport: bool
    def __init__(self, agent_id: _Optional[str] = ..., offer_id: _Optional[str] = ..., peer_address: _Optional[str] = ..., direct_transport: _Optional[bool] = ...) -> None: ...

class TransferDown(_message.Message):
    __slots__ = ("opened", "record", "handoff")
    OPENED_FIELD_NUMBER: _ClassVar[int]
    RECORD_FIELD_NUMBER: _ClassVar[int]
    HANDOFF_FIELD_NUMBER: _ClassVar[int]
    opened: TransferOpened
    record: bytes
    handoff: TransferHandoff
    def __init__(self, opened: _Optional[_Union[TransferOpened, _Mapping]] = ..., record: _Optional[bytes] = ..., handoff: _Optional[_Union[TransferHandoff, _Mapping]] = ...) -> None: ...

class TransferOpened(_message.Message):
    __slots__ = ("path",)
    PATH_FIELD_NUMBER: _ClassVar[int]
    path: TransferPath
    def __init__(self, path: _Optional[_Union[TransferPath, str]] = ...) -> None: ...

class TransferHandoff(_message.Message):
    __slots__ = ("endpoint", "token", "offer_id", "agent_id", "role")
    ENDPOINT_FIELD_NUMBER: _ClassVar[int]
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    OFFER_ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    ROLE_FIELD_NUMBER: _ClassVar[int]
    endpoint: str
    token: bytes
    offer_id: str
    agent_id: str
    role: str
    def __init__(self, endpoint: _Optional[str] = ..., token: _Optional[bytes] = ..., offer_id: _Optional[str] = ..., agent_id: _Optional[str] = ..., role: _Optional[str] = ...) -> None: ...

class DirectTransferHello(_message.Message):
    __slots__ = ("token", "offer_id", "agent_id", "role")
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    OFFER_ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    ROLE_FIELD_NUMBER: _ClassVar[int]
    token: bytes
    offer_id: str
    agent_id: str
    role: str
    def __init__(self, token: _Optional[bytes] = ..., offer_id: _Optional[str] = ..., agent_id: _Optional[str] = ..., role: _Optional[str] = ...) -> None: ...

class DirectTransferGrant(_message.Message):
    __slots__ = ("ready",)
    READY_FIELD_NUMBER: _ClassVar[int]
    ready: bool
    def __init__(self, ready: _Optional[bool] = ...) -> None: ...

class TransferRecord(_message.Message):
    __slots__ = ("start", "ready", "sealed", "abort")
    START_FIELD_NUMBER: _ClassVar[int]
    READY_FIELD_NUMBER: _ClassVar[int]
    SEALED_FIELD_NUMBER: _ClassVar[int]
    ABORT_FIELD_NUMBER: _ClassVar[int]
    start: TransferStart
    ready: TransferReady
    sealed: bytes
    abort: TransferAbort
    def __init__(self, start: _Optional[_Union[TransferStart, _Mapping]] = ..., ready: _Optional[_Union[TransferReady, _Mapping]] = ..., sealed: _Optional[bytes] = ..., abort: _Optional[_Union[TransferAbort, _Mapping]] = ...) -> None: ...

class TransferStart(_message.Message):
    __slots__ = ("offer_id", "token", "nonce")
    OFFER_ID_FIELD_NUMBER: _ClassVar[int]
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    NONCE_FIELD_NUMBER: _ClassVar[int]
    offer_id: str
    token: bytes
    nonce: bytes
    def __init__(self, offer_id: _Optional[str] = ..., token: _Optional[bytes] = ..., nonce: _Optional[bytes] = ...) -> None: ...

class TransferReady(_message.Message):
    __slots__ = ("nonce", "resume")
    NONCE_FIELD_NUMBER: _ClassVar[int]
    RESUME_FIELD_NUMBER: _ClassVar[int]
    nonce: bytes
    resume: bytes
    def __init__(self, nonce: _Optional[bytes] = ..., resume: _Optional[bytes] = ...) -> None: ...

class TransferAbort(_message.Message):
    __slots__ = ("reason", "detail")
    REASON_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    reason: str
    detail: str
    def __init__(self, reason: _Optional[str] = ..., detail: _Optional[str] = ...) -> None: ...

class SealedBody(_message.Message):
    __slots__ = ("data", "ack", "end", "done", "abort", "resume")
    DATA_FIELD_NUMBER: _ClassVar[int]
    ACK_FIELD_NUMBER: _ClassVar[int]
    END_FIELD_NUMBER: _ClassVar[int]
    DONE_FIELD_NUMBER: _ClassVar[int]
    ABORT_FIELD_NUMBER: _ClassVar[int]
    RESUME_FIELD_NUMBER: _ClassVar[int]
    data: TransferData
    ack: TransferAck
    end: TransferEnd
    done: TransferDone
    abort: TransferAbort
    resume: TransferResume
    def __init__(self, data: _Optional[_Union[TransferData, _Mapping]] = ..., ack: _Optional[_Union[TransferAck, _Mapping]] = ..., end: _Optional[_Union[TransferEnd, _Mapping]] = ..., done: _Optional[_Union[TransferDone, _Mapping]] = ..., abort: _Optional[_Union[TransferAbort, _Mapping]] = ..., resume: _Optional[_Union[TransferResume, _Mapping]] = ...) -> None: ...

class TransferData(_message.Message):
    __slots__ = ("offset", "data")
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    offset: int
    data: bytes
    def __init__(self, offset: _Optional[int] = ..., data: _Optional[bytes] = ...) -> None: ...

class TransferAck(_message.Message):
    __slots__ = ("offset",)
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    offset: int
    def __init__(self, offset: _Optional[int] = ...) -> None: ...

class TransferEnd(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class TransferDone(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class TransferResume(_message.Message):
    __slots__ = ("offset",)
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    offset: int
    def __init__(self, offset: _Optional[int] = ...) -> None: ...

class FilePolicyRequest(_message.Message):
    __slots__ = ("agent_id",)
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    def __init__(self, agent_id: _Optional[str] = ...) -> None: ...

class FilePolicy(_message.Message):
    __slots__ = ("receive_dir", "receive_quota_mib", "min_free_mib", "no_write_dirs", "never_send", "offer_lifetime", "resume_window", "stall_timeout")
    RECEIVE_DIR_FIELD_NUMBER: _ClassVar[int]
    RECEIVE_QUOTA_MIB_FIELD_NUMBER: _ClassVar[int]
    MIN_FREE_MIB_FIELD_NUMBER: _ClassVar[int]
    NO_WRITE_DIRS_FIELD_NUMBER: _ClassVar[int]
    NEVER_SEND_FIELD_NUMBER: _ClassVar[int]
    OFFER_LIFETIME_FIELD_NUMBER: _ClassVar[int]
    RESUME_WINDOW_FIELD_NUMBER: _ClassVar[int]
    STALL_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    receive_dir: str
    receive_quota_mib: int
    min_free_mib: int
    no_write_dirs: _containers.RepeatedScalarFieldContainer[str]
    never_send: _containers.RepeatedScalarFieldContainer[str]
    offer_lifetime: _duration_pb2.Duration
    resume_window: _duration_pb2.Duration
    stall_timeout: _duration_pb2.Duration
    def __init__(self, receive_dir: _Optional[str] = ..., receive_quota_mib: _Optional[int] = ..., min_free_mib: _Optional[int] = ..., no_write_dirs: _Optional[_Iterable[str]] = ..., never_send: _Optional[_Iterable[str]] = ..., offer_lifetime: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., resume_window: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., stall_timeout: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ...) -> None: ...

class FileEventRequest(_message.Message):
    __slots__ = ("agent_id", "kind", "offer_id", "detail")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    OFFER_ID_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    kind: AuditEventKind
    offer_id: str
    detail: str
    def __init__(self, agent_id: _Optional[str] = ..., kind: _Optional[_Union[AuditEventKind, str]] = ..., offer_id: _Optional[str] = ..., detail: _Optional[str] = ...) -> None: ...

class FileEventResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class ReportFileProgressRequest(_message.Message):
    __slots__ = ("agent_id", "offer_id", "verified_offset")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    OFFER_ID_FIELD_NUMBER: _ClassVar[int]
    VERIFIED_OFFSET_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    offer_id: str
    verified_offset: int
    def __init__(self, agent_id: _Optional[str] = ..., offer_id: _Optional[str] = ..., verified_offset: _Optional[int] = ...) -> None: ...

class ReportFileProgressResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class FileSecurityEvents(_message.Message):
    __slots__ = ("count", "since", "all_accounts")
    COUNT_FIELD_NUMBER: _ClassVar[int]
    SINCE_FIELD_NUMBER: _ClassVar[int]
    ALL_ACCOUNTS_FIELD_NUMBER: _ClassVar[int]
    count: int
    since: _timestamp_pb2.Timestamp
    all_accounts: bool
    def __init__(self, count: _Optional[int] = ..., since: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., all_accounts: _Optional[bool] = ...) -> None: ...

class TargetRef(_message.Message):
    __slots__ = ("address", "account")
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_FIELD_NUMBER: _ClassVar[int]
    address: str
    account: str
    def __init__(self, address: _Optional[str] = ..., account: _Optional[str] = ...) -> None: ...
