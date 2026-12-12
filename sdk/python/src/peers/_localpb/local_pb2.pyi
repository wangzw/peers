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
    __slots__ = ("registration", "name_report", "status_report", "delivery_report")
    REGISTRATION_FIELD_NUMBER: _ClassVar[int]
    NAME_REPORT_FIELD_NUMBER: _ClassVar[int]
    STATUS_REPORT_FIELD_NUMBER: _ClassVar[int]
    DELIVERY_REPORT_FIELD_NUMBER: _ClassVar[int]
    registration: Registration
    name_report: NameReport
    status_report: StatusReport
    delivery_report: DeliveryReport
    def __init__(self, registration: _Optional[_Union[Registration, _Mapping]] = ..., name_report: _Optional[_Union[NameReport, _Mapping]] = ..., status_report: _Optional[_Union[StatusReport, _Mapping]] = ..., delivery_report: _Optional[_Union[DeliveryReport, _Mapping]] = ...) -> None: ...

class Registration(_message.Message):
    __slots__ = ("name", "stable_id", "inbox_socket_path", "status")
    NAME_FIELD_NUMBER: _ClassVar[int]
    STABLE_ID_FIELD_NUMBER: _ClassVar[int]
    INBOX_SOCKET_PATH_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    name: str
    stable_id: str
    inbox_socket_path: str
    status: AgentStatus
    def __init__(self, name: _Optional[str] = ..., stable_id: _Optional[str] = ..., inbox_socket_path: _Optional[str] = ..., status: _Optional[_Union[AgentStatus, str]] = ...) -> None: ...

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
    __slots__ = ("registration_complete", "not_registered", "agent_changed", "delivery")
    REGISTRATION_COMPLETE_FIELD_NUMBER: _ClassVar[int]
    NOT_REGISTERED_FIELD_NUMBER: _ClassVar[int]
    AGENT_CHANGED_FIELD_NUMBER: _ClassVar[int]
    DELIVERY_FIELD_NUMBER: _ClassVar[int]
    registration_complete: RegistrationComplete
    not_registered: RegistrationProblem
    agent_changed: AgentChangedEvent
    delivery: Delivery
    def __init__(self, registration_complete: _Optional[_Union[RegistrationComplete, _Mapping]] = ..., not_registered: _Optional[_Union[RegistrationProblem, _Mapping]] = ..., agent_changed: _Optional[_Union[AgentChangedEvent, _Mapping]] = ..., delivery: _Optional[_Union[Delivery, _Mapping]] = ...) -> None: ...

class Delivery(_message.Message):
    __slots__ = ("delivery_id", "message_id", "sender", "text", "time_limit_ms")
    DELIVERY_ID_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_ID_FIELD_NUMBER: _ClassVar[int]
    SENDER_FIELD_NUMBER: _ClassVar[int]
    TEXT_FIELD_NUMBER: _ClassVar[int]
    TIME_LIMIT_MS_FIELD_NUMBER: _ClassVar[int]
    delivery_id: int
    message_id: str
    sender: str
    text: str
    time_limit_ms: int
    def __init__(self, delivery_id: _Optional[int] = ..., message_id: _Optional[str] = ..., sender: _Optional[str] = ..., text: _Optional[str] = ..., time_limit_ms: _Optional[int] = ...) -> None: ...

class RegistrationComplete(_message.Message):
    __slots__ = ("agent_id", "agent_address", "auto_join", "agent_unique_address")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    AUTO_JOIN_FIELD_NUMBER: _ClassVar[int]
    AGENT_UNIQUE_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    agent_address: str
    auto_join: bool
    agent_unique_address: str
    def __init__(self, agent_id: _Optional[str] = ..., agent_address: _Optional[str] = ..., auto_join: _Optional[bool] = ..., agent_unique_address: _Optional[str] = ...) -> None: ...

class RegistrationProblem(_message.Message):
    __slots__ = ("reason", "detail")
    REASON_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    reason: NotRegisteredReason
    detail: str
    def __init__(self, reason: _Optional[_Union[NotRegisteredReason, str]] = ..., detail: _Optional[str] = ...) -> None: ...

class AgentChangedEvent(_message.Message):
    __slots__ = ("agent_id", "agent_address", "status", "previous_name", "agent_unique_address")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    AGENT_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    PREVIOUS_NAME_FIELD_NUMBER: _ClassVar[int]
    AGENT_UNIQUE_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    agent_address: str
    status: AgentStatus
    previous_name: str
    agent_unique_address: str
    def __init__(self, agent_id: _Optional[str] = ..., agent_address: _Optional[str] = ..., status: _Optional[_Union[AgentStatus, str]] = ..., previous_name: _Optional[str] = ..., agent_unique_address: _Optional[str] = ...) -> None: ...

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
    __slots__ = ("self_address", "agents", "self_unique_address")
    SELF_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    AGENTS_FIELD_NUMBER: _ClassVar[int]
    SELF_UNIQUE_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    self_address: str
    agents: _containers.RepeatedCompositeFieldContainer[AgentEntry]
    self_unique_address: str
    def __init__(self, self_address: _Optional[str] = ..., agents: _Optional[_Iterable[_Union[AgentEntry, _Mapping]]] = ..., self_unique_address: _Optional[str] = ...) -> None: ...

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
    __slots__ = ("agent_id", "to_address", "message")
    AGENT_ID_FIELD_NUMBER: _ClassVar[int]
    TO_ADDRESS_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    agent_id: str
    to_address: str
    message: str
    def __init__(self, agent_id: _Optional[str] = ..., to_address: _Optional[str] = ..., message: _Optional[str] = ...) -> None: ...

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
    __slots__ = ("agents", "available_version", "current_version", "offline", "degraded", "alias", "fingerprint", "advertised_addresses", "relays", "obsolete_keys", "config_digest", "relays_digest", "ignored_relays_section")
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
    def __init__(self, agents: _Optional[_Iterable[_Union[AgentStatusEntry, _Mapping]]] = ..., available_version: _Optional[str] = ..., current_version: _Optional[str] = ..., offline: _Optional[bool] = ..., degraded: _Optional[_Union[DegradedState, _Mapping]] = ..., alias: _Optional[str] = ..., fingerprint: _Optional[bytes] = ..., advertised_addresses: _Optional[_Iterable[_Union[AdvertisedAddress, _Mapping]]] = ..., relays: _Optional[_Iterable[_Union[RelayInfo, _Mapping]]] = ..., obsolete_keys: _Optional[_Iterable[str]] = ..., config_digest: _Optional[str] = ..., relays_digest: _Optional[str] = ..., ignored_relays_section: _Optional[str] = ...) -> None: ...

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
    __slots__ = ("time", "event", "actor", "account", "peer", "key", "old_value", "new_value", "count", "detail")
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
    def __init__(self, time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., event: _Optional[_Union[AuditEventKind, str]] = ..., actor: _Optional[str] = ..., account: _Optional[str] = ..., peer: _Optional[_Union[PeerRef, _Mapping]] = ..., key: _Optional[str] = ..., old_value: _Optional[_Union[ConfigValue, _Mapping]] = ..., new_value: _Optional[_Union[ConfigValue, _Mapping]] = ..., count: _Optional[int] = ..., detail: _Optional[str] = ...) -> None: ...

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
