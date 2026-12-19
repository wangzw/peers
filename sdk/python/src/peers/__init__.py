"""The peers SDK for Python programs.

A program creates a :class:`Client`, registers an :class:`Agent` with the
Broker, and receives messages through a handler. The package offers the public
API of design-sdk-python.md "External Interface Contract"; the modules whose
names begin with ``_`` and the generated code are not part of it.
"""

import logging

from ._agent import Agent
from ._client import Client
from ._delivery import Handler
from ._errors import (
    AmbiguousError,
    BrokerDegradedError,
    BrokerError,
    BrokerOfflineError,
    BusyError,
    ConnectionLostError,
    DeliveryUnknownError,
    InboxUnwritableError,
    InternalError,
    InvalidArgumentError,
    NotFoundError,
    NotRegisteredError,
    NotVisibleError,
    PairingRejectedError,
    PeersError,
    PeerUnreachableError,
    PermissionDeniedError,
    QuotaExceededError,
    RefusedError,
    RelayFailedError,
    TooLargeError,
    UnspecifiedError,
    VersionMismatchError,
)
from ._localclient import BrokerUnavailableError, UnavailablePhase
from ._names import InvalidNameError, check_name
from ._status import Code, Direction, Outcome, Phase, Status
from ._types import (
    AgentInfo,
    AgentList,
    FileEvent,
    FileEventKind,
    FileHandler,
    FileOffer,
    Message,
    PublicTopic,
    Record,
    SendResult,
    SessionReport,
    SessionValue,
    State,
    Store,
    Topic,
    TopicList,
    Transfer,
    TransferList,
    TransferState,
)
from ._version import __version__

logging.getLogger(__name__).addHandler(logging.NullHandler())

__all__ = [
    "Agent",
    "AgentInfo",
    "AgentList",
    "AmbiguousError",
    "BrokerDegradedError",
    "BrokerError",
    "BrokerOfflineError",
    "BrokerUnavailableError",
    "BusyError",
    "Client",
    "Code",
    "ConnectionLostError",
    "DeliveryUnknownError",
    "Direction",
    "FileEvent",
    "FileEventKind",
    "FileHandler",
    "FileOffer",
    "Handler",
    "InboxUnwritableError",
    "InternalError",
    "InvalidArgumentError",
    "InvalidNameError",
    "Message",
    "NotFoundError",
    "NotRegisteredError",
    "NotVisibleError",
    "Outcome",
    "PairingRejectedError",
    "PeerUnreachableError",
    "PeersError",
    "PermissionDeniedError",
    "Phase",
    "PublicTopic",
    "QuotaExceededError",
    "Record",
    "RefusedError",
    "RelayFailedError",
    "SendResult",
    "SessionReport",
    "SessionValue",
    "State",
    "Status",
    "Store",
    "TooLargeError",
    "Topic",
    "TopicList",
    "Transfer",
    "TransferList",
    "TransferState",
    "UnavailablePhase",
    "UnspecifiedError",
    "VersionMismatchError",
    "__version__",
    "check_name",
]
