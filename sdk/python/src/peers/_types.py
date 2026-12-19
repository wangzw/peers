"""The SDK's public value types and the store protocol."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from ._errors import PeersError
from ._localpb import local_pb2
from ._status import Direction, Phase, Status, status_from_proto


@dataclass(frozen=True)
class Topic:
    """A topic an agent joins."""

    name: str
    public: bool = False
    description: str = ""


@dataclass(frozen=True)
class Message:
    """One delivery handed to a handler."""

    id: str
    sender: str
    text: str
    deadline: float


@dataclass(frozen=True)
class State:
    """An agent's observable state; the fields not named for a phase are empty."""

    phase: Phase
    err: PeersError | None
    agent_id: str = ""
    address: str = ""
    unique_address: str = ""
    auto_join: bool = False
    sender_field: str = ""
    session_scan_interval: float = 0.0


@dataclass(frozen=True)
class SessionReport:
    """A session-bound agent's report of its process and session.

    ``pid`` and ``started_at`` identify the process; ``session_id`` names the
    session it runs now, and ``continued_from`` an earlier session it continues,
    empty when none.
    """

    pid: int
    started_at: datetime
    session_id: str
    continued_from: str = ""


@dataclass(frozen=True)
class SessionValue:
    """The Broker's value for one session key.

    ``topics`` is the agent's membership and ``updated_at`` when it last
    changed.
    """

    session_id: str
    name: str
    topics: list[Topic]
    updated_at: datetime


@dataclass(frozen=True)
class SendResult:
    """The result of one send of a topic send."""

    to: str
    err: PeersError | None


@dataclass(frozen=True)
class AgentInfo:
    """One agent in a listing."""

    address: str
    unique_address: str
    previous_name: str
    account: str
    shared_topics: list[str] = field(default_factory=list)
    status: Status = Status.UNSET


@dataclass(frozen=True)
class AgentList:
    """The answer to a listing."""

    self_address: str
    self_unique: str
    agents: list[AgentInfo] = field(default_factory=list)
    self_sender: str = ""


@dataclass(frozen=True)
class PublicTopic:
    """One public topic in a listing."""

    name: str
    description: str
    publisher_fingerprint: str
    publisher_alias: str
    declarers: int


@dataclass(frozen=True)
class TopicList:
    """The agent's topics and the public topics it can see."""

    joined: list[str] = field(default_factory=list)
    public: list[PublicTopic] = field(default_factory=list)


class FileEventKind(StrEnum):
    """The kind of a file-transfer event; each value is its lowercase word."""

    OFFERED = "offered"
    OFFER_SENT = "offer_sent"
    ACCEPTED = "accepted"
    DECLINED = "declined"
    RECEIVED = "received"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    EXPIRED = "expired"


class TransferState(StrEnum):
    """The state of one transfer; each value is its lowercase word."""

    HASHING = "hashing"
    OFFERED = "offered"
    ACCEPTED = "accepted"
    TRANSFERRING = "transferring"
    COMPLETED = "completed"
    FAILED = "failed"
    DECLINED = "declined"
    CANCELLED = "cancelled"
    EXPIRED = "expired"


@dataclass(frozen=True)
class FileOffer:
    """What ``send_file`` returns: the offer id, delivery, size and state."""

    offer_id: str
    delivery: str
    size: int
    state: TransferState


@dataclass(frozen=True)
class Transfer:
    """One transfer in an agent's list, active or finished."""

    offer_id: str
    peer: str
    name: str
    sha256: str
    incoming: bool
    size: int
    bytes: int
    state: TransferState
    reason: str
    local_path: str
    security_warning: bool
    # The delivery the offer chose: the sender's choice, or the receiver's
    # offer's delivery.
    delivery: str = ""
    # When the transfer ended, or None while it is active.
    ended: datetime | None = None


@dataclass(frozen=True)
class TransferList:
    """The agent's incoming and outgoing transfers."""

    incoming: list[Transfer] = field(default_factory=list)
    outgoing: list[Transfer] = field(default_factory=list)


@dataclass(frozen=True)
class FileEvent:
    """One file-transfer event handed to a program's ``file_handler``."""

    kind: FileEventKind
    transfer: Transfer
    notice: str


FileHandler = Callable[[FileEvent], Awaitable[None] | None]


@dataclass(frozen=True)
class Record:
    """One record a store keeps."""

    dir: Direction
    at: datetime
    id: str
    peer: str
    text: str
    result: str
    err: BaseException | None


class Store(Protocol):
    """The storage a program supplies; the SDK calls it on one task at a time."""

    async def load_topics(self) -> list[Topic]: ...

    async def save_topics(self, topics: list[Topic]) -> None: ...

    async def append_record(self, record: Record) -> None: ...


def agent_list_from_proto(response: local_pb2.ListAgentsResponse) -> AgentList:
    """Convert a ListAgents answer to the public form."""
    agents = [
        AgentInfo(
            address=entry.address,
            unique_address=entry.unique_address,
            previous_name=entry.previous_name,
            account=entry.account,
            shared_topics=list(entry.shared_topics),
            status=status_from_proto(int(entry.status)),
        )
        for entry in response.agents
    ]
    return AgentList(
        self_address=response.self_address,
        self_unique=response.self_unique_address,
        agents=agents,
        self_sender=response.self_sender_field,
    )


def topic_list_from_proto(response: local_pb2.ListTopicsResponse) -> TopicList:
    """Convert a ListTopics answer to the public form."""
    public = [
        PublicTopic(
            name=topic.name,
            description=topic.description,
            publisher_fingerprint=topic.publisher_fingerprint,
            publisher_alias=topic.publisher_alias,
            declarers=int(topic.declarers),
        )
        for topic in response.public_topics
    ]
    return TopicList(joined=list(response.joined_topics), public=public)
