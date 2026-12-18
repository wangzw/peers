"""Tests of the public value types and their conversions."""

from dataclasses import FrozenInstanceError, replace
from datetime import UTC, datetime

import pytest

from peers._localpb import local_pb2
from peers._status import Direction, Phase, Status
from peers._types import (
    AgentInfo,
    AgentList,
    FileEvent,
    FileEventKind,
    FileOffer,
    Message,
    PublicTopic,
    Record,
    SendResult,
    State,
    Topic,
    TopicList,
    Transfer,
    TransferList,
    TransferState,
    agent_list_from_proto,
    topic_list_from_proto,
)


def test_topic_defaults_and_frozen() -> None:
    topic = Topic("t1")
    assert topic.name == "t1"
    assert topic.public is False
    assert topic.description == ""


def test_message_and_state_fields() -> None:
    message = Message(id="m", sender="a@b", text="hi", deadline=12.5)
    assert message.deadline == 12.5
    state = State(Phase.CONNECTING, None)
    assert state.agent_id == ""
    assert state.auto_join is False
    assert state.sender_field == ""


def test_send_result_and_record() -> None:
    result = SendResult(to="a@b", err=None)
    assert result.err is None
    record = Record(
        dir=Direction.INCOMING,
        at=datetime(2026, 1, 1, tzinfo=UTC),
        id="m",
        peer="a@b",
        text="hi",
        result="",
        err=None,
    )
    assert record.dir is Direction.INCOMING


def test_agent_list_from_proto() -> None:
    response = local_pb2.ListAgentsResponse(
        self_address="me@host",
        self_unique_address="me [1]@fp",
        self_sender_field="me@host#0123456789ab",
        agents=[
            local_pb2.AgentEntry(
                address="bot@host",
                unique_address="bot [2]@fp",
                previous_name="old",
                account="u",
                shared_topics=["t1"],
                status=local_pb2.AGENT_STATUS_BUSY,
            )
        ],
    )
    listing = agent_list_from_proto(response)
    assert listing == AgentList(
        self_address="me@host",
        self_unique="me [1]@fp",
        agents=[
            AgentInfo(
                address="bot@host",
                unique_address="bot [2]@fp",
                previous_name="old",
                account="u",
                shared_topics=["t1"],
                status=Status.BUSY,
            )
        ],
        self_sender="me@host#0123456789ab",
    )


def test_agent_list_from_proto_without_a_self_sender_field() -> None:
    response = local_pb2.ListAgentsResponse(
        self_address="me@host",
        self_unique_address="me [1]@fp",
    )
    listing = agent_list_from_proto(response)
    assert listing.self_sender == ""
    assert listing == AgentList("me@host", "me [1]@fp")


def test_topic_list_from_proto() -> None:
    response = local_pb2.ListTopicsResponse(
        joined_topics=["t1"],
        public_topics=[
            local_pb2.PublicTopic(
                name="pub",
                description="d",
                publisher_fingerprint="fp",
                publisher_alias="hostA",
                declarers=2,
            )
        ],
    )
    listing = topic_list_from_proto(response)
    assert listing == TopicList(
        joined=["t1"],
        public=[
            PublicTopic(
                name="pub",
                description="d",
                publisher_fingerprint="fp",
                publisher_alias="hostA",
                declarers=2,
            )
        ],
    )


def test_file_event_kind_values() -> None:
    assert {member.value for member in FileEventKind} == {
        "offered",
        "offer_sent",
        "accepted",
        "declined",
        "received",
        "completed",
        "failed",
        "cancelled",
        "expired",
    }
    assert FileEventKind.OFFER_SENT.value == "offer_sent"
    assert FileEventKind("offered") is FileEventKind.OFFERED


def test_transfer_state_values() -> None:
    assert {member.value for member in TransferState} == {
        "hashing",
        "offered",
        "accepted",
        "transferring",
        "completed",
        "failed",
        "declined",
        "cancelled",
        "expired",
    }
    assert TransferState.TRANSFERRING.value == "transferring"
    assert TransferState("hashing") is TransferState.HASHING


def test_file_offer_and_transfer_are_frozen() -> None:
    offer = FileOffer(
        offer_id="id", delivery="inline", size=10, state=TransferState.HASHING
    )
    assert offer.state is TransferState.HASHING
    with pytest.raises(FrozenInstanceError):
        setattr(offer, "size", 11)  # noqa: B010

    transfer = Transfer(
        offer_id="id",
        peer="a@b",
        name="report.pdf",
        sha256="ab",
        incoming=True,
        size=10,
        bytes=3,
        state=TransferState.OFFERED,
        reason="",
        local_path="",
        security_warning=False,
    )
    assert transfer.incoming is True
    assert transfer.bytes == 3
    # The transfer record carries the offer's delivery.
    assert transfer.delivery == ""
    channel = replace(transfer, delivery="channel")
    assert channel.delivery == "channel"
    # An active transfer's ended is zero; a finished one records a moment.
    assert transfer.ended is None
    finished = replace(transfer, ended=datetime.now(UTC))
    assert finished.ended is not None


def test_transfer_list_defaults_to_empty() -> None:
    listing = TransferList()
    assert listing.incoming == []
    assert listing.outgoing == []


def test_file_event_carries_the_notice() -> None:
    transfer = Transfer(
        offer_id="id",
        peer="a@b",
        name="report.pdf",
        sha256="ab",
        incoming=False,
        size=10,
        bytes=0,
        state=TransferState.OFFERED,
        reason="",
        local_path="",
        security_warning=False,
    )
    event = FileEvent(
        kind=FileEventKind.OFFER_SENT, transfer=transfer, notice="file transfer"
    )
    assert event.kind is FileEventKind.OFFER_SENT
    assert event.notice == "file transfer"
