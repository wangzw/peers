"""Tests of the public value types and their conversions."""

from datetime import UTC, datetime

from peers._localpb import local_pb2
from peers._status import Direction, Phase, Status
from peers._types import (
    AgentInfo,
    AgentList,
    Message,
    PublicTopic,
    Record,
    SendResult,
    State,
    Topic,
    TopicList,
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
    )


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
