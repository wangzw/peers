"""Tests of the session checks and wire conversions."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone
from typing import cast

import pytest

from peers._errors import (
    EARLIER_SESSION_ID_TEXT,
    REMEMBERED_SESSION_ID_TEXT,
    SAME_PROCESS_TEXT,
    SESSION_ID_TEXT,
    SESSION_PROCESS_TEXT,
    InvalidArgumentError,
)
from peers._localpb import local_pb2
from peers._session import (
    check_memory,
    check_memory_types,
    check_report,
    copy_value,
    report_message,
    report_process,
    scan_interval,
    value_from_message,
)
from peers._status import Code
from peers._types import SessionReport, SessionValue, Topic

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def report(
    *,
    pid: int = 1234,
    started_at: datetime = EPOCH + timedelta(milliseconds=1500),
    session_id: str = "session-1",
    continued_from: str = "",
) -> SessionReport:
    return SessionReport(
        pid=pid,
        started_at=started_at,
        session_id=session_id,
        continued_from=continued_from,
    )


def value(
    *,
    session_id: str = "session-1",
    name: str = "worker",
    topics: list[Topic] | None = None,
    updated_at: datetime = EPOCH + timedelta(milliseconds=500),
) -> SessionValue:
    return SessionValue(
        session_id=session_id,
        name=name,
        topics=[] if topics is None else topics,
        updated_at=updated_at,
    )


def rejected(action: Callable[[], None]) -> str:
    with pytest.raises(InvalidArgumentError) as raised:
        action()
    assert raised.value.code is Code.INVALID_ARGUMENT
    return raised.value.message


def test_a_checked_report_passes() -> None:
    check_report(report(), memory=value(), process=(1234, 1500))


@pytest.mark.parametrize(
    "session_id",
    ["s", "a" * 256, "a" * 254 + "é", "😀"],
)
def test_a_session_id_at_or_under_the_byte_bound_passes(session_id: str) -> None:
    check_report(report(session_id=session_id))


@pytest.mark.parametrize(
    "session_id",
    [
        "",
        "a" * 257,
        "a" * 255 + "é",
        "\x00",
        "a\x07b",
        "a\u200bb",
        "a\ud800b",
    ],
)
def test_a_session_id_outside_its_rule_fails(session_id: str) -> None:
    assert (
        rejected(lambda: check_report(report(session_id=session_id))) == SESSION_ID_TEXT
    )


@pytest.mark.parametrize(
    "continued_from",
    ["", "old", "a" * 256, "a" * 254 + "é", "😀"],
)
def test_an_earlier_session_id_at_or_under_the_byte_bound_passes(
    continued_from: str,
) -> None:
    check_report(report(continued_from=continued_from))


@pytest.mark.parametrize(
    "continued_from",
    [
        "a" * 257,
        "a" * 255 + "é",
        "\x00",
        "a\x07b",
        "a\u200bb",
        "a\ud800b",
    ],
)
def test_an_earlier_session_id_outside_its_rule_fails(continued_from: str) -> None:
    assert (
        rejected(lambda: check_report(report(continued_from=continued_from)))
        == EARLIER_SESSION_ID_TEXT
    )


@pytest.mark.parametrize("pid", [1, 4294967295])
def test_a_pid_at_or_under_the_bound_passes(pid: int) -> None:
    check_report(report(pid=pid))


@pytest.mark.parametrize("pid", [0, -1, 4294967296])
def test_a_pid_outside_the_bound_fails(pid: int) -> None:
    assert rejected(lambda: check_report(report(pid=pid))) == SESSION_PROCESS_TEXT


@pytest.mark.parametrize("pid", [True, False, 1.5, "1"])
def test_a_pid_not_an_int_fails(pid: object) -> None:
    bad = cast("int", pid)
    assert rejected(lambda: check_report(report(pid=bad))) == SESSION_PROCESS_TEXT


@pytest.mark.parametrize(
    "started_at",
    [
        EPOCH + timedelta(milliseconds=1),
        EPOCH + timedelta(milliseconds=1, microseconds=999),
        datetime(1970, 1, 1, 2, 0, 0, 1000, tzinfo=timezone(timedelta(hours=2))),
    ],
)
def test_a_start_time_at_or_after_one_millisecond_passes(
    started_at: datetime,
) -> None:
    check_report(report(started_at=started_at))


@pytest.mark.parametrize(
    "started_at",
    [
        EPOCH,
        EPOCH + timedelta(microseconds=1),
        EPOCH + timedelta(microseconds=999),
        EPOCH - timedelta(microseconds=1),
        EPOCH - timedelta(milliseconds=1),
        datetime(1970, 1, 1),
        datetime(2026, 1, 1),
    ],
)
def test_a_start_time_before_one_millisecond_or_naive_fails(
    started_at: datetime,
) -> None:
    assert (
        rejected(lambda: check_report(report(started_at=started_at)))
        == SESSION_PROCESS_TEXT
    )


@pytest.mark.parametrize(
    "remembered_id",
    ["s", "a" * 256, "a" * 254 + "é", "😀"],
)
def test_a_remembered_session_id_at_or_under_the_byte_bound_passes(
    remembered_id: str,
) -> None:
    check_report(report(), memory=value(session_id=remembered_id))


@pytest.mark.parametrize(
    "remembered_id",
    [
        "",
        "a" * 257,
        "a" * 255 + "é",
        "\x00",
        "a\x07b",
        "a\u200bb",
        "a\ud800b",
    ],
)
def test_a_remembered_session_id_outside_its_rule_fails(
    remembered_id: str,
) -> None:
    assert (
        rejected(lambda: check_report(report(), memory=value(session_id=remembered_id)))
        == REMEMBERED_SESSION_ID_TEXT
    )


def test_check_memory_applies_only_the_remembered_id_rule() -> None:
    check_memory(value(session_id="a" * 256))
    assert rejected(lambda: check_memory(value(session_id=""))) == (
        REMEMBERED_SESSION_ID_TEXT
    )
    assert rejected(lambda: check_memory(value(session_id="a" * 257))) == (
        REMEMBERED_SESSION_ID_TEXT
    )
    assert rejected(lambda: check_memory(value(session_id="a\x00b"))) == (
        REMEMBERED_SESSION_ID_TEXT
    )
    assert rejected(lambda: check_memory(value(session_id="a\u200bb"))) == (
        REMEMBERED_SESSION_ID_TEXT
    )
    assert rejected(lambda: check_memory(value(session_id="a\ud800b"))) == (
        REMEMBERED_SESSION_ID_TEXT
    )
    check_memory(value(name="\x00", topics=[Topic("")]))


def test_check_report_skips_check_five_without_memory() -> None:
    check_report(report(), memory=None, process=None)


def test_the_first_failed_check_wins() -> None:
    assert (
        rejected(
            lambda: check_report(
                report(
                    session_id="",
                    continued_from="\x00",
                    pid=0,
                    started_at=datetime(1970, 1, 1),
                ),
                memory=value(session_id=""),
            )
        )
        == SESSION_ID_TEXT
    )
    assert (
        rejected(
            lambda: check_report(
                report(
                    continued_from="\x00",
                    pid=0,
                    started_at=datetime(1970, 1, 1),
                ),
                memory=value(session_id=""),
            )
        )
        == EARLIER_SESSION_ID_TEXT
    )
    assert (
        rejected(
            lambda: check_report(
                report(pid=0, started_at=datetime(1970, 1, 1)),
                memory=value(session_id=""),
            )
        )
        == SESSION_PROCESS_TEXT
    )
    assert (
        rejected(
            lambda: check_report(
                report(pid=1, started_at=datetime(1970, 1, 1)),
                memory=value(session_id=""),
            )
        )
        == SESSION_PROCESS_TEXT
    )
    assert (
        rejected(
            lambda: check_report(
                report(), memory=value(session_id=""), process=(999, 1500)
            )
        )
        == REMEMBERED_SESSION_ID_TEXT
    )
    assert (
        rejected(lambda: check_report(report(), memory=value(), process=(999, 1500)))
        == SAME_PROCESS_TEXT
    )


def test_the_process_check_compares_pid_and_start_time_in_milliseconds() -> None:
    check_report(report(pid=7), process=(7, 1500))
    check_report(
        report(
            pid=7, started_at=EPOCH + timedelta(milliseconds=1500, microseconds=999)
        ),
        process=(7, 1500),
    )
    assert (
        rejected(lambda: check_report(report(pid=7), process=(8, 1500)))
        == SAME_PROCESS_TEXT
    )
    assert (
        rejected(lambda: check_report(report(pid=7), process=(7, 1501)))
        == SAME_PROCESS_TEXT
    )
    assert (
        rejected(
            lambda: check_report(
                report(pid=7, started_at=EPOCH + timedelta(milliseconds=1501)),
                process=(7, 1500),
            )
        )
        == SAME_PROCESS_TEXT
    )


def test_report_process_floors_the_start_time_to_milliseconds() -> None:
    checked = report(
        pid=42,
        started_at=EPOCH + timedelta(milliseconds=1500, microseconds=999),
    )
    assert report_process(checked) == (42, 1500)


def test_report_message_converts_the_report() -> None:
    message = report_message(
        report(
            pid=1234,
            started_at=EPOCH + timedelta(milliseconds=1500, microseconds=999),
            session_id="new",
            continued_from="old",
        ),
        None,
    )
    assert message.pid == 1234
    assert message.started_at_ms == 1500
    assert message.session_id == "new"
    assert message.continued_from == "old"
    assert list(message.default_topics) == []
    assert not message.HasField("memory")


def test_report_message_sends_an_earlier_session_equal_to_the_session_as_empty() -> (
    None
):
    message = report_message(report(session_id="same", continued_from="same"), None)
    assert message.continued_from == ""


def test_report_message_converts_an_aware_time_to_utc_milliseconds() -> None:
    started_at = datetime(
        1970, 1, 1, 2, 0, 1, 500000, tzinfo=timezone(timedelta(hours=2))
    )
    message = report_message(report(started_at=started_at), None)
    assert message.started_at_ms == 1500


def test_report_message_carries_the_memory() -> None:
    memory = value(
        session_id="mem-session",
        name="bot",
        topics=[
            Topic(name="t1", public=True, description="d1"),
            Topic(name="t2", public=False, description="kept"),
        ],
        updated_at=EPOCH + timedelta(milliseconds=2500),
    )
    message = report_message(report(), memory)
    assert message.HasField("memory")
    assert message.memory.session_id == "mem-session"
    assert message.memory.name == "bot"
    assert message.memory.updated_at_ms == 2500
    assert len(message.memory.topics) == 2
    assert message.memory.topics[0].name == "t1"
    assert message.memory.topics[0].is_public is True
    assert message.memory.topics[0].description == "d1"
    assert message.memory.topics[1].name == "t2"
    assert message.memory.topics[1].is_public is False
    assert message.memory.topics[1].description == "kept"


def test_report_message_reads_a_naive_updated_at_as_utc() -> None:
    naive = datetime(1970, 1, 1, 0, 0, 2, 500000)
    aware = datetime(1970, 1, 1, 0, 0, 2, 500000, tzinfo=UTC)
    from_naive = report_message(report(), value(updated_at=naive))
    from_aware = report_message(report(), value(updated_at=aware))
    assert from_naive.memory.updated_at_ms == 2500
    assert from_naive.memory.updated_at_ms == from_aware.memory.updated_at_ms


def test_report_message_converts_updated_at_zero_and_negative() -> None:
    zero = report_message(report(), value(updated_at=EPOCH))
    assert zero.memory.updated_at_ms == 0
    before = report_message(
        report(), value(updated_at=EPOCH - timedelta(milliseconds=1500))
    )
    assert before.memory.updated_at_ms == -1500
    empty = report_message(report(), value(topics=[]))
    assert len(empty.memory.topics) == 0


def test_value_from_message_converts_the_value() -> None:
    message = local_pb2.SessionValue(
        session_id="session-9",
        name="bot",
        topics=[
            local_pb2.SessionTopic(name="t1", is_public=True, description="d1"),
            local_pb2.SessionTopic(name="t2", is_public=False, description=""),
        ],
        updated_at_ms=1500,
    )
    converted = value_from_message(message)
    assert converted == SessionValue(
        session_id="session-9",
        name="bot",
        topics=[
            Topic(name="t1", public=True, description="d1"),
            Topic(name="t2", public=False, description=""),
        ],
        updated_at=EPOCH + timedelta(milliseconds=1500),
    )
    assert converted.updated_at.tzinfo is UTC
    assert converted.updated_at.utcoffset() == timedelta(0)


def test_value_from_message_converts_zero_and_negative_times() -> None:
    zero = value_from_message(local_pb2.SessionValue(updated_at_ms=0))
    assert zero.updated_at == EPOCH
    assert zero.topics == []
    before = value_from_message(local_pb2.SessionValue(updated_at_ms=-1500))
    assert before.updated_at == EPOCH - timedelta(milliseconds=1500)


def test_value_from_message_clamps_times_outside_datetime_range() -> None:
    latest = value_from_message(
        local_pb2.SessionValue(updated_at_ms=300_000_000_000_000)
    )
    assert latest.updated_at == datetime.max.replace(tzinfo=UTC)
    earliest = value_from_message(
        local_pb2.SessionValue(updated_at_ms=-300_000_000_000_000)
    )
    assert earliest.updated_at == datetime.min.replace(tzinfo=UTC)
    huge = value_from_message(
        local_pb2.SessionValue(updated_at_ms=9_000_000_000_000_000_000)
    )
    assert huge.updated_at == datetime.max.replace(tzinfo=UTC)


def test_a_non_string_continued_from_fails_the_earlier_id_check() -> None:
    assert (
        rejected(lambda: check_report(report(continued_from=cast("str", None))))
        == EARLIER_SESSION_ID_TEXT
    )
    assert (
        rejected(lambda: check_report(report(continued_from=cast("str", []))))
        == EARLIER_SESSION_ID_TEXT
    )


def test_check_memory_types_names_the_bad_field() -> None:
    with pytest.raises(TypeError) as raised:
        check_memory_types(value(name=cast("str", 7)))
    assert "name" in str(raised.value)
    with pytest.raises(TypeError) as raised:
        check_memory_types(value(topics=cast("list[Topic]", ["not-a-topic"])))
    assert "topics" in str(raised.value)
    with pytest.raises(TypeError) as raised:
        check_memory_types(
            SessionValue(
                session_id="session-1",
                name="worker",
                topics=cast("list[Topic]", 7),
                updated_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
        )
    assert "topics" in str(raised.value)
    with pytest.raises(TypeError) as raised:
        check_memory_types(value(updated_at=cast("datetime", "2026-01-01")))
    assert "updated_at" in str(raised.value)
    check_memory_types(value())


def test_copy_value_copies_the_topic_list_and_keeps_the_date() -> None:
    original_topics = [Topic("t1", public=True, description="d")]
    naive = datetime(2026, 1, 2, 3, 4, 5)
    original = value(topics=original_topics, updated_at=naive)
    copied = copy_value(original)
    assert copied == original
    assert copied.topics is not original.topics
    assert copied.topics == original.topics
    assert copied.updated_at is original.updated_at
    assert copied.updated_at.tzinfo is None
    original_topics.append(Topic("t2"))
    assert copied.topics == [Topic("t1", public=True, description="d")]
    copied.topics.append(Topic("t3"))
    assert len(original.topics) == 2


def test_scan_interval_converts_only_a_positive_duration() -> None:
    assert scan_interval(local_pb2.RegistrationComplete()) == 0.0
    assert (
        scan_interval(
            local_pb2.RegistrationComplete(session_scan_interval=timedelta(0))
        )
        == 0.0
    )
    assert (
        scan_interval(
            local_pb2.RegistrationComplete(session_scan_interval=timedelta(seconds=-5))
        )
        == 0.0
    )
    assert (
        scan_interval(
            local_pb2.RegistrationComplete(
                session_scan_interval=timedelta(milliseconds=-500)
            )
        )
        == 0.0
    )
    assert (
        scan_interval(
            local_pb2.RegistrationComplete(session_scan_interval=timedelta(seconds=30))
        )
        == 30.0
    )
    assert (
        scan_interval(
            local_pb2.RegistrationComplete(
                session_scan_interval=timedelta(milliseconds=1500)
            )
        )
        == 1.5
    )
    assert (
        scan_interval(
            local_pb2.RegistrationComplete(
                session_scan_interval=timedelta(milliseconds=250)
            )
        )
        == 0.25
    )
    assert (
        scan_interval(
            local_pb2.RegistrationComplete(
                session_scan_interval=timedelta(seconds=1, milliseconds=250)
            )
        )
        == 1.25
    )


def _completion_with_duration(
    seconds: int, nanos: int
) -> local_pb2.RegistrationComplete:
    event = local_pb2.RegistrationComplete()
    event.session_scan_interval.seconds = seconds
    event.session_scan_interval.nanos = nanos
    return event


def test_scan_interval_treats_opposite_sign_seconds_and_nanos_as_absent() -> None:
    assert scan_interval(_completion_with_duration(1, -500_000_000)) == 0.0
    assert scan_interval(_completion_with_duration(-1, 500_000_000)) == 0.0


def test_scan_interval_treats_out_of_range_nanos_as_absent() -> None:
    assert scan_interval(_completion_with_duration(0, 1_000_000_000)) == 0.0
    assert scan_interval(_completion_with_duration(1, 1_000_000_000)) == 0.0


def test_scan_interval_treats_out_of_range_seconds_as_absent() -> None:
    assert scan_interval(_completion_with_duration(315_576_000_001, 0)) == 0.0
    assert (
        scan_interval(_completion_with_duration(315_576_000_000, 0))
        == 315_576_000_000.0
    )
