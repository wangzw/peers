"""Local checks and wire conversions for session reports and session values."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from ._errors import (
    earlier_session_id_error,
    remembered_session_id_error,
    same_process_error,
    session_id_error,
    session_process_error,
)
from ._localpb import local_pb2
from ._names import is_control, is_format
from ._types import SessionReport, SessionValue, Topic

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MIN_DATETIME = datetime.min.replace(tzinfo=UTC)
_MAX_DATETIME = datetime.max.replace(tzinfo=UTC)
_ONE_MS = timedelta(milliseconds=1)
_MAX_ID_BYTES = 256
_MAX_UINT32 = 4294967295
_MAX_DURATION_SECONDS = 315_576_000_000
_NANOS_PER_SECOND = 1_000_000_000


def _id_valid(value: str) -> bool:
    if not isinstance(value, str):
        return False
    try:
        data = value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    if not 1 <= len(data) <= _MAX_ID_BYTES:
        return False
    return not any(is_control(ord(char)) or is_format(ord(char)) for char in value)


def _pid_valid(pid: int) -> bool:
    if isinstance(pid, bool) or not isinstance(pid, int):
        return False
    return 1 <= pid <= _MAX_UINT32


def _aware(value: datetime) -> bool:
    return (
        isinstance(value, datetime)
        and value.tzinfo is not None
        and value.utcoffset() is not None
    )


def _started_at_ms(started_at: datetime) -> int | None:
    if not _aware(started_at):
        return None
    return (started_at - _EPOCH) // _ONE_MS


def _required_started_at_ms(started_at: datetime) -> int:
    started_ms = _started_at_ms(started_at)
    if started_ms is None:
        raise ValueError("the session report has no aware start time")
    return started_ms


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value


def _value_message(value: SessionValue) -> local_pb2.SessionValue:
    return local_pb2.SessionValue(
        session_id=value.session_id,
        name=value.name,
        topics=[
            local_pb2.SessionTopic(
                name=topic.name,
                is_public=topic.public,
                description=topic.description,
            )
            for topic in value.topics
        ],
        updated_at_ms=(_as_utc(value.updated_at) - _EPOCH) // _ONE_MS,
    )


def check_memory(value: SessionValue) -> None:
    """Raise InvalidArgumentError when the memory's session id fails check 5."""
    if not _id_valid(value.session_id):
        raise remembered_session_id_error()


def check_memory_types(value: SessionValue) -> None:
    """Raise TypeError when the memory's fields are not the types the API names."""
    if not isinstance(value, SessionValue):
        raise TypeError("session_memory must be a SessionValue")
    if not isinstance(value.name, str):
        raise TypeError(
            f"session_memory.name must be a str, not {type(value.name).__name__}"
        )
    try:
        topics = list(value.topics)
    except TypeError:
        raise TypeError(
            "session_memory.topics must be a list of Topic values"
        ) from None
    if not all(isinstance(topic, Topic) for topic in topics):
        raise TypeError("session_memory.topics must be a list of Topic values")
    if not isinstance(value.updated_at, datetime):
        raise TypeError(
            "session_memory.updated_at must be a datetime, not "
            f"{type(value.updated_at).__name__}"
        )


def check_report(
    report: SessionReport,
    *,
    memory: SessionValue | None = None,
    process: tuple[int, int] | None = None,
) -> None:
    """Raise InvalidArgumentError for the first check *report* fails.

    The checks are the session id, the earlier session id, the process id, the
    start time, the memory's session id when given, then the agent's process
    when given.
    """
    if not _id_valid(report.session_id):
        raise session_id_error()
    if not isinstance(report.continued_from, str) or (
        report.continued_from and not _id_valid(report.continued_from)
    ):
        raise earlier_session_id_error()
    if not _pid_valid(report.pid):
        raise session_process_error()
    started_ms = _started_at_ms(report.started_at)
    if started_ms is None or started_ms <= 0:
        raise session_process_error()
    if memory is not None and not _id_valid(memory.session_id):
        raise remembered_session_id_error()
    if process is not None and (report.pid, started_ms) != process:
        raise same_process_error()


def report_process(report: SessionReport) -> tuple[int, int]:
    """Return ``(pid, started_at_ms)`` of a report that passed the checks."""
    return report.pid, _required_started_at_ms(report.started_at)


def report_message(
    report: SessionReport, memory: SessionValue | None
) -> local_pb2.SessionReport:
    """Build the wire report for a checked report, with *memory* when given."""
    continued_from = (
        "" if report.continued_from == report.session_id else report.continued_from
    )
    message = local_pb2.SessionReport(
        pid=report.pid,
        started_at_ms=_required_started_at_ms(report.started_at),
        session_id=report.session_id,
        continued_from=continued_from,
    )
    if memory is not None:
        message.memory.CopyFrom(_value_message(memory))
    return message


def _time_from_ms(milliseconds: int) -> datetime:
    """The UTC time for *milliseconds*, clamped to the datetime range."""
    try:
        return _EPOCH + timedelta(milliseconds=milliseconds)
    except (OverflowError, ValueError):
        return _MAX_DATETIME if milliseconds > 0 else _MIN_DATETIME


def value_from_message(message: local_pb2.SessionValue) -> SessionValue:
    """Convert a wire session value to the public form."""
    return SessionValue(
        session_id=message.session_id,
        name=message.name,
        topics=[
            Topic(
                name=topic.name,
                public=topic.is_public,
                description=topic.description,
            )
            for topic in message.topics
        ],
        updated_at=_time_from_ms(message.updated_at_ms),
    )


def copy_value(value: SessionValue) -> SessionValue:
    """Copy a session value with a new topic list and the date as given."""
    return SessionValue(
        session_id=value.session_id,
        name=value.name,
        topics=list(value.topics),
        updated_at=value.updated_at,
    )


def _duration_valid(seconds: int, nanos: int) -> bool:
    if (seconds < 0 and nanos > 0) or (seconds > 0 and nanos < 0):
        return False
    if abs(nanos) >= _NANOS_PER_SECOND:
        return False
    return abs(seconds) <= _MAX_DURATION_SECONDS


def scan_interval(event: local_pb2.RegistrationComplete) -> float:
    """The completion's scan interval in seconds, or 0.0 when absent, invalid or not positive."""
    if not event.HasField("session_scan_interval"):
        return 0.0
    duration = event.session_scan_interval
    if not _duration_valid(duration.seconds, duration.nanos):
        return 0.0
    seconds = duration.seconds + duration.nanos / 1e9
    return seconds if seconds > 0 else 0.0
