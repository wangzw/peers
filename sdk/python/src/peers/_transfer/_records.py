"""Transfer records: their wire form and the rules each side enforces.

A record is one serialized ``TransferRecord`` carried as one ``Transfer``
stream message; a sealed record carries one serialized ``SealedBody``.  A
record or body that breaks a rule raises :class:`RecordError` whose
``reason`` ends the transfer.
"""

from __future__ import annotations

from google.protobuf.message import DecodeError

from .._localpb import local_pb2
from ._policy import BLOCK_SIZE
from ._policy import MAX_RESUMES as MAX_RESUMES

MAX_RECORD_BYTES = (64 << 10) + 512
ACK_BYTES = 4 << 20
ACK_SECONDS = 10.0
OVER_SEND_BYTES = 64 << 20


class RecordError(Exception):
    """A record that breaks the rules; ``reason`` is the transfer's result."""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(detail or reason)
        self.reason = reason
        self.detail = detail


def encode_record(record: local_pb2.TransferRecord) -> bytes:
    """Serialize *record*, refusing one above :data:`MAX_RECORD_BYTES`."""
    data: bytes = record.SerializeToString()
    if len(data) > MAX_RECORD_BYTES:
        raise RecordError("protocol_error", f"a record of {len(data)} bytes")
    return data


def decode_record(data: bytes) -> local_pb2.TransferRecord:
    """Parse one record frame, refusing an empty, oversized or malformed one."""
    _check_frame(data, "record")
    record = local_pb2.TransferRecord()
    try:
        record.ParseFromString(data)
    except DecodeError as exc:
        raise RecordError("protocol_error", "a record that does not decode") from exc
    if record.WhichOneof("record") is None:
        raise RecordError("protocol_error", "a record with no variant")
    return record


def encode_body(body: local_pb2.SealedBody) -> bytes:
    """Serialize one sealed body's plaintext form."""
    data: bytes = body.SerializeToString()
    if len(data) > MAX_RECORD_BYTES:
        raise RecordError("protocol_error", f"a body of {len(data)} bytes")
    return data


def decode_body(data: bytes) -> local_pb2.SealedBody:
    """Parse one sealed body's plaintext form."""
    _check_frame(data, "body")
    body = local_pb2.SealedBody()
    try:
        body.ParseFromString(data)
    except DecodeError as exc:
        raise RecordError("protocol_error", "a body that does not decode") from exc
    if body.WhichOneof("body") is None:
        raise RecordError("protocol_error", "a body with no variant")
    return body


def _check_frame(data: bytes, kind: str) -> None:
    if not data:
        raise RecordError("protocol_error", f"an empty {kind}")
    if len(data) > MAX_RECORD_BYTES:
        raise RecordError("protocol_error", f"a {kind} of {len(data)} bytes")


class Receiver:
    """The receiver's record checks for one connection.

    ``offset`` is the verified offset the connection continues from; a new
    connection starts at 0.
    """

    def __init__(self, *, offer_id: str, size: int, offset: int = 0) -> None:
        self._offer_id = offer_id
        self._size = size
        self._offset = offset

    @property
    def next_offset(self) -> int:
        """The offset the next ``Data`` record must carry."""
        return self._offset

    def check_start(self, record: local_pb2.TransferRecord) -> None:
        """Require a ``Start`` naming the offer this connection was opened for."""
        if record.WhichOneof("record") != "start":
            raise RecordError("protocol_error", "the first record is not Start")
        if record.start.offer_id != self._offer_id:
            raise RecordError("protocol_error", "Start names another offer")

    def check_data(self, body: local_pb2.SealedBody) -> None:
        """Check one ``Data`` body and advance the expected offset."""
        if body.WhichOneof("body") != "data":
            raise RecordError("protocol_error", "a body other than Data")
        offset = body.data.offset
        data = body.data.data
        # The offset is checked before the length and the size: a body at the
        # wrong offset is checksum_mismatch even when its length is wrong too.
        if offset != self._offset:
            raise RecordError("checksum_mismatch", "a Data record at another offset")
        if not data:
            raise RecordError("protocol_error", "an empty Data record")
        if len(data) > BLOCK_SIZE:
            raise RecordError("protocol_error", "a Data record above 65536 bytes")
        if len(data) < BLOCK_SIZE and offset + len(data) != self._size:
            raise RecordError("protocol_error", "a short Data record before the end")
        if offset + len(data) > self._size:
            raise RecordError("size_mismatch", "a Data record past the file's size")
        self._offset = offset + len(data)


class Sender:
    """The sender's record checks and caps for the whole transfer."""

    def __init__(self, *, size: int) -> None:
        self._size = size
        self._acked = 0
        self._sent = 0
        self._bytes = 0
        self._starts = 0
        self._resumes = 0

    @property
    def acked_offset(self) -> int:
        """The highest offset the receiver has confirmed."""
        return self._acked

    @property
    def sent_offset(self) -> int:
        """The end of the highest ``Data`` record sent."""
        return self._sent

    @property
    def resumed(self) -> int:
        """How many resumes the transfer has counted."""
        return self._resumes

    @property
    def bytes_sent(self) -> int:
        """How many bytes of file data the transfer has sent."""
        return self._bytes

    def can_start(self) -> bool:
        """Whether another ``Start`` may be written under the resume cap.

        A connection counts as a resume when its ``Start`` goes out, so a
        stream refused before the ``Start`` never uses up a resume.
        """
        next_resumes = self._resumes + (1 if self._starts else 0)
        return next_resumes <= MAX_RESUMES

    def note_start(self, now: float) -> SenderConnection:
        """Count a written ``Start`` and return the connection's checks."""
        self._starts += 1
        if self._starts > 1:
            self._resumes += 1
        self._check_resumes()
        return SenderConnection(self, now)

    def note_data(self, offset: int, length: int) -> None:
        """Account for one ``Data`` record before it is sent."""
        if self._bytes + length > 2 * self._size + OVER_SEND_BYTES:
            raise RecordError("connection_lost", "the transfer sent too many bytes")
        self._bytes += length
        self._sent = max(self._sent, offset + length)

    def _check_resumes(self) -> None:
        if self._resumes > MAX_RESUMES:
            raise RecordError("connection_lost", "the transfer resumed too often")


class SenderConnection:
    """One connection's sender checks: ``Ready``, ``Ack``, ``Done`` and the cap."""

    def __init__(self, transfer: Sender, now: float) -> None:
        self._transfer = transfer
        self._started = now
        self._bytes = 0
        self._acks = 0
        self._end_sent = False

    def note_data(self, offset: int, length: int) -> None:
        """Account for one ``Data`` record on this connection."""
        self._transfer.note_data(offset, length)
        self._bytes += length

    def check_ready(self, offset: int) -> None:
        """Check a ``Ready`` offset and record it as the acknowledged offset."""
        if offset != self._transfer._size and offset % BLOCK_SIZE != 0:
            raise RecordError("protocol_error", "Ready is off a block boundary")
        if offset < self._transfer.acked_offset:
            raise RecordError(
                "protocol_error", "Ready is below the acknowledged offset"
            )
        if offset > min(self._transfer.sent_offset, self._transfer._size):
            raise RecordError("protocol_error", "Ready is above the sent offset")
        self._transfer._acked = offset

    def check_ack(self, offset: int, now: float) -> None:
        """Check an ``Ack`` offset and the connection's Ack cap."""
        if offset <= self._transfer.acked_offset:
            raise RecordError("protocol_error", "Ack does not advance the offset")
        if offset > self._transfer.sent_offset:
            raise RecordError("protocol_error", "Ack acknowledges unsent bytes")
        if self._acks + 1 > self._ack_cap(now):
            raise RecordError("protocol_error", "too many Acks on one connection")
        self._acks += 1
        self._transfer._acked = offset

    def note_end(self) -> None:
        """Record that the sender wrote ``End``."""
        self._end_sent = True

    def check_done(self, body: local_pb2.SealedBody) -> None:
        """Require a ``Done`` that follows the sender's ``End`` of the whole file."""
        if body.WhichOneof("body") != "done":
            raise RecordError("protocol_error", "a body other than Done")
        if not self._end_sent:
            raise RecordError("protocol_error", "Done before End")
        if self._transfer.sent_offset < self._transfer._size:
            raise RecordError("protocol_error", "Done before the whole file was sent")

    def _ack_cap(self, now: float) -> int:
        seconds = max(0.0, now - self._started)
        return self._bytes // ACK_BYTES + int(seconds // ACK_SECONDS) + 2


class AckSchedule:
    """When the receiver sends an Ack on one connection."""

    def __init__(self, *, now: float, offset: int = 0) -> None:
        self._acked = offset
        self._marker = now

    @property
    def deadline(self) -> float:
        """When a risen offset is next acknowledged."""
        return self._marker + ACK_SECONDS

    def defer(self, now: float) -> None:
        """Move the Ack check one interval on, as a tick that sent nothing does."""
        self._marker = now

    def on_written(self, *, now: float, offset: int) -> bool:
        """Decide an Ack after a write; True once the offset is recorded."""
        if offset <= self._acked:
            return False
        if offset - self._acked >= ACK_BYTES or now - self._marker >= ACK_SECONDS:
            self._record(now, offset)
            return True
        return False

    def on_end(self, *, now: float, offset: int) -> bool:
        """Decide the Ack after the last byte; True once the offset is recorded."""
        if offset <= self._acked:
            return False
        self._record(now, offset)
        return True

    def _record(self, now: float, offset: int) -> None:
        self._acked = offset
        self._marker = now
