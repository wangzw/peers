"""Tests of the transfer records and the rules each side enforces."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from peers._localpb import local_pb2
from peers._transfer import _records
from peers._transfer._records import (
    AckSchedule,
    Receiver,
    RecordError,
    Sender,
    decode_body,
    decode_record,
    encode_body,
    encode_record,
)

OFFER_ID = "7c1e5f2a-0000-4000-8000-000000000000"
BLOCK = 65_536


def start_record(offer_id: str = OFFER_ID) -> local_pb2.TransferRecord:
    return local_pb2.TransferRecord(
        start=local_pb2.TransferStart(
            offer_id=offer_id, token=b"t" * 32, nonce=b"n" * 16
        )
    )


def data_body(offset: int, data: bytes) -> local_pb2.SealedBody:
    return local_pb2.SealedBody(data=local_pb2.TransferData(offset=offset, data=data))


def ack_body(offset: int) -> local_pb2.SealedBody:
    return local_pb2.SealedBody(ack=local_pb2.TransferAck(offset=offset))


def done_body() -> local_pb2.SealedBody:
    return local_pb2.SealedBody(done=local_pb2.TransferDone())


def receiver(size: int) -> Receiver:
    rules = Receiver(offer_id=OFFER_ID, size=size)
    rules.check_start(start_record())
    return rules


def refuse(reason: str, call: Callable[..., Any], *args: Any, **kwargs: Any) -> None:
    with pytest.raises(RecordError) as raised:
        call(*args, **kwargs)
    assert raised.value.reason == reason


def test_a_record_and_a_body_round_trip() -> None:
    record = start_record()
    decoded = decode_record(encode_record(record))
    assert decoded.start.offer_id == OFFER_ID
    assert decoded.start.token == b"t" * 32
    assert decoded.start.nonce == b"n" * 16

    body = data_body(0, b"x" * BLOCK)
    plain = encode_body(body)
    assert decode_body(plain).data.data == b"x" * BLOCK


def test_a_record_and_a_body_at_the_size_limit_are_accepted() -> None:
    payload = b"x" * (_records.MAX_RECORD_BYTES - 4)
    record = local_pb2.TransferRecord(sealed=payload)
    encoded = encode_record(record)
    assert len(encoded) == _records.MAX_RECORD_BYTES
    assert decode_record(encoded).sealed == payload

    data = local_pb2.TransferData(offset=0, data=b"x" * (_records.MAX_RECORD_BYTES - 8))
    body = local_pb2.SealedBody(data=data)
    plain = encode_body(body)
    assert len(plain) == _records.MAX_RECORD_BYTES
    assert decode_body(plain).data.data == data.data


def test_a_record_and_a_body_one_byte_over_the_size_limit_are_refused() -> None:
    payload = b"x" * (_records.MAX_RECORD_BYTES - 3)
    record = local_pb2.TransferRecord(sealed=payload)
    assert len(record.SerializeToString()) == _records.MAX_RECORD_BYTES + 1
    refuse("protocol_error", encode_record, record)
    refuse("protocol_error", decode_record, record.SerializeToString())

    data = local_pb2.TransferData(offset=0, data=b"x" * (_records.MAX_RECORD_BYTES - 7))
    body = local_pb2.SealedBody(data=data)
    assert len(body.SerializeToString()) == _records.MAX_RECORD_BYTES + 1
    refuse("protocol_error", encode_body, body)
    refuse("protocol_error", decode_body, body.SerializeToString())


def test_a_truncated_record_or_body_is_refused() -> None:
    refuse("protocol_error", decode_record, b"\x0a\x05ab")
    refuse("protocol_error", decode_body, b"\x0a\x05ab")


def test_a_record_or_body_with_no_variant_is_refused() -> None:
    refuse("protocol_error", decode_record, b"")
    refuse(
        "protocol_error", decode_record, local_pb2.TransferRecord().SerializeToString()
    )
    refuse("protocol_error", decode_body, b"")
    refuse("protocol_error", decode_body, local_pb2.SealedBody().SerializeToString())
    refuse("protocol_error", decode_record, b"\x28\x01")
    refuse("protocol_error", decode_body, b"\x38\x01")


def test_a_body_other_than_data_is_refused() -> None:
    rules = receiver(BLOCK)
    refuse("protocol_error", rules.check_data, ack_body(0))


def test_start_must_name_the_opened_offer() -> None:
    rules = Receiver(offer_id=OFFER_ID, size=10)
    refuse(
        "protocol_error",
        rules.check_start,
        start_record("00000000-0000-4000-8000-000000000000"),
    )
    refuse("protocol_error", rules.check_start, local_pb2.TransferRecord(sealed=b"x"))
    rules.check_start(start_record())


def test_a_data_record_of_65536_bytes_is_accepted_at_each_step() -> None:
    rules = receiver(BLOCK * 2)
    rules.check_data(data_body(0, b"a" * BLOCK))
    assert rules.next_offset == BLOCK
    rules.check_data(data_body(BLOCK, b"b" * BLOCK))
    assert rules.next_offset == BLOCK * 2


def test_a_short_data_record_before_the_end_is_protocol_error() -> None:
    rules = receiver(BLOCK * 2)
    refuse("protocol_error", rules.check_data, data_body(0, b"a" * (BLOCK - 1)))
    refuse("protocol_error", rules.check_data, data_body(0, b"a" * (BLOCK + 1)))
    refuse("protocol_error", rules.check_data, data_body(0, b""))


def test_a_short_final_data_record_is_accepted() -> None:
    size = 100_000
    rules = receiver(size)
    rules.check_data(data_body(0, b"a" * BLOCK))
    rules.check_data(data_body(BLOCK, b"b" * (size - BLOCK)))
    assert rules.next_offset == size


def test_a_resumed_connection_starts_at_the_verified_offset() -> None:
    rules = Receiver(offer_id=OFFER_ID, size=BLOCK * 2, offset=BLOCK)
    assert rules.next_offset == BLOCK
    refuse("checksum_mismatch", rules.check_data, data_body(0, b"a" * BLOCK))
    rules.check_data(data_body(BLOCK, b"b" * BLOCK))
    assert rules.next_offset == BLOCK * 2


def test_data_past_the_size_ends_size_mismatch_before_writing() -> None:
    rules = receiver(BLOCK * 2 - 1)
    rules.check_data(data_body(0, b"a" * BLOCK))
    refuse("size_mismatch", rules.check_data, data_body(BLOCK, b"b" * BLOCK))
    assert rules.next_offset == BLOCK

    exact = receiver(BLOCK * 2)
    exact.check_data(data_body(0, b"a" * BLOCK))
    exact.check_data(data_body(BLOCK, b"b" * BLOCK))
    assert exact.next_offset == BLOCK * 2


def test_data_at_another_offset_ends_checksum_mismatch() -> None:
    rules = receiver(BLOCK * 2)
    refuse("checksum_mismatch", rules.check_data, data_body(BLOCK, b"a" * BLOCK))
    assert rules.next_offset == 0


def test_a_body_wrong_in_offset_and_length_ends_checksum_mismatch() -> None:
    rules = receiver(BLOCK * 2)
    refuse("checksum_mismatch", rules.check_data, data_body(BLOCK, b"a" * (BLOCK + 1)))
    refuse("checksum_mismatch", rules.check_data, data_body(BLOCK, b"a" * (BLOCK - 1)))
    refuse("checksum_mismatch", rules.check_data, data_body(BLOCK, b""))

    short = receiver(BLOCK - 1)
    refuse("checksum_mismatch", short.check_data, data_body(BLOCK, b"a" * BLOCK))


def test_a_body_wrong_in_length_and_size_ends_protocol_error_first() -> None:
    rules = receiver(BLOCK - 2)
    refuse("protocol_error", rules.check_data, data_body(0, b"a" * (BLOCK - 1)))
    refuse("size_mismatch", receiver(BLOCK - 1).check_data, data_body(0, b"a" * BLOCK))


def test_ready_at_the_bounds_is_accepted_and_outside_is_refused() -> None:
    sender = Sender(size=BLOCK * 2)
    connection = sender.note_start(now=0.0)
    connection.note_data(0, BLOCK)

    connection.check_ready(0)
    assert sender.acked_offset == 0
    connection.check_ready(BLOCK)
    assert sender.acked_offset == BLOCK

    refuse("protocol_error", connection.check_ready, BLOCK * 2)
    refuse("protocol_error", connection.check_ready, 0)

    sender.note_data(BLOCK, BLOCK)
    connection.check_ready(BLOCK * 2)


def test_ready_off_a_block_boundary_is_refused_unless_it_ends_the_file() -> None:
    sender = Sender(size=100_000)
    connection = sender.note_start(now=0.0)
    connection.note_data(0, 100_000)
    refuse("protocol_error", connection.check_ready, 50_000)
    connection.check_ready(100_000)


def test_ack_must_advance_the_offset_and_not_exceed_the_sent_offset() -> None:
    sender = Sender(size=BLOCK * 2)
    connection = sender.note_start(now=0.0)
    connection.note_data(0, BLOCK)

    refuse("protocol_error", connection.check_ack, 0, 0.0)
    refuse("protocol_error", connection.check_ack, BLOCK + 1, 0.0)
    connection.check_ack(BLOCK, 0.0)
    assert sender.acked_offset == BLOCK
    refuse("protocol_error", connection.check_ack, BLOCK, 0.0)


def test_the_ack_cap_grows_with_bytes_sent_and_time_open() -> None:
    sender = Sender(size=BLOCK * 4096)
    connection = sender.note_start(now=0.0)
    connection.note_data(0, 3)

    connection.check_ack(1, 0.0)
    connection.check_ack(2, 0.0)
    refuse("protocol_error", connection.check_ack, 3, 0.0)

    connection.note_data(0, 4 << 20)
    connection.check_ack(3, 0.0)
    refuse("protocol_error", connection.check_ack, 4, 0.0)

    timed_sender = Sender(size=BLOCK * 4096)
    timed = timed_sender.note_start(now=0.0)
    timed.note_data(0, 3)
    timed.check_ack(1, 0.0)
    timed.check_ack(2, 0.0)
    refuse("protocol_error", timed.check_ack, 3, 0.0)
    timed.check_ack(3, 10.0)
    refuse("protocol_error", timed.check_ack, 4, 10.0)


def test_done_before_end_is_refused() -> None:
    sender = Sender(size=BLOCK)
    connection = sender.note_start(now=0.0)
    refuse("protocol_error", connection.check_done, done_body())
    connection.note_data(0, BLOCK)
    connection.note_end()
    connection.check_done(done_body())
    refuse("protocol_error", connection.check_done, ack_body(0))


def test_done_before_the_whole_file_is_refused() -> None:
    sender = Sender(size=BLOCK)
    connection = sender.note_start(now=0.0)
    connection.note_data(0, BLOCK - 1)
    connection.note_end()
    refuse("protocol_error", connection.check_done, done_body())

    complete = Sender(size=BLOCK)
    sent = complete.note_start(now=0.0)
    sent.note_data(0, BLOCK)
    sent.note_end()
    sent.check_done(done_body())


def test_the_resume_cap_counts_written_starts_only() -> None:
    sender = Sender(size=BLOCK)
    for _ in range(_records.MAX_RESUMES + 1):
        assert sender.can_start()
        sender.note_start(now=0.0)
    assert sender.resumed == _records.MAX_RESUMES
    assert not sender.can_start()
    refuse("connection_lost", sender.note_start, 0.0)


def test_the_byte_cap_is_twice_the_size_plus_64_mib() -> None:
    size = 32 << 20
    cap = 2 * size + (64 << 20)
    sender = Sender(size=size)
    for _ in range(cap // BLOCK):
        sender.note_data(0, BLOCK)
    assert sender.bytes_sent == cap
    refuse("connection_lost", sender.note_data, 0, 1)


def test_the_ack_schedule_acknowledges_each_four_mib_once() -> None:
    schedule = AckSchedule(now=0.0, offset=0)
    assert not schedule.on_written(now=0.0, offset=(4 << 20) - 1)
    assert schedule.on_written(now=0.0, offset=4 << 20)
    assert not schedule.on_written(now=0.0, offset=4 << 20)


def test_the_ack_schedule_acknowledges_ten_seconds_after_a_rise() -> None:
    schedule = AckSchedule(now=0.0, offset=0)
    assert not schedule.on_written(now=5.0, offset=1000)
    assert schedule.on_written(now=10.0, offset=1000)
    assert not schedule.on_written(now=19.9, offset=2000)
    assert schedule.on_written(now=20.0, offset=2000)
    assert not schedule.on_written(now=30.0, offset=2000)


def test_the_ack_schedule_acknowledges_after_the_last_byte_once() -> None:
    schedule = AckSchedule(now=0.0, offset=0)
    assert schedule.on_end(now=1.0, offset=BLOCK)
    assert not schedule.on_end(now=2.0, offset=BLOCK)
    assert not schedule.on_written(now=3.0, offset=BLOCK)
