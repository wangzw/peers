"""Tests of the offer check, the offer-id rule and the reply rules."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from peers._localpb import local_pb2
from peers._transfer._offercheck import (
    MAX_SIZE,
    bytes_text,
    check_offer,
    check_reply,
    component_rule,
    valid_offer_id,
)

FINGERPRINT = "ab" * 32
OFFER_ID = "12345678-1234-4234-8234-123456789abc"


def valid_message() -> local_pb2.FileMessage:
    m = local_pb2.FileMessage(offer_id=OFFER_ID)
    m.offer.path = "/home/u/report.pdf"
    m.offer.real_path = "/home/u/report.pdf"
    m.offer.name = "report.pdf"
    m.offer.path_type = "file"
    m.offer.size = 10
    m.offer.sha256 = "ab" * 32
    m.offer.mode = 0o640
    m.offer.owner.uid = 1000
    m.offer.owner.name = "u"
    m.offer.modified = "2026-12-14T00:00:00Z"
    m.offer.delivery = "inline"
    m.offer.note = ""
    m.offer.media_type = "application/pdf"
    return m


def test_a_valid_offer_passes() -> None:
    assert check_offer(valid_message(), FINGERPRINT) is None


def test_the_offer_kind_must_be_present() -> None:
    m = local_pb2.FileMessage(offer_id=OFFER_ID)
    assert check_offer(m, FINGERPRINT) == "kind"


def test_the_fingerprint_must_be_full() -> None:
    assert check_offer(valid_message(), "ab" * 8) == "sender_unique_address"
    assert check_offer(valid_message(), "AB" * 32) == "sender_unique_address"


@pytest.mark.parametrize(
    ("edit", "want"),
    [
        (lambda m: setattr(m, "offer_id", OFFER_ID.upper()), "offer_id"),
        (lambda m: setattr(m, "offer_id", OFFER_ID.replace("-", "")), "offer_id"),
        (lambda m: setattr(m.offer, "path", "relative"), "path"),
        (lambda m: setattr(m.offer, "path", "/"), "name"),
        (lambda m: setattr(m.offer, "real_path", "relative"), "real_path"),
        (lambda m: setattr(m.offer, "name", ""), "name"),
        (lambda m: setattr(m.offer, "name", "other.pdf"), "name"),
        (lambda m: setattr(m.offer, "name", "report\\pdf"), "name"),
        (lambda m: setattr(m.offer, "name", "report\x01pdf"), "name"),
        (lambda m: setattr(m.offer, "note", "a" * 4097), "note"),
        (lambda m: setattr(m.offer.owner, "name", "a" * 257), "owner.name"),
        (lambda m: setattr(m.offer, "media_type", "pdf"), "media_type"),
        (lambda m: setattr(m.offer, "media_type", "a/b/c"), "media_type"),
        (lambda m: setattr(m.offer, "media_type", "/pdf"), "media_type"),
        (lambda m: setattr(m.offer, "mode", 0o10000), "mode"),
        (lambda m: setattr(m.offer, "modified", "2026-12-14 00:00:00"), "modified"),
        (lambda m: setattr(m.offer, "modified", "2026-13-14T00:00:00Z"), "modified"),
        (lambda m: setattr(m.offer, "path_type", "dir"), "path_type"),
        (lambda m: setattr(m.offer, "sha256", "AB" * 32), "sha256"),
        (lambda m: setattr(m.offer, "sha256", "ab"), "sha256"),
        (lambda m: setattr(m.offer, "delivery", "channel"), "delivery"),
        (lambda m: setattr(m.offer, "delivery", "stream"), "delivery"),
    ],
)
def test_one_failing_member_per_row(
    edit: Callable[[local_pb2.FileMessage], None], want: str
) -> None:
    m = valid_message()
    edit(m)
    assert check_offer(m, FINGERPRINT) == want


def test_a_size_above_the_safe_integer_is_refused() -> None:
    m = valid_message()
    m.offer.size = MAX_SIZE
    m.offer.delivery = "channel"
    m.offer.key = b"k" * 32
    assert check_offer(m, FINGERPRINT) is None
    m.offer.size = MAX_SIZE + 1
    assert check_offer(m, FINGERPRINT) == "size"


def test_the_delivery_boundary() -> None:
    m = valid_message()
    m.offer.size = 750_000
    m.offer.delivery = "inline"
    assert check_offer(m, FINGERPRINT) is None
    m.offer.size = 750_001
    m.offer.delivery = "channel"
    m.offer.key = b"k" * 32
    assert check_offer(m, FINGERPRINT) is None
    m.offer.delivery = "inline"
    assert check_offer(m, FINGERPRINT) == "delivery"


def test_the_key_is_exactly_for_channel() -> None:
    m = valid_message()
    m.offer.key = b"k" * 32
    assert check_offer(m, FINGERPRINT) == "key"
    m = valid_message()
    m.offer.size = 750_001
    m.offer.delivery = "channel"
    assert check_offer(m, FINGERPRINT) == "key"
    m.offer.key = b"k" * 31
    assert check_offer(m, FINGERPRINT) == "key"


def test_the_path_length_boundary() -> None:
    m = valid_message()
    directory = "/d" * 1920
    m.offer.path = directory + "/" + "a" * 255
    m.offer.real_path = m.offer.path
    m.offer.name = "a" * 255
    assert len(m.offer.path.encode()) == 4096
    assert check_offer(m, FINGERPRINT) is None
    m.offer.path = "/d" * 1921 + "/" + "a" * 254
    assert len(m.offer.path.encode()) == 4097
    assert check_offer(m, FINGERPRINT) == "path"


def test_the_note_owner_and_media_type_boundaries() -> None:
    m = valid_message()
    m.offer.note = "a" * 4096
    m.offer.owner.name = "b" * 256
    m.offer.media_type = "a" * 63 + "/" + "b" * 63
    assert check_offer(m, FINGERPRINT) is None
    m.offer.media_type = "a" * 63 + "/" + "b" * 64
    assert check_offer(m, FINGERPRINT) == "media_type"


def test_exact_bytes_members() -> None:
    m = valid_message()
    m.offer.path = "/home/u/report�"
    m.offer.path_bytes = b"/home/u/report\xff"
    m.offer.real_path = "/home/u/report�"
    m.offer.real_path_bytes = b"/home/u/report\xff"
    m.offer.name = "report�"
    m.offer.name_bytes = b"report\xff"
    assert check_offer(m, FINGERPRINT) is None
    m.offer.path_bytes = b"/home/u/other\xff"
    assert check_offer(m, FINGERPRINT) == "path"


def test_bytes_text_replaces_each_invalid_byte() -> None:
    assert bytes_text(b"a\xffb") == "a�b"
    assert bytes_text(b"\xe2\x82") == "��"
    assert bytes_text("é".encode()) == "é"


def test_exact_bytes_carry_the_size_limits() -> None:
    m = valid_message()
    raw = b"\xff" * 255
    m.offer.name_bytes = raw
    m.offer.name = bytes_text(raw)
    m.offer.path_bytes = b"/" + raw
    m.offer.path = "/" + bytes_text(raw)
    m.offer.real_path_bytes = b"/" + raw
    m.offer.real_path = "/" + bytes_text(raw)
    assert check_offer(m, FINGERPRINT) is None
    raw = b"\xff" * 256
    m.offer.name_bytes = raw
    m.offer.name = bytes_text(raw)
    m.offer.path_bytes = b"/" + raw
    m.offer.path = "/" + bytes_text(raw)
    m.offer.real_path_bytes = b"/" + raw
    m.offer.real_path = "/" + bytes_text(raw)
    assert check_offer(m, FINGERPRINT) == "name"


def test_valid_utf8_in_member_bytes_is_refused() -> None:
    m = valid_message()
    m.offer.path_bytes = b"/home/u/report.pdf"
    assert check_offer(m, FINGERPRINT) == "path"


def test_the_component_rule() -> None:
    assert component_rule("report.pdf") is None
    assert component_rule("") == "it is empty"
    assert component_rule(".") == "it is a directory reference"
    assert component_rule("..") == "it is a directory reference"
    assert component_rule("a/b") == "it contains a slash"
    assert component_rule("a\\b") == "it contains a backslash or a control character"
    assert component_rule("a\x00b") == (
        "it contains a backslash or a control character"
    )
    assert component_rule("a" * 255) is None
    assert component_rule("a" * 256) == "it is longer than 255 bytes"
    assert component_rule("é" * 128) == "it is longer than 255 bytes"
    assert component_rule("\n" + "a" * 300) == (
        "it contains a backslash or a control character"
    )


def test_valid_offer_id() -> None:
    assert valid_offer_id(OFFER_ID) is True
    assert valid_offer_id("12345678-1234-1234-8234-123456789abc") is True
    assert valid_offer_id(OFFER_ID.upper()) is False
    assert valid_offer_id(OFFER_ID.replace("-", "")) is False
    assert valid_offer_id("") is False


def decline(reason: str, note: str = "") -> local_pb2.FileMessage:
    m = local_pb2.FileMessage(offer_id=OFFER_ID)
    m.decline.reason = reason
    m.decline.note = note
    return m


def result(
    outcome: str, reason: str = "", warning: bool = False
) -> local_pb2.FileMessage:
    m = local_pb2.FileMessage(offer_id=OFFER_ID)
    m.result.outcome = outcome
    m.result.reason = reason
    m.result.security_warning = warning
    return m


def test_valid_replies_pass() -> None:
    assert check_reply(decline("declined", "not now")) is True
    assert check_reply(decline("busy")) is False
    assert check_reply(result("completed")) is True
    assert check_reply(result("failed", "token_rejected", warning=True)) is True
    assert check_reply(result("failed", "source_changed")) is True
    assert check_reply(result("expired", "expired")) is True
    assert check_reply(result("cancelled", "cancelled")) is True


def test_invalid_replies_are_refused() -> None:
    assert check_reply(decline("unknown")) is False
    assert check_reply(decline("declined", "a" * 4097)) is False
    assert check_reply(result("completed", "token_rejected")) is False
    assert check_reply(result("expired", "cancelled")) is False
    assert check_reply(result("cancelled", "expired")) is False
    assert check_reply(result("failed", "expired")) is False
    assert check_reply(result("failed", "cancelled")) is False
    assert check_reply(result("failed", "unknown")) is False
    assert check_reply(result("failed", "connection_lost", warning=True)) is False
    assert check_reply(result("unknown")) is False
    assert check_reply(local_pb2.FileMessage(offer_id=OFFER_ID)) is False
    bad_id = decline("declined")
    bad_id.offer_id = "not-a-uuid"
    assert check_reply(bad_id) is False
