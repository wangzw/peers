"""Tests of the file-transfer sealing against the shared known-answer vectors."""

from __future__ import annotations

import json
from array import array
from pathlib import Path
from typing import Any

import pytest

from peers._localpb import local_pb2
from peers._transfer import _records, _seal

VECTOR_PATH = (
    Path(__file__).resolve().parents[4]
    / "test"
    / "conformance"
    / "testdata"
    / "file-transfer-sealing.json"
)

SENDER = _seal.DIRECTION_SENDER
RECEIVER = _seal.DIRECTION_RECEIVER
OFFER_ID = "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47"
OTHER_OFFER_ID = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d"
START_NONCE = bytes(range(0x41, 0x51))
READY_NONCE = bytes(range(0x51, 0x61))
SENDER_PRIVATE = bytes(range(0x01, 0x21))
RECEIVER_PRIVATE = bytes(range(0x21, 0x41))


def load_vectors() -> list[dict[str, Any]]:
    data: list[dict[str, Any]] = json.loads(VECTOR_PATH.read_text(encoding="utf-8"))
    return data


def vectors(kind: str) -> list[dict[str, Any]]:
    return [entry for entry in load_vectors() if entry["kind"] == kind]


def vector_id(entry: dict[str, Any]) -> str:
    return str(entry["name"])


def secret_of(entry: dict[str, Any]) -> bytes:
    key = _seal.EphemeralKey.from_private_bytes(bytes.fromhex(entry["own_private_hex"]))
    try:
        return key.shared_secret(bytes.fromhex(entry["other_public_hex"]))
    finally:
        key.close()


def direction_of(entry: dict[str, Any]) -> int:
    return SENDER if entry["sender"] else RECEIVER


def receiver_session() -> _seal.SealSession:
    sender = _seal.EphemeralKey.from_private_bytes(SENDER_PRIVATE)
    receiver = _seal.EphemeralKey.from_private_bytes(RECEIVER_PRIVATE)
    secret = receiver.shared_secret(sender.public_bytes)
    sender.close()
    receiver.close()
    return _seal.SealSession(secret, OFFER_ID, START_NONCE, READY_NONCE, sender=False)


def body_of(data: bytes) -> local_pb2.SealedBody:
    return local_pb2.SealedBody(data=local_pb2.TransferData(offset=0, data=data))


def session_of(entry: dict[str, Any], *, sender: bool) -> _seal.SealSession:
    return _seal.SealSession(
        secret_of(entry),
        entry["offer_id"],
        bytes.fromhex(entry["start_nonce_hex"]),
        bytes.fromhex(entry["ready_nonce_hex"]),
        sender=sender,
    )


def advance(session: _seal.SealSession, count: int) -> None:
    """Seal *count* valid bodies, so the session's next counter is *count*."""
    for _ in range(count):
        session.seal_body(_ack_body(1))


def _ack_body(offset: int) -> local_pb2.SealedBody:
    return local_pb2.SealedBody(ack=local_pb2.TransferAck(offset=offset))


@pytest.mark.parametrize("entry", vectors("seal"), ids=vector_id)
def test_a_seal_vector_matches_the_shared_answers(entry: dict[str, Any]) -> None:
    session = session_of(entry, sender=entry["sender"])
    try:
        advance(session, entry["counter"])
        plain = bytes.fromhex(entry["body_hex"])
        body = _records.decode_body(plain)
        record = session.seal_record(body)
        assert record.hex() == entry["record_hex"]
        assert len(record) == entry["record_bytes"]
        assert _records.decode_record(record).sealed.hex() == entry["sealed_hex"]
        key = _seal.derive_key(
            secret_of(entry),
            entry["offer_id"],
            bytes.fromhex(entry["start_nonce_hex"]),
            bytes.fromhex(entry["ready_nonce_hex"]),
            direction_of(entry),
        )
        assert key.hex() == entry["key_hex"]
    finally:
        session.close()


@pytest.mark.parametrize("entry", vectors("open"), ids=vector_id)
def test_an_open_vector_ends_the_way_the_file_says(entry: dict[str, Any]) -> None:
    sealed = bytes.fromhex(entry["sealed_hex"])
    session = session_of(entry, sender=not entry["sender"])
    try:
        if entry["counter"]:
            # The session's counter is its connection's receive order, so a
            # vector at another counter needs that many valid bodies first.
            sender = session_of(entry, sender=entry["sender"])
            try:
                for _ in range(entry["counter"]):
                    session.open_body(sender.seal_body(_ack_body(1)))
            finally:
                sender.close()
        if entry["ok"]:
            plain = session.open_body(sealed)
            assert plain.SerializeToString().hex() == entry["body_hex"]
        else:
            with pytest.raises(_seal.NotAuthentic):
                session.open_body(sealed)
    finally:
        session.close()


def test_the_vector_file_holds_the_four_must_fail_cases() -> None:
    names = {entry["name"] for entry in vectors("open") if not entry["ok"]}
    assert names == {
        "tampered-ciphertext",
        "wrong-counter",
        "wrong-direction",
        "wrong-offer-id",
    }


def test_the_vector_file_holds_every_expected_seal_case() -> None:
    names = {entry["name"] for entry in vectors("seal")}
    assert names == {
        "sender-first-block",
        "receiver-resume-zero",
        "sender-final-short-block",
        "receiver-resume-mid",
        "receiver-ack",
        "sender-end",
        "sealed-record-at-the-size-bound",
    }


def test_the_vector_file_holds_only_known_kinds() -> None:
    kinds = {entry["kind"] for entry in load_vectors()}
    assert kinds <= {"seal", "open"}
    seen: set[str] = set()
    for entry in load_vectors():
        if entry["kind"] not in ("seal", "open"):
            pytest.fail(f"unknown vector kind {entry['kind']!r}")
        seen.add(entry["name"])
    assert len(seen) == len(load_vectors())


def test_a_session_seals_and_opens_both_directions() -> None:
    sender_key = _seal.EphemeralKey.from_private_bytes(SENDER_PRIVATE)
    receiver_key = _seal.EphemeralKey.from_private_bytes(RECEIVER_PRIVATE)
    secret = sender_key.shared_secret(receiver_key.public_bytes)
    sender = _seal.SealSession(secret, OFFER_ID, START_NONCE, READY_NONCE, sender=True)
    receiver = _seal.SealSession(
        secret, OFFER_ID, START_NONCE, READY_NONCE, sender=False
    )
    try:
        body = body_of(b"a" * 65_536)
        record = sender.seal_record(body)
        opened = receiver.open_record(record)
        assert opened.data.data == b"a" * 65_536

        ack = local_pb2.SealedBody(ack=local_pb2.TransferAck(offset=65_536))
        back = receiver.seal_record(ack)
        assert sender.open_record(back).ack.offset == 65_536
    finally:
        sender.close()
        receiver.close()
        sender_key.close()
        receiver_key.close()


def test_a_tampered_byte_does_not_authenticate() -> None:
    key = _seal.derive_key(b"\x00" * 32, OFFER_ID, START_NONCE, READY_NONCE, SENDER)
    sealed = bytearray(_seal.seal_bytes(key, OFFER_ID, SENDER, 0, b"hello"))
    sealed[0] ^= 0x01
    with pytest.raises(_seal.NotAuthentic):
        _seal.open_bytes(key, OFFER_ID, SENDER, 0, bytes(sealed))


def test_a_body_at_another_counter_does_not_authenticate() -> None:
    key = _seal.derive_key(b"\x00" * 32, OFFER_ID, START_NONCE, READY_NONCE, SENDER)
    sealed = _seal.seal_bytes(key, OFFER_ID, SENDER, 0, b"hello")
    with pytest.raises(_seal.NotAuthentic):
        _seal.open_bytes(key, OFFER_ID, SENDER, 1, sealed)


def test_a_short_ciphertext_does_not_authenticate() -> None:
    key = _seal.derive_key(b"\x00" * 32, OFFER_ID, START_NONCE, READY_NONCE, SENDER)
    for length in (0, 15):
        with pytest.raises(_seal.NotAuthentic):
            _seal.open_bytes(key, OFFER_ID, SENDER, 0, b"\x00" * length)
    session = receiver_session()
    try:
        with pytest.raises(_seal.NotAuthentic):
            session.open_body(b"\x00" * 15)
    finally:
        session.close()


def test_a_key_of_the_wrong_length_is_refused() -> None:
    key = _seal.derive_key(b"\x00" * 32, OFFER_ID, START_NONCE, READY_NONCE, SENDER)
    sealed = _seal.seal_bytes(key, OFFER_ID, SENDER, 0, b"hello")
    for length in (0, 31, 33):
        wrong = b"\x00" * length
        with pytest.raises(ValueError):
            _seal.seal_bytes(wrong, OFFER_ID, SENDER, 0, b"hello")
        with pytest.raises(ValueError):
            _seal.open_bytes(wrong, OFFER_ID, SENDER, 0, sealed)
    with pytest.raises(ValueError):
        _seal.open_bytes(b"\x00" * 31, OFFER_ID, SENDER, 0, b"")


def test_a_key_that_is_not_bytes_like_is_refused() -> None:
    bad: Any = "k" * 32
    with pytest.raises(TypeError):
        _seal.seal_bytes(bad, OFFER_ID, SENDER, 0, b"hello")
    with pytest.raises(TypeError):
        _seal.open_bytes(bad, OFFER_ID, SENDER, 0, b"hello")


def test_a_decryption_input_error_is_re_raised(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from nacl import bindings
    from nacl.exceptions import ValueError as NaclValueError

    def fail(*args: object) -> bytes:
        raise NaclValueError("bad input")

    monkeypatch.setattr(bindings, "crypto_aead_chacha20poly1305_ietf_decrypt", fail)
    key = _seal.derive_key(b"\x00" * 32, OFFER_ID, START_NONCE, READY_NONCE, SENDER)
    with pytest.raises(NaclValueError):
        _seal.open_bytes(key, OFFER_ID, SENDER, 0, b"\x00" * 16)
    session = receiver_session()
    try:
        with pytest.raises(NaclValueError):
            session.open_body(b"\x00" * 16)
    finally:
        session.close()


def test_bytes_like_inputs_are_accepted() -> None:
    key = _seal.derive_key(b"\x00" * 32, OFFER_ID, START_NONCE, READY_NONCE, SENDER)
    sealed = _seal.seal_bytes(bytearray(key), OFFER_ID, SENDER, 0, memoryview(b"hello"))
    assert (
        _seal.open_bytes(memoryview(key), OFFER_ID, SENDER, 0, bytearray(sealed))
        == b"hello"
    )
    ephemeral = _seal.EphemeralKey.from_private_bytes(bytearray(SENDER_PRIVATE))
    try:
        secret = ephemeral.shared_secret(memoryview(ephemeral.public_bytes))
        assert len(secret) == _seal.KEY_BYTES
    finally:
        ephemeral.close()


def test_another_direction_or_offer_id_does_not_authenticate() -> None:
    key = _seal.derive_key(b"\x00" * 32, OFFER_ID, START_NONCE, READY_NONCE, SENDER)
    sealed = _seal.seal_bytes(key, OFFER_ID, SENDER, 0, b"hello")

    other = _seal.derive_key(b"\x00" * 32, OFFER_ID, START_NONCE, READY_NONCE, RECEIVER)
    with pytest.raises(_seal.NotAuthentic):
        _seal.open_bytes(other, OFFER_ID, RECEIVER, 0, sealed)

    other_id = _seal.derive_key(
        b"\x00" * 32, OTHER_OFFER_ID, START_NONCE, READY_NONCE, SENDER
    )
    with pytest.raises(_seal.NotAuthentic):
        _seal.open_bytes(other_id, OTHER_OFFER_ID, SENDER, 0, sealed)


def test_an_all_zero_or_malformed_public_key_is_refused() -> None:
    key = _seal.EphemeralKey.from_private_bytes(SENDER_PRIVATE)
    try:
        with pytest.raises(_seal.BadKey):
            key.shared_secret(b"\x00" * 32)
        with pytest.raises(_seal.BadKey):
            key.shared_secret(b"\x01" * 31)
    finally:
        key.close()


def test_a_low_order_public_key_is_refused() -> None:
    key = _seal.EphemeralKey.from_private_bytes(SENDER_PRIVATE)
    try:
        low_order = bytes.fromhex(
            "e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800"
        )
        with pytest.raises(_seal.BadKey):
            key.shared_secret(low_order)
    finally:
        key.close()


def test_a_malformed_private_key_is_refused() -> None:
    for raw in (b"", b"\x01" * 31, b"\x01" * 33):
        with pytest.raises(_seal.BadKey) as raised:
            _seal.EphemeralKey.from_private_bytes(raw)
        assert raised.value.reason == "protocol_error"


def test_an_all_zero_shared_secret_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from nacl import bindings

    key = _seal.EphemeralKey.from_private_bytes(SENDER_PRIVATE)
    try:
        monkeypatch.setattr(
            bindings,
            "crypto_scalarmult",
            lambda _private, _public: b"\x00" * _seal.KEY_BYTES,
        )
        with pytest.raises(_seal.BadKey):
            key.shared_secret(b"\x02" * _seal.KEY_BYTES)
    finally:
        key.close()


def test_an_authentic_body_that_does_not_parse_is_protocol_error() -> None:
    sender_key = _seal.EphemeralKey.from_private_bytes(SENDER_PRIVATE)
    receiver_key = _seal.EphemeralKey.from_private_bytes(RECEIVER_PRIVATE)
    secret = sender_key.shared_secret(receiver_key.public_bytes)
    session = _seal.SealSession(
        secret, OFFER_ID, START_NONCE, READY_NONCE, sender=False
    )
    try:
        key = _seal.derive_key(secret, OFFER_ID, START_NONCE, READY_NONCE, SENDER)
        sealed = _seal.seal_bytes(key, OFFER_ID, SENDER, 0, b"\xff\xff")
        with pytest.raises(_records.RecordError) as raised:
            session.open_body(sealed)
        assert raised.value.reason == "protocol_error"

        empty = _seal.seal_bytes(key, OFFER_ID, SENDER, 1, b"")
        with pytest.raises(_records.RecordError) as empty_raised:
            session.open_body(empty)
        assert empty_raised.value.reason == "protocol_error"
    finally:
        session.close()
        sender_key.close()
        receiver_key.close()


def test_a_closed_key_or_session_refuses_to_work() -> None:
    key = _seal.EphemeralKey.from_private_bytes(SENDER_PRIVATE)
    public = key.public_bytes
    key.close()
    with pytest.raises(_seal.SealError):
        key.shared_secret(public)

    session = receiver_session()
    session.close()
    with pytest.raises(_seal.SealError):
        session.seal_body(body_of(b"x"))


def test_an_invalid_offer_id_or_nonce_is_refused() -> None:
    with pytest.raises(_seal.SealError) as bad_id:
        _seal.derive_key(b"k" * 32, "not-a-uuid", START_NONCE, READY_NONCE, SENDER)
    assert bad_id.value.reason == "protocol_error"
    with pytest.raises(_seal.SealError) as short_start:
        _seal.derive_key(b"k" * 32, OFFER_ID, b"short", READY_NONCE, SENDER)
    assert short_start.value.reason == "protocol_error"
    with pytest.raises(_seal.SealError) as short_ready:
        _seal.derive_key(b"k" * 32, OFFER_ID, START_NONCE, b"short", SENDER)
    assert short_ready.value.reason == "protocol_error"


def test_a_nonce_is_normalized_before_its_length_is_checked() -> None:
    wide = memoryview(array("H", range(16)))
    for start, ready in ((wide, READY_NONCE), (START_NONCE, wide)):
        with pytest.raises(_seal.SealError) as raised:
            _seal.derive_key(b"k" * 32, OFFER_ID, start, ready, SENDER)
        assert raised.value.reason == "protocol_error"

    narrow = memoryview(array("H", range(8)))
    for start, ready in ((narrow, READY_NONCE), (START_NONCE, narrow)):
        normalized_start = bytes(start) if start is narrow else start
        normalized_ready = bytes(ready) if ready is narrow else ready
        expected = _seal.derive_key(
            b"k" * 32, OFFER_ID, normalized_start, normalized_ready, SENDER
        )
        assert _seal.derive_key(b"k" * 32, OFFER_ID, start, ready, SENDER) == expected

    bad: Any = [0] * 16
    with pytest.raises(TypeError):
        _seal.derive_key(b"k" * 32, OFFER_ID, bad, READY_NONCE, SENDER)


def test_a_record_that_is_not_sealed_is_refused() -> None:
    session = receiver_session()
    try:
        record = _records.encode_record(
            local_pb2.TransferRecord(ready=local_pb2.TransferReady(nonce=b"n" * 16))
        )
        with pytest.raises(_seal.SealError) as raised:
            session.open_record(record)
        assert raised.value.reason == "protocol_error"
    finally:
        session.close()


def test_the_x25519_agreement_matches_rfc_7748() -> None:
    """RFC 7748 section 6.1's X25519 known answer."""
    alice_private = bytes.fromhex(
        "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a"
    )
    alice_public = bytes.fromhex(
        "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a"
    )
    bob_public = bytes.fromhex(
        "de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f"
    )
    shared = bytes.fromhex(
        "4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742"
    )
    alice = _seal.EphemeralKey.from_private_bytes(alice_private)
    try:
        assert alice.public_bytes == alice_public
        assert alice.shared_secret(bob_public) == shared
    finally:
        alice.close()


def test_the_key_derivation_matches_rfc_5869() -> None:
    """RFC 5869 appendix A.1 and A.3's HKDF-SHA256 known answers."""
    okm = _seal._hkdf_sha256(
        b"\x0b" * 22,
        bytes.fromhex("000102030405060708090a0b0c"),
        bytes.fromhex("f0f1f2f3f4f5f6f7f8f9"),
        42,
    )
    assert okm.hex() == (
        "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5d"
        "b02d56ecc4c5bf34007208d5b887185865"
    )
    empty = _seal._hkdf_sha256(b"\x0b" * 22, b"", b"", 42)
    assert empty.hex() == (
        "8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f"
        "3c738d2d9d201395faa4b61a96c8"
    )


def test_the_key_derivation_length_bounds() -> None:
    assert _seal._hkdf_sha256(b"k", b"s", b"i", 0) == b""
    assert len(_seal._hkdf_sha256(b"k", b"s", b"i", 255 * 32)) == 255 * 32
    for length in (-1, 255 * 32 + 1):
        with pytest.raises(ValueError):
            _seal._hkdf_sha256(b"k", b"s", b"i", length)


def test_the_sealing_matches_rfc_8439() -> None:
    """RFC 8439 section 2.8.2's ChaCha20-Poly1305 known answer."""
    from nacl import bindings

    key = bytes.fromhex(
        "808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f"
    )
    nonce = bytes.fromhex("070000004041424344454647")
    aad = bytes.fromhex("50515253c0c1c2c3c4c5c6c7")
    plain = (
        b"Ladies and Gentlemen of the class of '99: If I could offer you "
        b"only one tip for the future, sunscreen would be it."
    )
    sealed = bindings.crypto_aead_chacha20poly1305_ietf_encrypt(plain, aad, nonce, key)
    assert sealed.hex() == (
        "d31a8d34648e60db7b86afbc53ef7ec2a4aded51296e08fea9e2b5a736ee62d6"
        "3dbea45e8ca9671282fafb69da92728b1a71de0a9e060b2905d6a5b67ecd3b3"
        "692ddbd7f2d778b8c9803aee328091b58fab324e4fad675945585808b4831d7"
        "bc3ff4def08e4b7a9de576d26586cec64b6116"
        "1ae10b594f09e26a7e902ecbd0600691"
    )
    assert (
        bindings.crypto_aead_chacha20poly1305_ietf_decrypt(sealed, aad, nonce, key)
        == plain
    )
