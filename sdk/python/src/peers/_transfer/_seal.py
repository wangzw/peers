"""The file-transfer sealing: X25519 agreement, HKDF keys and ChaCha20-Poly1305.

The private keys and the shared secret are held only by the two adapters and
dropped when a transfer ends.  A sealed body that fails authentication raises
:class:`NotAuthentic`; a body that authenticates but does not parse raises the
records module's ``protocol_error``.
"""

from __future__ import annotations

import uuid

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric.x25519 import (
    X25519PrivateKey,
    X25519PublicKey,
)
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from .._localpb import local_pb2
from . import _offercheck, _records

KEY_BYTES = 32
NONCE_BYTES = 16
AEAD_NONCE_BYTES = 12
DIRECTION_SENDER = 0x01
DIRECTION_RECEIVER = 0x02

_INFO_PREFIX = b"peers-file v1"
_ZERO_SECRET = b"\x00" * KEY_BYTES


class SealError(Exception):
    """A sealing failure; ``reason`` is the transfer's result reason."""

    def __init__(self, reason: str = "protocol_error", detail: str = "") -> None:
        super().__init__(detail or reason)
        self.reason = reason
        self.detail = detail


class BadKey(SealError):
    """A key agreement that yields no usable secret."""

    def __init__(self, detail: str = "the key agreement produced no secret") -> None:
        super().__init__("protocol_error", detail)


class NotAuthentic(SealError):
    """A sealed body that fails authentication or arrives out of counter order."""

    def __init__(self, detail: str = "a sealed body does not authenticate") -> None:
        super().__init__("checksum_mismatch", detail)


class EphemeralKey:
    """One side's ephemeral X25519 key pair."""

    def __init__(self, private: X25519PrivateKey) -> None:
        self._private: X25519PrivateKey | None = private
        self._public = private.public_key().public_bytes_raw()

    @classmethod
    def generate(cls) -> EphemeralKey:
        """Draw one side's key pair from the cryptographic random source."""
        return cls(X25519PrivateKey.generate())

    @classmethod
    def from_private_bytes(cls, raw: bytes) -> EphemeralKey:
        """Build a key pair from a 32-byte private key, for tests and vectors."""
        return cls(X25519PrivateKey.from_private_bytes(raw))

    @property
    def public_bytes(self) -> bytes:
        """The 32-byte public key the other side receives."""
        return self._public

    def shared_secret(self, other_public: bytes) -> bytes:
        """The X25519 secret with *other_public*, refusing an all-zero result."""
        private = self._private
        if private is None:
            raise SealError("connection_lost", "the key pair is closed")
        try:
            public = X25519PublicKey.from_public_bytes(other_public)
        except ValueError as exc:
            raise BadKey("the other side's public key is malformed") from exc
        try:
            secret = private.exchange(public)
        except ValueError as exc:
            # A low-order point is refused here rather than yielding a secret.
            raise BadKey() from exc
        return secret

    def close(self) -> None:
        """Drop the private key."""
        self._private = None


def _offer_bytes(offer_id: str) -> bytes:
    if not _offercheck.valid_offer_id(offer_id):
        raise SealError("protocol_error", "the offer id is not a canonical UUID")
    return uuid.UUID(offer_id).bytes


def _check_nonce(name: str, nonce: bytes) -> None:
    if len(nonce) != NONCE_BYTES:
        raise SealError("protocol_error", f"{name} is not 16 bytes")


def derive_key(
    secret: bytes,
    offer_id: str,
    start_nonce: bytes,
    ready_nonce: bytes,
    direction: int,
) -> bytes:
    """Derive one direction's 32-byte key for one connection."""
    _check_nonce("the Start nonce", start_nonce)
    _check_nonce("the Ready nonce", ready_nonce)
    offer = _offer_bytes(offer_id)
    salt = offer + bytes(start_nonce) + bytes(ready_nonce)
    info = _INFO_PREFIX + bytes([direction])
    return HKDF(
        algorithm=hashes.SHA256(), length=KEY_BYTES, salt=salt, info=info
    ).derive(secret)


def _seal_nonce(counter: int) -> bytes:
    return counter.to_bytes(AEAD_NONCE_BYTES, "big")


def seal_bytes(
    key: bytes, offer_id: str, direction: int, counter: int, plaintext: bytes
) -> bytes:
    """Seal *plaintext* under one direction's key at *counter*."""
    aad = _offer_bytes(offer_id) + bytes([direction])
    return ChaCha20Poly1305(key).encrypt(_seal_nonce(counter), plaintext, aad)


def open_bytes(
    key: bytes, offer_id: str, direction: int, counter: int, ciphertext: bytes
) -> bytes:
    """Open one ciphertext under one direction's key at *counter*."""
    aad = _offer_bytes(offer_id) + bytes([direction])
    try:
        return ChaCha20Poly1305(key).decrypt(_seal_nonce(counter), ciphertext, aad)
    except InvalidTag as exc:
        raise NotAuthentic() from exc


class SealSession:
    """One connection's sending and receiving keys and counters."""

    def __init__(
        self,
        secret: bytes,
        offer_id: str,
        start_nonce: bytes,
        ready_nonce: bytes,
        *,
        sender: bool,
    ) -> None:
        self._offer_id = offer_id
        self._offer = _offer_bytes(offer_id)
        self._send_dir = DIRECTION_SENDER if sender else DIRECTION_RECEIVER
        self._recv_dir = DIRECTION_RECEIVER if sender else DIRECTION_SENDER
        self._send = ChaCha20Poly1305(
            derive_key(secret, offer_id, start_nonce, ready_nonce, self._send_dir)
        )
        self._recv = ChaCha20Poly1305(
            derive_key(secret, offer_id, start_nonce, ready_nonce, self._recv_dir)
        )
        self._send_count = 0
        self._recv_count = 0
        self._closed = False

    def _check_open(self) -> None:
        if self._closed:
            raise SealError("connection_lost", "the session is closed")

    def seal_body(self, body: local_pb2.SealedBody) -> bytes:
        """Seal one body and advance the sending counter."""
        self._check_open()
        plain = _records.encode_body(body)
        aad = self._offer + bytes([self._send_dir])
        sealed = self._send.encrypt(_seal_nonce(self._send_count), plain, aad)
        self._send_count += 1
        return sealed

    def seal_record(self, body: local_pb2.SealedBody) -> bytes:
        """Seal one body and return the record that carries it."""
        sealed = self.seal_body(body)
        return _records.encode_record(local_pb2.TransferRecord(sealed=sealed))

    def open_body(self, ciphertext: bytes) -> local_pb2.SealedBody:
        """Open one body and advance the receiving counter."""
        self._check_open()
        aad = self._offer + bytes([self._recv_dir])
        try:
            plain = self._recv.decrypt(_seal_nonce(self._recv_count), ciphertext, aad)
        except InvalidTag as exc:
            raise NotAuthentic() from exc
        self._recv_count += 1
        return _records.decode_body(plain)

    def open_record(self, record: bytes) -> local_pb2.SealedBody:
        """Open the sealed body of one record."""
        parsed = _records.decode_record(record)
        if parsed.WhichOneof("record") != "sealed":
            raise SealError("protocol_error", "the record is not sealed")
        return self.open_body(bytes(parsed.sealed))

    def close(self) -> None:
        """Drop both keys."""
        self._closed = True
        self._send = ChaCha20Poly1305(_ZERO_SECRET)
        self._recv = ChaCha20Poly1305(_ZERO_SECRET)
