"""The file-transfer sealing: X25519 agreement, HKDF keys and ChaCha20-Poly1305.

The private keys and the shared secret are held only by the two adapters and
dropped when a transfer ends.  A sealed body that fails authentication raises
:class:`NotAuthentic`; a body that authenticates but does not parse raises the
records module's ``protocol_error``.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import uuid

from nacl import bindings
from nacl.exceptions import CryptoError

from .._localpb import local_pb2
from . import _offercheck, _records

KEY_BYTES = 32
NONCE_BYTES = 16
AEAD_NONCE_BYTES = 12
DIRECTION_SENDER = 0x01
DIRECTION_RECEIVER = 0x02

_HASH_BYTES = 32
_AEAD_TAG_BYTES = 16
_INFO_PREFIX = b"peers-file v1"
_ZERO_SECRET = b"\x00" * KEY_BYTES

_BytesLike = bytes | bytearray | memoryview


def _to_bytes(value: _BytesLike, name: str) -> bytes:
    if isinstance(value, bytes):
        return value
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    raise TypeError(f"{name} must be a bytes-like object")


def _key_bytes(key: _BytesLike) -> bytes:
    raw = _to_bytes(key, "the key")
    if len(raw) != KEY_BYTES:
        raise ValueError("the key is not 32 bytes")
    return raw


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

    def __init__(self, private: _BytesLike) -> None:
        raw = _to_bytes(private, "the private key")
        if len(raw) != KEY_BYTES:
            raise BadKey("the private key is not 32 bytes")
        self._private: bytes | None = raw
        self._public = bindings.crypto_scalarmult_base(raw)

    @classmethod
    def generate(cls) -> EphemeralKey:
        """Draw one side's key pair from the cryptographic random source."""
        return cls(os.urandom(KEY_BYTES))

    @classmethod
    def from_private_bytes(cls, raw: _BytesLike) -> EphemeralKey:
        """Build a key pair from a 32-byte private key, for tests and vectors."""
        return cls(raw)

    @property
    def public_bytes(self) -> bytes:
        """The 32-byte public key the other side receives."""
        return self._public

    def shared_secret(self, other_public: _BytesLike) -> bytes:
        """The X25519 secret with *other_public*, refusing an all-zero result."""
        private = self._private
        if private is None:
            raise SealError("connection_lost", "the key pair is closed")
        public = _to_bytes(other_public, "the other side's public key")
        if len(public) != KEY_BYTES:
            raise BadKey("the other side's public key is malformed")
        try:
            secret = bindings.crypto_scalarmult(private, public)
        except (CryptoError, RuntimeError) as exc:
            # A low-order point is refused here rather than yielding a secret.
            raise BadKey() from exc
        if secret == _ZERO_SECRET:
            raise BadKey()
        return secret

    def close(self) -> None:
        """Drop the private key."""
        self._private = None


def _offer_bytes(offer_id: str) -> bytes:
    if not _offercheck.valid_offer_id(offer_id):
        raise SealError("protocol_error", "the offer id is not a canonical UUID")
    return uuid.UUID(offer_id).bytes


def _check_nonce(name: str, nonce: _BytesLike) -> bytes:
    raw = _to_bytes(nonce, name)
    if len(raw) != NONCE_BYTES:
        raise SealError("protocol_error", f"{name} is not 16 bytes")
    return raw


def _hkdf_sha256(
    secret: _BytesLike, salt: _BytesLike, info: _BytesLike, length: int
) -> bytes:
    """RFC 5869 HKDF-SHA256: extract then expand to *length* bytes."""
    if length < 0 or length > 255 * _HASH_BYTES:
        raise ValueError("the HKDF output length is out of range")
    secret_bytes = _to_bytes(secret, "the secret")
    salt_bytes = _to_bytes(salt, "the salt")
    info_bytes = _to_bytes(info, "the info")
    if not salt_bytes:
        salt_bytes = b"\x00" * _HASH_BYTES
    prk = hmac.new(salt_bytes, secret_bytes, hashlib.sha256).digest()
    okm = bytearray()
    block = b""
    counter = 1
    while len(okm) < length:
        block = hmac.new(
            prk, block + info_bytes + bytes([counter]), hashlib.sha256
        ).digest()
        okm.extend(block)
        counter += 1
    return bytes(okm[:length])


def derive_key(
    secret: _BytesLike,
    offer_id: str,
    start_nonce: _BytesLike,
    ready_nonce: _BytesLike,
    direction: int,
) -> bytes:
    """Derive one direction's 32-byte key for one connection."""
    start = _check_nonce("the Start nonce", start_nonce)
    ready = _check_nonce("the Ready nonce", ready_nonce)
    offer = _offer_bytes(offer_id)
    salt = offer + start + ready
    info = _INFO_PREFIX + bytes([direction])
    return _hkdf_sha256(secret, salt, info, KEY_BYTES)


def _seal_nonce(counter: int) -> bytes:
    return counter.to_bytes(AEAD_NONCE_BYTES, "big")


def seal_bytes(
    key: _BytesLike,
    offer_id: str,
    direction: int,
    counter: int,
    plaintext: _BytesLike,
) -> bytes:
    """Seal *plaintext* under one direction's key at *counter*."""
    aad = _offer_bytes(offer_id) + bytes([direction])
    key_bytes = _key_bytes(key)
    plain_bytes = _to_bytes(plaintext, "the plaintext")
    return bindings.crypto_aead_chacha20poly1305_ietf_encrypt(
        plain_bytes, aad, _seal_nonce(counter), key_bytes
    )


def open_bytes(
    key: _BytesLike,
    offer_id: str,
    direction: int,
    counter: int,
    ciphertext: _BytesLike,
) -> bytes:
    """Open one ciphertext under one direction's key at *counter*."""
    aad = _offer_bytes(offer_id) + bytes([direction])
    key_bytes = _key_bytes(key)
    cipher_bytes = _to_bytes(ciphertext, "the ciphertext")
    if len(cipher_bytes) < _AEAD_TAG_BYTES:
        raise NotAuthentic()
    try:
        return bindings.crypto_aead_chacha20poly1305_ietf_decrypt(
            cipher_bytes, aad, _seal_nonce(counter), key_bytes
        )
    except CryptoError as exc:
        if isinstance(exc, (TypeError, ValueError)):
            raise
        raise NotAuthentic() from exc


class SealSession:
    """One connection's sending and receiving keys and counters."""

    def __init__(
        self,
        secret: _BytesLike,
        offer_id: str,
        start_nonce: _BytesLike,
        ready_nonce: _BytesLike,
        *,
        sender: bool,
    ) -> None:
        self._offer_id = offer_id
        self._offer = _offer_bytes(offer_id)
        self._send_dir = DIRECTION_SENDER if sender else DIRECTION_RECEIVER
        self._recv_dir = DIRECTION_RECEIVER if sender else DIRECTION_SENDER
        self._send_key = derive_key(
            secret, offer_id, start_nonce, ready_nonce, self._send_dir
        )
        self._recv_key = derive_key(
            secret, offer_id, start_nonce, ready_nonce, self._recv_dir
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
        sealed = bindings.crypto_aead_chacha20poly1305_ietf_encrypt(
            plain, aad, _seal_nonce(self._send_count), self._send_key
        )
        self._send_count += 1
        return sealed

    def seal_record(self, body: local_pb2.SealedBody) -> bytes:
        """Seal one body and return the record that carries it."""
        sealed = self.seal_body(body)
        return _records.encode_record(local_pb2.TransferRecord(sealed=sealed))

    def open_body(self, ciphertext: _BytesLike) -> local_pb2.SealedBody:
        """Open one body and advance the receiving counter."""
        self._check_open()
        aad = self._offer + bytes([self._recv_dir])
        cipher_bytes = _to_bytes(ciphertext, "the ciphertext")
        if len(cipher_bytes) < _AEAD_TAG_BYTES:
            raise NotAuthentic()
        try:
            plain = bindings.crypto_aead_chacha20poly1305_ietf_decrypt(
                cipher_bytes, aad, _seal_nonce(self._recv_count), self._recv_key
            )
        except CryptoError as exc:
            if isinstance(exc, (TypeError, ValueError)):
                raise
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
        self._send_key = _ZERO_SECRET
        self._recv_key = _ZERO_SECRET
