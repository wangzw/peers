"""The engine's offer check, its offer-id rule and the reply rules.

Both Brokers run the same check on an offer; the receiving engine runs it
again so that a faulty Broker cannot pass an unchecked string to an agent.
"""

from __future__ import annotations

import os
import re
from datetime import datetime

from .._localpb import local_pb2
from .._names import is_control
from ._policy import (
    INLINE_MAX,
    MAX_MEDIA_TYPE,
    MAX_NAME_BYTES,
    MAX_NOTE_BYTES,
    MAX_OWNER_BYTES,
    MAX_PATH_BYTES,
)

_OFFER_ID = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\Z"
)
_FINGERPRINT = re.compile(r"[0-9a-f]{64}\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_MEDIA_PART = re.compile(r"[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]{0,62}\Z")
_RFC3339 = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\Z"
)

DELIVERY_INLINE = "inline"
DELIVERY_CHANNEL = "channel"
MAX_SIZE = (1 << 53) - 1

DECLINE_REASONS = frozenset(
    {
        "declined",
        "sender_not_allowed",
        "quota",
        "no_space",
        "expired",
        "receiver_gone",
        "policy_unavailable",
        "write_refused",
        "invalid_argument",
        "not_supported",
    }
)
FAILURE_REASONS = frozenset(
    {
        "token_rejected",
        "size_mismatch",
        "checksum_mismatch",
        "source_changed",
        "write_failed",
        "no_space",
        "connection_lost",
        "protocol_error",
    }
)
SECURITY_REASONS = frozenset({"token_rejected", "size_mismatch", "checksum_mismatch"})


def bytes_text(data: bytes) -> str:
    """The string member of exact bytes: each invalid byte becomes U+FFFD."""
    text = data.decode("utf-8", "surrogateescape")
    return "".join("�" if 0xDC80 <= ord(char) <= 0xDCFF else char for char in text)


def valid_offer_id(value: str) -> bool:
    """Whether *value* is a canonical lowercase UUID in 8-4-4-4-12 form."""
    return _OFFER_ID.fullmatch(value) is not None


def component_rule(name: str, *, byte_length: int | None = None) -> str | None:
    """The rule *name* breaks as one path component, or None."""
    length = len(os.fsencode(name)) if byte_length is None else byte_length
    if "\\" in name or any(is_control(ord(char)) for char in name):
        return "it contains a backslash or a control character"
    if length > MAX_NAME_BYTES:
        return "it is longer than 255 bytes"
    if name == "":
        return "it is empty"
    if name in (".", ".."):
        return "it is a directory reference"
    if "/" in name:
        return "it contains a slash"
    return None


def check_offer(m: local_pb2.FileMessage, from_fingerprint: str) -> str | None:
    """The first member of *m*'s offer that breaks its rule, or None."""
    if _FINGERPRINT.fullmatch(from_fingerprint) is None:
        return "sender_unique_address"
    if not m.HasField("offer"):
        return "kind"
    if not valid_offer_id(m.offer_id):
        return "offer_id"
    offer = m.offer
    path_raw = member_bytes(offer, "path")
    if path_raw is None or not _path_ok(path_raw):
        return "path"
    real_raw = member_bytes(offer, "real_path")
    if real_raw is None or not _path_ok(real_raw):
        return "real_path"
    name_raw = member_bytes(offer, "name")
    if name_raw is None:
        return "name"
    if component_rule(bytes_text(name_raw), byte_length=len(name_raw)) is not None:
        return "name"
    if _basename(path_raw) != name_raw:
        return "name"
    if len(offer.note.encode("utf-8")) > MAX_NOTE_BYTES:
        return "note"
    if len(offer.owner.name.encode("utf-8")) > MAX_OWNER_BYTES:
        return "owner.name"
    if not valid_media_type(offer.media_type):
        return "media_type"
    if offer.mode > 0o7777:
        return "mode"
    if not _valid_modified(offer.modified):
        return "modified"
    if offer.path_type not in ("file", "symlink"):
        return "path_type"
    if offer.size > MAX_SIZE:
        return "size"
    if _SHA256.fullmatch(offer.sha256) is None:
        return "sha256"
    expected = DELIVERY_INLINE if offer.size <= INLINE_MAX else DELIVERY_CHANNEL
    if offer.delivery != expected:
        return "delivery"
    if expected == DELIVERY_CHANNEL:
        if len(offer.key) != 32:
            return "key"
    elif offer.key:
        return "key"
    return None


def _path_ok(raw: bytes) -> bool:
    return raw.startswith(b"/") and len(raw) <= MAX_PATH_BYTES


def _basename(path: bytes) -> bytes:
    head = path.rstrip(b"/")
    if not head:
        return b""
    return head.rsplit(b"/", 1)[-1]


def member_bytes(owner: object, member: str) -> bytes | None:
    """The exact bytes of a path, real_path or name, or None when malformed.

    ``<member>_bytes`` is used when present; its bytes must not be valid UTF-8
    and the member must be their U+FFFD form.  Otherwise the member's UTF-8 is
    the exact bytes.  A size limit or a comparison measures these bytes.
    """
    raw = getattr(owner, member + "_bytes")
    text = str(getattr(owner, member))
    if raw:
        try:
            raw.decode("utf-8")
        except UnicodeDecodeError:
            pass
        else:
            return None
        if text != bytes_text(raw):
            return None
        return bytes(raw)
    return os.fsencode(text)


def member_from_bytes(raw: bytes) -> tuple[str, bytes]:
    """The member text and ``<member>_bytes`` of a path's exact bytes."""
    try:
        return raw.decode("utf-8"), b""
    except UnicodeDecodeError:
        return bytes_text(raw), raw


def valid_media_type(value: str) -> bool:
    if len(value.encode("utf-8")) > MAX_MEDIA_TYPE:
        return False
    parts = value.split("/")
    if len(parts) != 2:
        return False
    return all(_MEDIA_PART.fullmatch(part) is not None for part in parts)


def _valid_modified(value: str) -> bool:
    if _RFC3339.fullmatch(value) is None:
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


def check_reply(m: local_pb2.FileMessage) -> bool:
    """Whether *m*'s decline or result obeys the reply rules."""
    if not valid_offer_id(m.offer_id):
        return False
    if m.HasField("decline"):
        decline = m.decline
        if decline.reason not in DECLINE_REASONS:
            return False
        return len(decline.note.encode("utf-8")) <= MAX_NOTE_BYTES
    if not m.HasField("result"):
        return False
    result = m.result
    if result.outcome == "completed":
        if result.reason != "":
            return False
    elif result.outcome == "expired":
        if result.reason != "expired":
            return False
    elif result.outcome == "cancelled":
        if result.reason != "cancelled":
            return False
    elif result.outcome == "failed":
        if result.reason not in FAILURE_REASONS:
            return False
    else:
        return False
    if result.security_warning and result.reason not in SECURITY_REASONS:
        return False
    return True
