"""Quoting, body escaping and frame sizing for file-transfer notices.

Every rule here reproduces Go's ``pkg/peers/envelope`` byte for byte: the
quoting output form of ``QuoteUntrusted`` and ``QuoteUntrustedMax``, the body
escaping of ``EscapeBody``, the envelope of ``Wrap`` and the encoded size of
``FrameSize``.  An invalid UTF-8 byte in ``bytes`` becomes one U+FFFD, as a Go
``range`` over a string yields it, and in a ``str`` each lone surrogate, such as
the one ``os.fsdecode`` leaves for an undecodable byte, becomes one U+FFFD, so
either form quotes the same text the same way.
"""

from __future__ import annotations

from collections.abc import Sequence

from .. import _names
from .. import _unicode_tables as tables

FILE_NOTICE_SENDER = "peers file transfer"
MAX_NOTICE_FIELD_BYTES = 8192
MAX_FRAME_BYTES = 1_000_000

_TRUNCATED_MARKER = " [truncated]"
_ENVELOPE_TAG = "cross-session-message"
_FRAME_MSG_ID = "00000000-0000-4000-8000-000000000000"
_MAX_SIGNATURE_BYTES = 200
_TAG_BLOCK = (0xE0000, 0xE007F)
# The variation selectors and the assigned part of the variation selectors
# supplement are escaped like the tag block, so they cannot alter a rendered
# string the notice carries.
_VARIATION_SELECTORS = (0xFE00, 0xFE0F)
_VARIATION_SELECTORS_SUPPLEMENT = (0xE0100, 0xE01EF)


def quote_untrusted(value: str | bytes) -> str:
    """Return ``value`` as a JSON string literal under the notice quoting rule."""
    return _quote_text(_go_text(value))


def quote_untrusted_max(value: str | bytes, maximum: int) -> str:
    """Return the quoted form of ``value``, truncated to ``maximum`` bytes."""
    text = _go_text(value)
    if _quoted_length(text) <= maximum:
        return _quote_text(text)
    budget = maximum - len(_TRUNCATED_MARKER) - 2
    if budget < 0:
        budget = 0
    parts = ['"']
    used = 0
    for char in text:
        width = _quoted_width(ord(char))
        if used + width > budget:
            break
        parts.append(_quoted_rune(ord(char)))
        used += width
    parts.append(_TRUNCATED_MARKER)
    parts.append('"')
    return "".join(parts)


def escape_body(body: str) -> str:
    """Escape every envelope start and end tag in ``body``, as ``EscapeBody`` does."""
    text = _go_text(body)
    parts: list[str] = []
    index = 0
    length = len(text)
    while index < length:
        if text[index] == "<" and _has_envelope_tag(text, index + 1):
            parts.append("<\\")
            index += 1
            continue
        parts.append(text[index])
        index += 1
    return "".join(parts)


def wrap(sender: str, body: str) -> str:
    """Build the attribution envelope ``Wrap`` builds around an escaped body."""
    parts = ["<", _ENVELOPE_TAG]
    clean = _sanitize_for_envelope(sender)
    if clean:
        parts.append(" from-name=")
        parts.append(_go_quote(clean))
    parts.append(">\n")
    parts.append(escape_body(body))
    parts.append("\n</")
    parts.append(_ENVELOPE_TAG)
    parts.append(">")
    return "".join(parts)


def frame_size(sender: str, text: str | bytes) -> int:
    """Return the encoded frame size of ``text`` under ``sender``, as ``FrameSize``."""
    clean_sender = _go_text(sender)
    body = _go_text(text)
    content = wrap(clean_sender, body) if clean_sender else body
    return len(_frame_json(content).encode("utf-8"))


def _in_ranges(ranges: Sequence[tuple[int, int]], code: int) -> bool:
    low, high = 0, len(ranges) - 1
    while low <= high:
        middle = (low + high) // 2
        start, end = ranges[middle]
        if code < start:
            high = middle - 1
        elif code > end:
            low = middle + 1
        else:
            return True
    return False


def _notice_escaped(code: int) -> bool:
    if _TAG_BLOCK[0] <= code <= _TAG_BLOCK[1]:
        return True
    if _VARIATION_SELECTORS[0] <= code <= _VARIATION_SELECTORS[1]:
        return True
    if _VARIATION_SELECTORS_SUPPLEMENT[0] <= code <= _VARIATION_SELECTORS_SUPPLEMENT[1]:
        return True
    return (
        _names.is_control(code)
        or _names.is_format(code)
        or _in_ranges(tables.LINE_SEPARATOR, code)
        or _in_ranges(tables.PARAGRAPH_SEPARATOR, code)
    )


def _quoted_width(code: int) -> int:
    if code in (0x22, 0x5C):
        return 2
    if _notice_escaped(code):
        return 12 if code > 0xFFFF else 6
    return len(chr(code).encode("utf-8"))


def _quoted_rune(code: int) -> str:
    if code == 0x22:
        return '\\"'
    if code == 0x5C:
        return "\\\\"
    if _notice_escaped(code):
        if code > 0xFFFF:
            value = code - 0x10000
            high = 0xD800 + (value >> 10)
            low = 0xDC00 + (value & 0x3FF)
            return f"\\u{high:04x}\\u{low:04x}"
        return f"\\u{code:04x}"
    return chr(code)


def _quote_text(text: str) -> str:
    parts = ['"']
    for char in text:
        parts.append(_quoted_rune(ord(char)))
    parts.append('"')
    return "".join(parts)


def _quoted_length(text: str) -> int:
    total = 2
    for char in text:
        total += _quoted_width(ord(char))
    return total


def _has_envelope_tag(text: str, start: int) -> bool:
    if start < len(text) and text[start] == "/":
        start += 1
    if len(text) - start < len(_ENVELOPE_TAG):
        return False
    for offset, expected in enumerate(_ENVELOPE_TAG):
        char = text[start + offset]
        if "A" <= char <= "Z":
            char = chr(ord(char) + 32)
        if char != expected:
            return False
    return True


def _sanitize_for_envelope(sender: str) -> str:
    text = _go_text(sender)
    kept = "".join(
        char
        for char in text
        if char not in '"<>\n\r' and not _names.is_control(ord(char))
    )
    trimmed = _trim_space(kept)
    data = trimmed.encode("utf-8")
    if len(data) > _MAX_SIGNATURE_BYTES:
        cut = _MAX_SIGNATURE_BYTES
        while cut > 0 and not _rune_start(data[cut]):
            cut -= 1
        trimmed = _trim_space(data[:cut].decode("utf-8"))
    return trimmed


def _rune_start(byte: int) -> bool:
    return byte & 0xC0 != 0x80


def _trim_space(text: str) -> str:
    start, end = 0, len(text)
    while start < end and _names.is_space(ord(text[start])):
        start += 1
    while end > start and _names.is_space(ord(text[end - 1])):
        end -= 1
    return text[start:end]


def _go_quote(text: str) -> str:
    parts = ['"']
    for char in text:
        code = ord(char)
        if char == '"':
            parts.append('\\"')
        elif char == "\\":
            parts.append("\\\\")
        elif _names.is_printable(code):
            parts.append(char)
        else:
            parts.append(_go_quote_escape(code))
    parts.append('"')
    return "".join(parts)


def _go_quote_escape(code: int) -> str:
    named = {
        0x07: "\\a",
        0x08: "\\b",
        0x0C: "\\f",
        0x0A: "\\n",
        0x0D: "\\r",
        0x09: "\\t",
        0x0B: "\\v",
    }
    if code in named:
        return named[code]
    if code < 0x20 or code == 0x7F:
        return f"\\x{code:02x}"
    if code < 0x10000:
        return f"\\u{code:04x}"
    return f"\\U{code:08x}"


def _json_string(text: str) -> str:
    parts = ['"']
    for char in text:
        code = ord(char)
        if char == '"':
            parts.append('\\"')
        elif char == "\\":
            parts.append("\\\\")
        elif char == "\b":
            parts.append("\\b")
        elif char == "\f":
            parts.append("\\f")
        elif char == "\n":
            parts.append("\\n")
        elif char == "\r":
            parts.append("\\r")
        elif char == "\t":
            parts.append("\\t")
        elif code < 0x20:
            parts.append(f"\\u{code:04x}")
        elif char in "<>&":
            parts.append(f"\\u{code:04x}")
        elif code in (0x2028, 0x2029):
            parts.append(f"\\u{code:04x}")
        else:
            parts.append(char)
    parts.append('"')
    return "".join(parts)


def _frame_json(content: str) -> str:
    return (
        '{"msgV":1,"msg_id":'
        + _json_string(_FRAME_MSG_ID)
        + ',"type":'
        + _json_string("user")
        + ',"message":{"role":'
        + _json_string("user")
        + ',"content":'
        + _json_string(content)
        + '},"priority":'
        + _json_string("next")
        + "}"
    )


def _go_text(value: str | bytes) -> str:
    if isinstance(value, bytes):
        return bytes_text(value)
    return _names.wire_text(value)


def bytes_text(data: bytes) -> str:
    """Decode *data* as a Go ``range`` over a string: one U+FFFD per bad byte."""
    parts: list[str] = []
    index = 0
    length = len(data)
    while index < length:
        code, size = _decode_rune(data, index)
        parts.append(chr(code))
        index += size
    return "".join(parts)


def _decode_rune(data: bytes, index: int) -> tuple[int, int]:
    length = len(data)
    lead = data[index]
    if lead < 0x80:
        return lead, 1
    if 0xC2 <= lead <= 0xDF:
        if index + 1 < length and _is_continuation(data[index + 1]):
            return ((lead & 0x1F) << 6) | (data[index + 1] & 0x3F), 2
        return 0xFFFD, 1
    if 0xE0 <= lead <= 0xEF:
        if index + 2 < length:
            second, third = data[index + 1], data[index + 2]
            if lead == 0xE0:
                second_ok = 0xA0 <= second <= 0xBF
            elif lead == 0xED:
                second_ok = 0x80 <= second <= 0x9F
            else:
                second_ok = _is_continuation(second)
            if second_ok and _is_continuation(third):
                return (
                    ((lead & 0x0F) << 12) | ((second & 0x3F) << 6) | (third & 0x3F),
                    3,
                )
        return 0xFFFD, 1
    if 0xF0 <= lead <= 0xF4:
        if index + 3 < length:
            second, third, fourth = data[index + 1], data[index + 2], data[index + 3]
            if lead == 0xF0:
                second_ok = 0x90 <= second <= 0xBF
            elif lead == 0xF4:
                second_ok = 0x80 <= second <= 0x8F
            else:
                second_ok = _is_continuation(second)
            if second_ok and _is_continuation(third) and _is_continuation(fourth):
                return (
                    ((lead & 0x07) << 18)
                    | ((second & 0x3F) << 12)
                    | ((third & 0x3F) << 6)
                    | (fourth & 0x3F),
                    4,
                )
        return 0xFFFD, 1
    return 0xFFFD, 1


def _is_continuation(byte: int) -> bool:
    return 0x80 <= byte <= 0xBF
