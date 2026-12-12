"""Applying the name rule and the stable identifier rule for Python programs.

Every character class comes from the tables generated from the Go toolchain's
``unicode`` and ``strconv`` packages, never from Python's own string methods or
``unicodedata``, so a name gets the same verdict from the SDK and the Broker.
"""

from __future__ import annotations

from collections.abc import Sequence

from . import _unicode_tables as tables
from ._errors import NAME_TEXT, PeersError

MAX_NAME_BYTES = 128
MAX_SIGNATURE_RUNES = 64
MAX_STABLE_ID_BYTES = 512


class InvalidNameError(PeersError, ValueError):
    """A name the envelope rule refuses; ``rule`` names the first failed rule."""

    def __init__(self, rule: str) -> None:
        self.rule = rule
        super().__init__(NAME_TEXT.format(rule=rule))


def wire_text(value: str) -> str:
    """The string the SDK puts in a message: each lone surrogate is U+FFFD.

    A pair of surrogates is the one code point it encodes, as Node's
    ``TextEncoder`` encodes it; a surrogate with no partner becomes U+FFFD, as
    Go's JSON decoder reads such a string.
    """
    out: list[str] = []
    index = 0
    while index < len(value):
        char = value[index]
        code = ord(char)
        if 0xD800 <= code <= 0xDBFF and index + 1 < len(value):
            low = ord(value[index + 1])
            if 0xDC00 <= low <= 0xDFFF:
                out.append(chr(0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00)))
                index += 2
                continue
        out.append("�" if 0xD800 <= code <= 0xDFFF else char)
        index += 1
    return "".join(out)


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


def is_control(code: int) -> bool:
    """Whether Go's ``unicode.IsControl`` accepts the code point."""
    return _in_ranges(tables.CONTROL, code)


def is_format(code: int) -> bool:
    """Whether the code point is in Go's ``Cf`` category."""
    return _in_ranges(tables.FORMAT, code)


def is_space(code: int) -> bool:
    """Whether Go's ``unicode.IsSpace`` accepts the code point."""
    return _in_ranges(tables.SPACE, code)


def changes_under_lowercasing(code: int) -> bool:
    """Whether Go's ``unicode.ToLower`` changes the code point."""
    return _in_ranges(tables.LOWERCASE_CHANGES, code)


def is_printable(code: int) -> bool:
    """Whether Go's ``strconv.IsPrint`` accepts the code point."""
    return _in_ranges(tables.PRINTABLE, code)


def _has_control_or_format(name: str) -> bool:
    return any(is_control(ord(char)) or is_format(ord(char)) for char in name)


def _has_whitespace(name: str) -> bool:
    return any(is_space(ord(char)) for char in name)


def _changes_under_lowercasing(name: str) -> bool:
    return any(changes_under_lowercasing(ord(char)) for char in name)


def _trim_space(name: str) -> str:
    start, end = 0, len(name)
    while start < end and is_space(ord(name[start])):
        start += 1
    while end > start and is_space(ord(name[end - 1])):
        end -= 1
    return name[start:end]


def clean_signature(signature: str) -> str:
    """The signature as a receiver sees it, as Go's ``CleanSignature`` builds it."""
    kept = [
        char for char in signature if char not in '"<>\\' and is_printable(ord(char))
    ]
    cleaned = _trim_space("".join(kept))
    runes = list(cleaned)
    if len(runes) > MAX_SIGNATURE_RUNES:
        return "".join(runes[:MAX_SIGNATURE_RUNES])
    return cleaned


def normalize_name(name: str) -> str:
    """The name as Go's ``NormalizeName`` builds it."""
    kept = [
        char for char in name if not (is_control(ord(char)) or is_format(ord(char)))
    ]
    trimmed = _trim_space("".join(kept))
    # Rule 5 refuses every code point this could change before this function
    # matters; Python's own mapping is used only for the code points Go's table
    # names, so newer Python Unicode data never changes the verdict.
    lowered = "".join(
        char.lower() if changes_under_lowercasing(ord(char)) else char
        for char in trimmed
    )
    hyphenated = "".join("-" if is_space(ord(char)) else char for char in lowered)
    data = hyphenated.encode("utf-8")
    if len(data) <= MAX_NAME_BYTES:
        return hyphenated
    end = MAX_NAME_BYTES
    while end > 0 and (data[end] & 0xC0) == 0x80:
        end -= 1
    return hyphenated.encode("utf-8")[:end].decode("utf-8").rstrip("-")


def check_name(name: str) -> None:
    """Raise :class:`InvalidNameError` for the first rule *name* breaks."""
    name = wire_text(name)
    if name == "":
        raise InvalidNameError("is empty")
    if len(name.encode("utf-8")) > MAX_NAME_BYTES:
        raise InvalidNameError("is longer than 128 bytes")
    if _has_control_or_format(name):
        raise InvalidNameError("contains a control or format character")
    if _has_whitespace(name):
        raise InvalidNameError("contains whitespace")
    if _changes_under_lowercasing(name):
        raise InvalidNameError("contains an uppercase letter")
    if "@" in name:
        raise InvalidNameError('contains "@"')
    if "*" in name:
        raise InvalidNameError('contains "*"')
    if clean_signature(name) == "":
        raise InvalidNameError("has no character a receiver can read")
    if normalize_name(name) != name:
        raise InvalidNameError("is not in normalized form")


def stable_id_valid(value: str) -> bool:
    """Whether *value* is 1 to 512 bytes without control or format characters."""
    text = wire_text(value)
    data = text.encode("utf-8")
    if not 1 <= len(data) <= MAX_STABLE_ID_BYTES:
        return False
    return not _has_control_or_format(text)
