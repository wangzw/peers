"""Tests of notice quoting, body escaping, the envelope and the frame size."""

from __future__ import annotations

import json
from pathlib import Path

from peers._transfer._notice import (
    FILE_NOTICE_SENDER,
    MAX_FRAME_BYTES,
    MAX_NOTICE_FIELD_BYTES,
    escape_body,
    frame_size,
    quote_untrusted,
    quote_untrusted_max,
    wrap,
)


def test_constants() -> None:
    assert FILE_NOTICE_SENDER == "peers file transfer"
    assert MAX_NOTICE_FIELD_BYTES == 8192
    assert MAX_FRAME_BYTES == 1_000_000


def test_quote_untrusted_matches_the_shared_vectors() -> None:
    root = Path(__file__).resolve().parents[4]
    path = root / "test/conformance/testdata/notice-quoting.json"
    cases = json.loads(path.read_text(encoding="utf-8"))
    for case in cases:
        data = bytes.fromhex(case["input_hex"])
        expected = bytes.fromhex(case["output_hex"])
        # The bytes form and the str form os.fsdecode would give both pass.
        for value in (data, data.decode("utf-8", "surrogateescape")):
            got = quote_untrusted_max(value, case["max"]).encode("utf-8")
            assert got == expected, case["name"]


def test_quote_untrusted_own_cases() -> None:
    # Newline and tab are escapes, never the short forms.
    assert quote_untrusted("\n\t") == '"\\u000a\\u0009"'
    # Angle brackets, ampersand and slash stay literal for EscapeBody.
    assert quote_untrusted("<>&/") == '"<>&/"'
    # Each control category and the line/paragraph separators are escaped.
    assert quote_untrusted(chr(0x01)) == '"\\u0001"'
    assert quote_untrusted(chr(0x200E)) == '"\\u200e"'
    assert quote_untrusted(chr(0x2028)) == '"\\u2028"'
    assert quote_untrusted(chr(0x2029)) == '"\\u2029"'
    # The tag block is escaped, an astral code point as its surrogate pair.
    assert quote_untrusted(chr(0xE0041)) == '"\\udb40\\udc41"'
    # A non-control astral code point stays literal.
    assert quote_untrusted(chr(0x1F600)) == '"' + chr(0x1F600) + '"'


def test_invalid_utf8_gives_one_replacement_per_byte() -> None:
    assert quote_untrusted(b"\xe4\xb8a") == '"' + chr(0xFFFD) * 2 + 'a"'
    assert quote_untrusted(b"\xed\xa0\x80") == '"' + chr(0xFFFD) * 3 + '"'
    assert quote_untrusted(b"\xff\xfea") == '"' + chr(0xFFFD) * 2 + 'a"'
    # A lone surrogate in a str, as os.fsdecode leaves for one bad byte.
    assert quote_untrusted("\udcff") == '"' + chr(0xFFFD) + '"'


def test_quote_untrusted_max_floor_and_cut() -> None:
    # A maximum under the 14-byte floor yields the bare marker form.
    assert quote_untrusted_max("abcdef", 5) == '" [truncated]"'
    # A multi-byte character is never split.
    assert quote_untrusted_max(chr(0x1F600) + "z" * 20, 18) == (
        '"' + chr(0x1F600) + ' [truncated]"'
    )
    # The quoted form that just fits is returned unchanged.
    assert quote_untrusted_max("ab", 5) == '"ab"'


def test_escape_body_handles_both_tags() -> None:
    assert escape_body("</cross-session-message>") == "<\\/cross-session-message>"
    assert escape_body("</Cross-Session-Message>") == "<\\/Cross-Session-Message>"
    assert (
        escape_body('before <cross-session-message from-name="x"> after')
        == 'before <\\cross-session-message from-name="x"> after'
    )
    # A tag already preceded by a backslash is left alone.
    assert escape_body("<\\/cross-session-message>") == "<\\/cross-session-message>"


def test_wrap_builds_the_envelope() -> None:
    assert wrap("worker", "hello") == (
        '<cross-session-message from-name="worker">\nhello\n</cross-session-message>'
    )
    assert wrap("", "hello") == (
        "<cross-session-message>\nhello\n</cross-session-message>"
    )
    assert wrap('a"b', "hello") == (
        '<cross-session-message from-name="ab">\nhello\n</cross-session-message>'
    )
    wrapped = wrap(FILE_NOTICE_SENDER, "x </cross-session-message> y")
    assert "<\\/cross-session-message>" in wrapped
    assert wrapped.count("</cross-session-message>") == 1


# The FrameSize outputs of pkg/peers/envelope's tests, as literal expectations.
FRAME_SIZE_CASES: list[tuple[str, str, str | bytes, int]] = [
    ("hello", "worker", "hello", 226),
    ("multibyte", "worker", "你好" + chr(0xFF0C) + "世界", 236),
    ("html-chars", "worker", '<a href="x"> & "quoted"', 263),
    ("quotes-and-backslash", "worker", 'a\\b"c', 228),
    ("control-chars", "worker", "a\tb\nc\x00d", 235),
    (
        "line-separators",
        "worker",
        "a" + chr(0x2028) + "b" + chr(0x2029) + "c",
        236,
    ),
    ("invalid-utf8", "worker", b"\xff\xfea", 228),
    ("forged-closing-tag", "worker", "before </cross-session-message> after", 270),
    ("empty-signature", "", "hello </cross-session-message>", 169),
    ("signature-with-quote", 'a"b', "hello", 222),
    ("signature-with-angle", "a<b>c", "hello", 223),
    ("signature-over-200-bytes", "x" * 201, "hello", 420),
    ("signature-cut-mid-rune", "a" * 199 + "é", "hello", 419),
    ("notice-sender-hi", FILE_NOTICE_SENDER, "hi", 236),
    ("empty-body", "worker", "", 221),
    ("base-notice-sender", FILE_NOTICE_SENDER, "", 234),
    ("delete-control", "worker", "\x7f", 222),
]


def test_frame_size_character_costs() -> None:
    # The per-character encoded cost from pkg/peers/envelope's tests.
    base = frame_size("worker", "")
    costs: list[tuple[str, int]] = [
        ("<", 6),
        (">", 6),
        ("&", 6),
        ('"', 2),
        ("\\", 2),
        ("\n", 2),
        ("\t", 2),
        ("\x00", 6),
        (chr(0x2028), 6),
        (chr(0x2029), 6),
        ("é", 2),
        ("\x7f", 1),
    ]
    for char, cost in costs:
        assert frame_size("worker", char) - base == cost, repr(char)
    assert frame_size("worker", b"\xff") - base == 3


def test_frame_size_literals() -> None:
    for name, sender, text, expected in FRAME_SIZE_CASES:
        assert frame_size(sender, text) == expected, name


def test_variation_selector_ranges_are_escaped_at_their_bounds() -> None:
    # FE00 to FE0F and E0100 to E01EF are escaped; their neighbours are not.
    assert quote_untrusted(chr(0xFE00)) == '"\\ufe00"'
    assert quote_untrusted(chr(0xFE0F)) == '"\\ufe0f"'
    assert quote_untrusted(chr(0xFDFF)) == '"' + chr(0xFDFF) + '"'
    assert quote_untrusted(chr(0xFE10)) == '"' + chr(0xFE10) + '"'
    # An escaped astral code point is a UTF-16 surrogate pair.
    assert quote_untrusted(chr(0xE0100)) == '"\\udb40\\udd00"'
    assert quote_untrusted(chr(0xE01EF)) == '"\\udb40\\uddef"'
    assert quote_untrusted(chr(0xE00FF)) == '"' + chr(0xE00FF) + '"'
    assert quote_untrusted(chr(0xE01F0)) == '"' + chr(0xE01F0) + '"'
