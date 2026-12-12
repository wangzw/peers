"""Tests of the name rule, its normalization and the stable identifier rule."""

import pytest

from peers._names import (
    InvalidNameError,
    check_name,
    clean_signature,
    normalize_name,
    stable_id_valid,
    wire_text,
)

ZWJ = chr(0x200D)
NBSP = chr(0x00A0)
PRIVATE_USE = chr(0xE000)
COMBINING_ACUTE = chr(0x0301)
REPLACEMENT = chr(0xFFFD)
HIGH_SURROGATE = chr(0xD800)
LOW_SURROGATE = chr(0xDC00)
SURROGATE_PAIR = chr(0xD83D) + chr(0xDE00)
BACKSLASH = chr(92)


def refused(name: str) -> str:
    with pytest.raises(InvalidNameError) as raised:
        check_name(name)
    return raised.value.rule


def test_each_rule_names_itself() -> None:
    assert refused("") == "is empty"
    assert refused("a" * 129) == "is longer than 128 bytes"
    assert refused("a\x01b") == "contains a control or format character"
    assert refused("a" + ZWJ + "b") == "contains a control or format character"
    assert refused("a b") == "contains whitespace"
    assert refused("a" + NBSP + "b") == "contains whitespace"
    assert refused("Bot") == "contains an uppercase letter"
    assert refused("a@b") == 'contains "@"'
    assert refused("a*b") == 'contains "*"'
    assert refused(PRIVATE_USE) == "has no character a receiver can read"


def test_the_first_broken_rule_wins() -> None:
    assert refused("A B") == "contains whitespace"
    assert refused("a b@c") == "contains whitespace"
    assert refused("A@b") == "contains an uppercase letter"


def test_the_error_text_and_type() -> None:
    error = InvalidNameError('contains "@"')
    assert error.rule == 'contains "@"'
    assert str(error) == 'the name contains "@"'
    assert isinstance(error, ValueError)


def test_clean_names_pass() -> None:
    check_name("bot")
    check_name("a" * 128)
    check_name("é" * 64)
    check_name("a" + COMBINING_ACUTE)


def test_multibyte_names_at_the_bound() -> None:
    check_name("é" * 64)
    assert refused("é" * 64 + "a") == "is longer than 128 bytes"


def test_lone_surrogates_are_replaced_and_counted_as_three_bytes() -> None:
    assert wire_text(HIGH_SURROGATE) == REPLACEMENT
    assert wire_text(LOW_SURROGATE) == REPLACEMENT
    assert wire_text(SURROGATE_PAIR) == chr(0x1F600)
    assert wire_text("a" + HIGH_SURROGATE + "b") == "a" + REPLACEMENT + "b"
    check_name(HIGH_SURROGATE * 42)
    assert refused(HIGH_SURROGATE * 43) == "is longer than 128 bytes"


def test_python_classifications_do_not_decide() -> None:
    # Python's str.isprintable() calls the combining mark unprintable; Go's
    # strconv.IsPrint accepts it, so the name is readable and compliant.
    check_name("a" + COMBINING_ACUTE)
    # Python's str.isspace() calls U+001C whitespace; Go's tables call it a
    # control character, and the control rule comes first.
    assert refused("\x1c") == "contains a control or format character"


def test_normalize_name() -> None:
    assert normalize_name("a\x01b" + ZWJ + "c") == "abc"
    assert normalize_name("  A B  ") == "a-b"
    assert normalize_name("Bot") == "bot"
    assert normalize_name("é" * 65) == "é" * 64
    assert normalize_name("a" * 127 + "-b") == "a" * 127


def test_clean_signature() -> None:
    assert clean_signature('a"b<c>d' + BACKSLASH + "e") == "abcde"
    assert clean_signature("  bot  ") == "bot"
    assert clean_signature(PRIVATE_USE) == ""
    assert len(clean_signature("a" * 100)) == 64
    assert clean_signature("a" + COMBINING_ACUTE) == "a" + COMBINING_ACUTE


def test_stable_id_valid() -> None:
    assert stable_id_valid("a") is True
    assert stable_id_valid("") is False
    assert stable_id_valid("a" * 512) is True
    assert stable_id_valid("a" * 513) is False
    assert stable_id_valid("é" * 256) is True
    assert stable_id_valid("é" * 256 + "a") is False
    assert stable_id_valid("a\x01b") is False
    assert stable_id_valid("a" + ZWJ + "b") is False
    assert stable_id_valid(HIGH_SURROGATE) is True
    assert stable_id_valid(HIGH_SURROGATE * 171) is False
