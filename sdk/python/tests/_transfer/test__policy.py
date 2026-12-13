"""Tests of the file policy, the fixed sizes and the shared engine texts."""

from __future__ import annotations

import errno
import json
import os
import pwd
import sys
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace

import pytest

from peers._localpb import local_pb2
from peers._transfer import _policy
from peers._transfer._policy import (
    INLINE_MAX,
    MAX_DATA_PART_BYTES,
    MAX_DETAIL_BYTES,
    Policy,
    PolicyError,
    cause_text,
    clip_detail,
    expand_entries,
    expand_with_source,
    own_home,
    parse_policy,
    quote_untrusted,
)


def valid_policy() -> local_pb2.FilePolicy:
    p = local_pb2.FilePolicy(
        receive_dir="/srv/received",
        receive_quota_mib=10240,
        min_free_mib=1024,
        no_write_dirs=["/etc", "~/secret", "ssh"],
        never_send=["/home/u/.ssh", "~/.aws"],
    )
    p.offer_lifetime.seconds = 1800
    p.resume_window.seconds = 300
    p.stall_timeout.seconds = 120
    return p


def test_fixed_sizes_match_the_contract() -> None:
    assert INLINE_MAX == 750_000
    assert MAX_DATA_PART_BYTES == 131_072
    assert MAX_DETAIL_BYTES == 256
    assert _policy.BLOCK_SIZE == 65_536
    assert _policy.MAX_PATH_BYTES == 4096
    assert _policy.MAX_NOTE_BYTES == 4096
    assert _policy.MAX_NAME_BYTES == 255
    assert _policy.MAX_OWNER_BYTES == 256
    assert _policy.MAX_MEDIA_TYPE == 127
    assert _policy.SEGMENT_BYTES == 67_108_864
    assert _policy.MAX_RESUMES == 16
    assert _policy.READY_TIMEOUT == 30.0


def test_a_complete_answer_converts_member_by_member() -> None:
    policy = parse_policy(valid_policy())
    assert policy == Policy(
        receive_dir="/srv/received",
        receive_quota_mib=10240,
        min_free_mib=1024,
        no_write_dirs=["/etc", "~/secret", "ssh"],
        never_send=["/home/u/.ssh", "~/.aws"],
        offer_lifetime=1800.0,
        resume_window=300.0,
        stall_timeout=120.0,
    )


def test_an_empty_receiving_directory_and_empty_lists_are_accepted() -> None:
    p = valid_policy()
    p.receive_dir = ""
    p.ClearField("no_write_dirs")
    p.ClearField("never_send")
    policy = parse_policy(p)
    assert policy.receive_dir == ""
    assert policy.no_write_dirs == []
    assert policy.never_send == []


def _zero_lifetime(p: local_pb2.FilePolicy) -> None:
    p.offer_lifetime.seconds = 0
    p.offer_lifetime.nanos = 0


@pytest.mark.parametrize(
    ("edit", "want"),
    [
        (lambda p: setattr(p, "receive_quota_mib", 0), "files.receive_quota_mib"),
        (
            lambda p: setattr(p, "receive_quota_mib", 1_048_577),
            "files.receive_quota_mib",
        ),
        (lambda p: p.ClearField("offer_lifetime"), "files.offer_lifetime"),
        (_zero_lifetime, "files.offer_lifetime"),
        (lambda p: p.ClearField("resume_window"), "files.resume_window"),
        (lambda p: setattr(p.resume_window, "seconds", -1), "files.resume_window"),
        (lambda p: p.ClearField("stall_timeout"), "files.stall_timeout"),
        (lambda p: p.no_write_dirs.append(""), "files.no_write_dirs"),
        (lambda p: p.no_write_dirs.append("a/b"), "files.no_write_dirs"),
        (lambda p: p.never_send.append(""), "files.never_send"),
        (lambda p: p.never_send.append("secrets"), "files.never_send"),
    ],
)
def test_each_bad_value_is_refused_with_its_member(
    edit: Callable[[local_pb2.FilePolicy], None], want: str
) -> None:
    p = valid_policy()
    edit(p)
    with pytest.raises(PolicyError) as caught:
        parse_policy(p)
    assert want in str(caught.value)


def test_a_bad_duration_is_written_in_go_s_form() -> None:
    p = valid_policy()
    p.resume_window.seconds = -90
    p.resume_window.nanos = 0
    with pytest.raises(PolicyError) as caught:
        parse_policy(p)
    assert "got -1m30s" in str(caught.value)


def test_a_missing_policy_is_refused() -> None:
    with pytest.raises(PolicyError, match="the Broker returned no policy"):
        parse_policy(None)


def test_a_tiny_positive_duration_is_accepted() -> None:
    p = valid_policy()
    p.offer_lifetime.seconds = 0
    p.offer_lifetime.nanos = 1
    assert parse_policy(p).offer_lifetime == pytest.approx(1e-9)


def test_expand_entries_for_an_ordinary_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(os, "geteuid", lambda: 4242)
    monkeypatch.setenv("HOME", "/home/u/")
    assert own_home() == "/home/u/"
    assert expand_entries(["~/.ssh", "/etc", "ssh"]) == [
        "/home/u/.ssh",
        "/etc",
        "ssh",
    ]


def test_own_home_uses_home_then_the_account_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(os, "geteuid", lambda: 4242)
    monkeypatch.setattr(
        pwd,
        "getpwuid",
        lambda uid: SimpleNamespace(pw_dir="/home/passwd"),
    )
    monkeypatch.setenv("HOME", "/home/abs")
    assert own_home() == "/home/abs"
    monkeypatch.setenv("HOME", "relative")
    assert own_home() == "/home/passwd"
    monkeypatch.delenv("HOME", raising=False)
    assert own_home() == "/home/passwd"


def test_expand_entries_for_root_covers_every_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(
        _policy,
        "_passwd_homes",
        lambda: ["/root", "/home/alice", "/root", ""],
    )
    assert expand_entries(["~/.ssh", "/etc"]) == [
        "/root/.ssh",
        "/home/alice/.ssh",
        "/etc",
    ]


def test_expand_entries_keeps_a_double_slash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(os, "geteuid", lambda: 4242)
    monkeypatch.setenv("HOME", "/home/u")
    assert expand_entries(["~//etc/hosts"]) == ["/home/u//etc/hosts"]


def test_darwin_root_homes_add_the_users_directories(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(_policy, "_passwd_homes", lambda: ["/var/root", "/root"])
    monkeypatch.setattr(_policy, "_users_homes", lambda: ["/Users/alice", "/Users/bob"])
    assert expand_entries(["~/.ssh", "/etc"]) == [
        "/var/root/.ssh",
        "/root/.ssh",
        "/Users/alice/.ssh",
        "/Users/bob/.ssh",
        "/etc",
    ]


def test_users_homes_does_not_follow_links(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entries = [
        SimpleNamespace(
            name="alice",
            path="/Users/alice",
            is_dir=lambda follow_symlinks: True,
        ),
        SimpleNamespace(
            name="link",
            path="/Users/link",
            is_dir=lambda follow_symlinks: False,
        ),
        SimpleNamespace(
            name="Shared",
            path="/Users/Shared",
            is_dir=lambda follow_symlinks: True,
        ),
    ]

    class FakeScan:
        def __enter__(self) -> object:
            return self

        def __iter__(self) -> object:
            return iter(entries)

        def __exit__(self, *args: object) -> None:
            return None

    monkeypatch.setattr(os, "scandir", lambda path: FakeScan())
    assert _policy._users_homes() == ["/Users/alice"]


def test_a_read_failure_refuses_the_send(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def denied(*args: object, **kwargs: object) -> object:
        raise OSError(errno.EACCES, "denied")

    monkeypatch.setattr(_policy, "open", denied, raising=False)
    with pytest.raises(PolicyError) as caught:
        _policy._passwd_homes()
    assert "cannot read /etc/passwd" in str(caught.value)
    monkeypatch.setattr(os, "scandir", denied)
    with pytest.raises(PolicyError) as caught:
        _policy._users_homes()
    assert "cannot read /Users" in str(caught.value)


def test_expand_with_source_keeps_the_configured_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(os, "geteuid", lambda: 4242)
    monkeypatch.setenv("HOME", "/home/u")
    assert expand_with_source(["~/.ssh", "/etc"]) == [
        ("~/.ssh", "/home/u/.ssh"),
        ("/etc", "/etc"),
    ]


def test_a_missing_account_is_a_policy_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(uid: int) -> object:
        raise KeyError(uid)

    monkeypatch.setattr(os, "geteuid", lambda: 1234)
    monkeypatch.delenv("HOME", raising=False)
    monkeypatch.setattr(pwd, "getpwuid", missing)
    with pytest.raises(PolicyError, match="uid 1234"):
        own_home()


def test_quote_untrusted_and_invalid_argument() -> None:
    assert quote_untrusted('a"b') == '"a\\"b"'
    assert quote_untrusted("a\\b") == '"a\\\\b"'
    assert quote_untrusted("a" + chr(0x0A) + "b") == '"a\\u000ab"'
    assert quote_untrusted("a" + chr(0x2028) + "b") == '"a\\u2028b"'
    assert quote_untrusted("a<b>&/c") == '"a<b>&/c"'
    assert quote_untrusted(chr(0xE9)) == '"' + chr(0xE9) + '"'
    assert quote_untrusted(chr(0x1F600)) == '"' + chr(0x1F600) + '"'
    assert quote_untrusted(chr(0xDCFF)) == '"' + chr(0xFFFD) + '"'
    assert quote_untrusted(chr(0xE0041)) == '"\\udb40\\udc41"'
    error = _policy.invalid_argument("refused")
    assert error.message == "refused"
    assert str(error) == "invalid_argument: refused"


def test_quote_untrusted_escapes_the_variation_selectors() -> None:
    assert quote_untrusted(chr(0xFE00)) == '"\\ufe00"'
    assert quote_untrusted(chr(0xFE0F)) == '"\\ufe0f"'
    assert quote_untrusted(chr(0xE0100)) == '"\\udb40\\udd00"'
    assert quote_untrusted(chr(0xE01EF)) == '"\\udb40\\uddef"'
    for neighbour in (0xFDFF, 0xFE10, 0xE00FF, 0xE01F0):
        assert quote_untrusted(chr(neighbour)) == '"' + chr(neighbour) + '"'


def test_quote_untrusted_matches_the_shared_vectors() -> None:
    root = Path(__file__).resolve().parents[4]
    path = root / "test/conformance/testdata/notice-quoting.json"
    cases = json.loads(path.read_text(encoding="utf-8"))
    for case in cases:
        expected = bytes.fromhex(case["output_hex"])
        data = bytes.fromhex(case["input_hex"])
        text = data.decode("utf-8", "surrogateescape")
        full = quote_untrusted(text).encode("utf-8")
        if len(full) > case["max"]:
            continue
        assert full == expected, case["name"]


def test_cause_text() -> None:
    assert cause_text(OSError(errno.EACCES, "Permission denied")) == "permission denied"
    assert cause_text(RuntimeError("boom")) == "boom"
    assert cause_text(OSError()) == "OSError"
    assert (
        cause_text(OSError(errno.EINVAL, "the attribute is malformed"))
        == "the attribute is malformed"
    )
    assert (
        cause_text(OSError(errno.ELOOP, os.strerror(errno.ELOOP)))
        == "too many levels of symbolic links"
    )


def test_clip_detail_cuts_on_a_character_boundary() -> None:
    assert clip_detail("short") == "short"
    text = "é" * 1000
    clipped = clip_detail(text)
    assert len(clipped.encode("utf-8")) == 1024
    assert clipped == "é" * 512
