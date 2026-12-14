"""Tests of the sending source: checks, hashing, offer values and reads."""

from __future__ import annotations

import hashlib
import os
import pwd
import socket
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest

from peers._errors import InvalidArgumentError
from peers._localpb import local_pb2
from peers._transfer import _policy, _source
from peers._transfer._policy import MAX_DATA_PART_BYTES, Policy
from peers._transfer._source import SourceChanged, open_source


def policy(**overrides: object) -> Policy:
    values: dict[str, object] = {
        "receive_dir": "",
        "receive_quota_mib": 10240,
        "min_free_mib": 1024,
        "no_write_dirs": [],
        "never_send": [],
        "offer_lifetime": 1800.0,
        "resume_window": 300.0,
        "stall_timeout": 120.0,
    }
    values.update(overrides)
    return Policy(**values)  # type: ignore[arg-type]


def recorder() -> tuple[list[tuple[int, str]], Callable[[int, str], None]]:
    calls: list[tuple[int, str]] = []

    def report(kind: int, detail: str) -> None:
        calls.append((kind, detail))

    return calls, report


def test_a_readable_file_opens_and_describes_itself(tmp_path: Path) -> None:
    file = tmp_path / "report.pdf"
    file.write_bytes(b"hello world")
    os.chmod(file, 0o640)
    os.utime(file, (1_700_000_000, 1_700_000_000))
    calls, report = recorder()
    source = open_source(
        policy(), str(file), work_dir=str(tmp_path), note="a note", report=report
    )
    try:
        source.hash()
        offer = source.offer()
        assert offer.path == str(file)
        assert offer.path_bytes == b""
        assert offer.real_path == str(file)
        assert offer.name == "report.pdf"
        assert offer.path_type == "file"
        assert offer.size == 11
        assert offer.sha256 == hashlib.sha256(b"hello world").hexdigest()
        assert offer.mode == 0o640
        assert offer.owner.uid == os.stat(file).st_uid
        assert offer.owner.name
        assert offer.modified == "2023-11-14T22:13:20Z"
        assert offer.delivery == "inline"
        assert offer.note == "a note"
        assert offer.media_type == "application/pdf"
        assert source.inline() == b"hello world"
        source.unchanged()
    finally:
        source.close()
    assert calls == []


def test_a_relative_path_resolves_against_the_working_directory(
    tmp_path: Path,
) -> None:
    file = tmp_path / "file.txt"
    file.write_text("x")
    source = open_source(
        policy(), "file.txt", work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    try:
        assert source.offer().path == str(file)
    finally:
        source.close()


def test_a_leading_home_expands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = tmp_path / "file.txt"
    file.write_text("x")
    monkeypatch.setattr(_source, "own_home", lambda: str(tmp_path))
    source = open_source(
        policy(), "~/file.txt", work_dir="/", note="", report=lambda k, d: None
    )
    try:
        assert source.offer().path == str(file)
    finally:
        source.close()


def test_a_symbolic_link_names_both_paths(tmp_path: Path) -> None:
    target = tmp_path / "real.txt"
    target.write_text("x")
    link = tmp_path / "link.txt"
    link.symlink_to(target)
    source = open_source(
        policy(), str(link), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    try:
        offer = source.offer()
        assert offer.path == str(link)
        assert offer.real_path == str(target)
        assert offer.name == "link.txt"
        assert offer.path_type == "symlink"
    finally:
        source.close()


def _source_with_injected_path(tmp_path: Path, given: str) -> _source.Source:
    real = tmp_path / "file"
    real.write_bytes(b"x")
    fd = os.open(real, os.O_RDONLY | os.O_CLOEXEC)
    return _source.Source(
        fd=fd,
        given=given,
        real_path_bytes=os.fsencode(given),
        path_type="file",
        note="",
        media_type="application/octet-stream",
        file_stat=os.fstat(fd),
    )


def test_a_non_utf8_name_carries_its_bytes(tmp_path: Path) -> None:
    raw_name = b"bad\xff"
    given = os.path.join(str(tmp_path), os.fsdecode(raw_name))
    if sys.platform == "darwin":
        # APFS refuses a name that is not UTF-8, so the bytes are injected.
        source = _source_with_injected_path(tmp_path, given)
    else:
        raw_path = os.path.join(os.fsencode(tmp_path), raw_name)
        fd = os.open(raw_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.write(fd, b"x")
        os.close(fd)
        source = open_source(
            policy(), given, work_dir=str(tmp_path), note="", report=lambda k, d: None
        )
    try:
        offer = source.offer()
        assert offer.name == "bad�"
        assert offer.name_bytes == raw_name
        assert offer.path == given.replace("bad\udcff", "bad�")
        assert offer.path_bytes == os.fsencode(given)
        assert offer.real_path == offer.path
        assert offer.real_path_bytes == os.fsencode(given)
    finally:
        source.close()


def test_a_non_utf8_path_is_compared_by_exact_bytes(tmp_path: Path) -> None:
    raw_dir = os.path.join(os.fsencode(tmp_path), b"bad\xff")
    raw_file = os.path.join(raw_dir, b"file")
    given = os.fsdecode(raw_file)
    entry = os.fsdecode(raw_dir)
    if sys.platform != "darwin":
        os.mkdir(raw_dir)
        fd = os.open(raw_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.write(fd, b"x")
        os.close(fd)
    # APFS refuses a name that is not UTF-8, and the never-send check runs
    # before any open, so the injected path is refused the same way there.
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(never_send=[entry]),
            given,
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert "is under the never-send entry" in caught.value.message
    assert "bad�" in caught.value.message


@pytest.mark.skipif(
    sys.platform != "linux",
    reason="a pseudo file system is refused only on Linux",
)
def test_a_proc_file_is_refused(tmp_path: Path) -> None:
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            "/proc/self/status",
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert "file on a pseudo file system" in caught.value.message


def test_other_file_types_are_refused(tmp_path: Path) -> None:
    directory = tmp_path / "dir"
    directory.mkdir()
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)
    cases = [
        (directory, "is a directory; pack it into one file first"),
        (fifo, "is a FIFO; only a regular file can be sent"),
        (Path(os.devnull), "is a device; only a regular file can be sent"),
    ]
    for path, want in cases:
        with pytest.raises(InvalidArgumentError) as caught:
            open_source(
                policy(),
                str(path),
                work_dir=str(tmp_path),
                note="",
                report=lambda k, d: None,
            )
        assert caught.value.message == f'"{path}" {want}'


def test_a_fifo_is_refused_without_opening_it_for_reading(
    tmp_path: Path,
) -> None:
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)
    opened: list[int] = []

    def writer() -> None:
        try:
            opened.append(os.open(fifo, os.O_WRONLY))
        except OSError:
            opened.append(-1)

    thread = threading.Thread(target=writer, daemon=True)
    thread.start()
    time.sleep(0.2)
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            str(fifo),
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert caught.value.message == (
        f'"{fifo}" is a FIFO; only a regular file can be sent'
    )
    time.sleep(1.0)
    assert thread.is_alive()
    reader = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    try:
        thread.join(timeout=5)
    finally:
        os.close(reader)
    for fd in opened:
        if fd >= 0:
            os.close(fd)


def test_a_socket_is_refused(tmp_path: Path, socket_dir: str) -> None:
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    except OSError as exc:
        pytest.skip(f"this environment cannot create a Unix socket: {exc}")
    sock_path = Path(socket_dir) / "sock"
    sock.bind(str(sock_path))
    try:
        with pytest.raises(InvalidArgumentError) as caught:
            open_source(
                policy(),
                str(sock_path),
                work_dir=str(tmp_path),
                note="",
                report=lambda k, d: None,
            )
        assert caught.value.message == (
            f'"{sock_path}" is a socket; only a regular file can be sent'
        )
    finally:
        sock.close()


@pytest.mark.skipif(
    os.geteuid() == 0,
    reason="root reads a file of mode 000 anyway",
)
def test_an_unreadable_file_is_refused(tmp_path: Path) -> None:
    file = tmp_path / "secret"
    file.write_text("x")
    os.chmod(file, 0)
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            str(file),
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert caught.value.message == (f'cannot open "{file}": permission denied')


def test_a_never_send_hit_is_reported_once(tmp_path: Path) -> None:
    entry = tmp_path / ".ssh"
    entry.mkdir()
    file = entry / "id"
    file.write_text("secret")
    calls, report = recorder()
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(never_send=[str(entry)]),
            str(file),
            work_dir=str(tmp_path),
            note="",
            report=report,
        )
    assert calls == [(local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED, str(file))]
    assert f'"{file}" is under the never-send entry "{entry}"' in caught.value.message


def test_a_second_hard_link_under_an_entry_is_reported(tmp_path: Path) -> None:
    entry = tmp_path / "entry"
    entry.mkdir()
    inside = entry / "id"
    inside.write_text("secret")
    outside = tmp_path / "copy"
    os.link(inside, outside)
    calls, report = recorder()
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(never_send=[str(entry)]),
            str(outside),
            work_dir=str(tmp_path),
            note="",
            report=report,
        )
    assert calls == [(local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED, str(outside))]
    assert f'"{inside}" is under the never-send entry "{entry}"' in caught.value.message


def test_a_missing_path_under_an_entry_is_refused_before_opening(
    tmp_path: Path,
) -> None:
    entry = tmp_path / ".ssh"
    entry.mkdir()
    missing = entry / "missing"
    calls, report = recorder()
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(never_send=[str(entry)]),
            str(missing),
            work_dir=str(tmp_path),
            note="",
            report=report,
        )
    assert "is under the never-send entry" in caught.value.message
    assert calls == [(local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED, str(missing))]


def test_a_long_path_under_an_entry_gets_the_never_send_text(
    tmp_path: Path,
) -> None:
    calls, report = recorder()
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(never_send=[str(tmp_path)]),
            "./" * 2048 + "file",
            work_dir=str(tmp_path),
            note="",
            report=report,
        )
    assert "is under the never-send entry" in caught.value.message
    assert calls and calls[0][0] == local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED


def test_kernel_resolution_refuses_bad_components(tmp_path: Path) -> None:
    (tmp_path / "f").write_text("x")
    cases = [
        ("missing/../f", "no such file or directory"),
        ("f/../f", "not a directory"),
        ("f/", "not a directory"),
    ]
    for given, cause in cases:
        absolute = os.path.join(str(tmp_path), given)
        with pytest.raises(InvalidArgumentError) as caught:
            open_source(
                policy(),
                given,
                work_dir=str(tmp_path),
                note="",
                report=lambda k, d: None,
            )
        assert caught.value.message == f'cannot open "{absolute}": {cause}'


def test_a_symbolic_link_loop_is_a_cannot_open(tmp_path: Path) -> None:
    loop = tmp_path / "loop"
    loop.symlink_to(loop)
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            str(loop),
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert caught.value.message == (
        f'cannot open "{loop}": too many levels of symbolic links'
    )


def test_a_fifo_under_an_entry_is_refused_without_opening(tmp_path: Path) -> None:
    entry = tmp_path / ".ssh"
    entry.mkdir()
    fifo = entry / "fifo"
    os.mkfifo(fifo)
    calls, report = recorder()
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(never_send=[str(entry)]),
            str(fifo),
            work_dir=str(tmp_path),
            note="",
            report=report,
        )
    assert "is under the never-send entry" in caught.value.message
    assert calls == [(local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED, str(fifo))]


def test_a_missing_4097_byte_path_names_the_limit(tmp_path: Path) -> None:
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            "./" * 2048 + "missing",
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert caught.value.message == "the path is longer than 4096 bytes"


def test_a_home_path_keeps_a_double_slash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = tmp_path / "etc"
    directory.mkdir()
    (directory / "hosts").write_text("x")
    monkeypatch.setattr(_source, "own_home", lambda: str(tmp_path))
    source = open_source(
        policy(),
        "~//etc/hosts",
        work_dir="/",
        note="",
        report=lambda k, d: None,
    )
    try:
        assert source.offer().path == str(tmp_path) + "//etc/hosts"
    finally:
        source.close()


def test_the_given_leg_reports_the_resolved_path(tmp_path: Path) -> None:
    entry = tmp_path / ".ssh"
    entry.mkdir()
    target = tmp_path / "o"
    target.mkdir()
    (target / "f").write_text("x")
    link = entry / "l"
    link.symlink_to(target / "f")
    calls, report = recorder()
    with pytest.raises(InvalidArgumentError):
        open_source(
            policy(never_send=[str(entry)]),
            str(link),
            work_dir=str(tmp_path),
            note="",
            report=report,
        )
    assert calls == [(local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED, str(target / "f"))]
    (entry / "id").write_text("x")
    calls, report = recorder()
    with pytest.raises(InvalidArgumentError):
        open_source(
            policy(never_send=[str(entry)]),
            str(tmp_path / ".ssh" / ".." / ".ssh" / "id"),
            work_dir=str(tmp_path),
            note="",
            report=report,
        )
    assert calls == [(local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED, str(entry / "id"))]


def test_the_directory_leg_is_resolved_with_search_permission(
    tmp_path: Path,
) -> None:
    if not sys.platform.startswith("linux"):
        pytest.skip("O_PATH on the parent directory is Linux's")
    entry = tmp_path / ".ssh"
    entry.mkdir()
    link = tmp_path / "linkdir"
    link.symlink_to(entry)
    os.chmod(entry, 0o311)
    try:
        with pytest.raises(InvalidArgumentError) as caught:
            open_source(
                policy(never_send=[str(entry)]),
                str(link / "missing"),
                work_dir=str(tmp_path),
                note="",
                report=lambda k, d: None,
            )
        assert "is under the never-send entry" in caught.value.message
    finally:
        os.chmod(entry, 0o700)


def test_a_symbolic_link_to_a_fifo_is_refused_without_opening(
    tmp_path: Path,
) -> None:
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)
    link = tmp_path / "link"
    link.symlink_to(fifo)
    opened: list[int] = []

    def writer() -> None:
        try:
            opened.append(os.open(fifo, os.O_WRONLY))
        except OSError:
            opened.append(-1)

    thread = threading.Thread(target=writer, daemon=True)
    thread.start()
    time.sleep(0.2)
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            str(link),
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert caught.value.message == (
        f'"{link}" is a FIFO; only a regular file can be sent'
    )
    time.sleep(1.0)
    assert thread.is_alive()
    reader = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    try:
        thread.join(timeout=5)
    finally:
        os.close(reader)
    for fd in opened:
        if fd >= 0:
            os.close(fd)


def test_a_kernel_proc_file_is_refused_before_the_read(
    tmp_path: Path,
) -> None:
    if not sys.platform.startswith("linux"):
        pytest.skip("procfs is Linux's")
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            "/proc/kmsg",
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert caught.value.message == (
        '"/proc/kmsg" is a file on a pseudo file system; '
        "only a regular file can be sent"
    )


def test_a_dangling_link_reports_the_directory_form(tmp_path: Path) -> None:
    entry = tmp_path / ".ssh"
    entry.mkdir()
    link = entry / "dl"
    link.symlink_to(entry / "nowhere")
    calls, report = recorder()
    with pytest.raises(InvalidArgumentError):
        open_source(
            policy(never_send=[str(entry)]),
            str(link),
            work_dir=str(tmp_path),
            note="",
            report=report,
        )
    assert calls == [(local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED, str(link))]


def test_a_passwd_read_failure_is_a_cannot_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = tmp_path / "file"
    file.write_text("x")

    def broken() -> list[str]:
        raise _policy.PolicyError("cannot read /etc/passwd: permission denied")

    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(_policy, "_passwd_homes", broken)
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(never_send=["~/.ssh"]),
            str(file),
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert caught.value.message == (
        f'cannot open "{file}": cannot read /etc/passwd: permission denied'
    )


def test_a_forty_one_link_chain_is_refused(tmp_path: Path) -> None:
    target = tmp_path / "target"
    target.write_text("x")
    current = target
    for index in range(41):
        link = tmp_path / f"link{index}"
        link.symlink_to(current)
        current = link
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            str(current),
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert caught.value.message == (
        f'cannot open "{current}": too many levels of symbolic links'
    )


def test_the_path_and_note_limits(tmp_path: Path) -> None:
    file = tmp_path / "file"
    file.write_text("x")
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            "./" * 2048 + "file",
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert caught.value.message == "the path is longer than 4096 bytes"
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            str(file),
            work_dir=str(tmp_path),
            note="a" * 4097,
            report=lambda k, d: None,
        )
    assert caught.value.message == "the note is longer than 4096 bytes"


def test_a_never_send_hit_is_checked_before_the_lengths(tmp_path: Path) -> None:
    entry = tmp_path / ".ssh"
    entry.mkdir()
    file = entry / "id"
    file.write_text("secret")
    calls, report = recorder()
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(never_send=[str(entry)]),
            str(file),
            work_dir=str(tmp_path),
            note="a" * 4097,
            report=report,
        )
    assert calls == [(local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED, str(file))]
    assert f'"{file}" is under the never-send entry "{entry}"' in caught.value.message


def test_a_name_that_cannot_be_offered_is_refused(tmp_path: Path) -> None:
    file = tmp_path / "bad\\name"
    file.write_text("x")
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            str(file),
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert "has a name that cannot be offered" in caught.value.message


def test_the_encoded_data_part_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = tmp_path / "file"
    file.write_text("x")
    monkeypatch.setattr(
        _source,
        "_encoded_data_part_size",
        lambda **kwargs: MAX_DATA_PART_BYTES + 1,
    )
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            str(file),
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert caught.value.message.startswith("offer too large:")


def test_unchanged_detects_a_rewrite(tmp_path: Path) -> None:
    file = tmp_path / "file"
    file.write_text("hello")
    source = open_source(
        policy(), str(file), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    try:
        source.hash()
        with open(file, "ab") as handle:
            handle.write(b"more")
        with pytest.raises(SourceChanged):
            source.unchanged()
    finally:
        source.close()


def test_unchanged_looks_only_at_the_pinned_descriptor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = tmp_path / "file"
    file.write_text("hello")
    source = open_source(
        policy(), str(file), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    try:
        source.hash()

        def forbidden(path: object, *args: object, **kwargs: object) -> object:
            raise AssertionError("the engine looked the path up by name")

        monkeypatch.setattr(os, "stat", forbidden)
        source.unchanged()
        assert source.inline() == b"hello"
    finally:
        source.close()


def test_a_rename_replacement_changes_the_pinned_inode(tmp_path: Path) -> None:
    file = tmp_path / "file"
    file.write_text("hello")
    source = open_source(
        policy(), str(file), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    try:
        source.hash()
        replacement = tmp_path / "replacement"
        replacement.write_text("other")
        time.sleep(0.01)
        os.replace(replacement, file)
        with pytest.raises(SourceChanged):
            source.unchanged()
        assert source.inline() == b"hello"
        assert source.offer().sha256 == hashlib.sha256(b"hello").hexdigest()
    finally:
        source.close()


def test_a_replaced_symlink_leaves_the_pinned_target_unchanged(
    tmp_path: Path,
) -> None:
    target = tmp_path / "target.txt"
    target.write_text("hello")
    link = tmp_path / "link.txt"
    link.symlink_to(target)
    source = open_source(
        policy(), str(link), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    try:
        source.hash()
        replacement = tmp_path / "replacement"
        replacement.write_text("other")
        os.replace(replacement, link)
        source.unchanged()
        assert source.inline() == b"hello"
        offer = source.offer()
        assert offer.path_type == "symlink"
        assert offer.real_path == str(target)
        assert offer.sha256 == hashlib.sha256(b"hello").hexdigest()
    finally:
        source.close()


def test_the_delivery_boundary(tmp_path: Path) -> None:
    inline = tmp_path / "inline.bin"
    inline.write_bytes(b"a" * 750_000)
    channel = tmp_path / "channel.bin"
    channel.write_bytes(b"b" * 750_001)
    inline_source = open_source(
        policy(), str(inline), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    channel_source = open_source(
        policy(),
        str(channel),
        work_dir=str(tmp_path),
        note="",
        report=lambda k, d: None,
    )
    try:
        inline_source.hash()
        channel_source.hash()
        assert inline_source.offer().delivery == "inline"
        assert channel_source.offer().delivery == "channel"
        assert len(inline_source.inline()) == 750_000
        assert channel_source.inline() == b""
        assert channel_source.read_block(0, 65536) == b"b" * 65536
        assert channel_source.read_block(749_999, 2) == b"bb"
    finally:
        inline_source.close()
        channel_source.close()


def test_a_changed_block_is_not_returned(tmp_path: Path) -> None:
    file = tmp_path / "channel.bin"
    file.write_bytes(b"c" * 800_000)
    source = open_source(
        policy(), str(file), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    try:
        source.hash()
        fd = os.open(file, os.O_WRONLY)
        try:
            os.pwrite(fd, b"X", 100)
        finally:
            os.close(fd)
        with pytest.raises(SourceChanged):
            source.read_block(0, 65536)
        with pytest.raises(SourceChanged):
            source.read_block(-1, 1)
        with pytest.raises(SourceChanged):
            source.read_block(0, 900_000)
    finally:
        source.close()


def test_read_block_is_for_channel_only(tmp_path: Path) -> None:
    file = tmp_path / "small"
    file.write_text("x")
    source = open_source(
        policy(), str(file), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    try:
        source.hash()
        with pytest.raises(SourceChanged):
            source.read_block(0, 1)
    finally:
        source.close()


def test_hash_reports_a_short_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = tmp_path / "file"
    file.write_text("hello")
    source = open_source(
        policy(), str(file), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    try:
        monkeypatch.setattr(os, "pread", lambda fd, n, off: b"")
        with pytest.raises(SourceChanged):
            source.hash()

        def broken(fd: int, n: int, off: int) -> bytes:
            raise OSError("boom")

        monkeypatch.setattr(os, "pread", broken)
        with pytest.raises(SourceChanged):
            source.hash()
    finally:
        source.close()


def test_an_unknown_media_type_is_the_octet_stream(tmp_path: Path) -> None:
    file = tmp_path / "file.zzzzunknown"
    file.write_text("x")
    source = open_source(
        policy(), str(file), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    try:
        assert source.offer().media_type == "application/octet-stream"
    finally:
        source.close()


def test_a_file_above_the_safe_size_is_refused_before_reading() -> None:
    fake = cast(os.stat_result, SimpleNamespace(st_size=2**53))
    with pytest.raises(InvalidArgumentError) as caught:
        _source._check_size(fake, "/a/b")
    assert caught.value.message == '"/a/b" is larger than 9007199254740991 bytes'


def test_an_unsupported_platform_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    file = tmp_path / "file"
    file.write_text("x")
    monkeypatch.setattr(sys, "platform", "win32")
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            str(file),
            work_dir=str(tmp_path),
            note="",
            report=lambda k, d: None,
        )
    assert caught.value.message == (f'cannot open "{file}": unsupported platform')


def test_the_media_type_extension_rule() -> None:
    assert _source._media_type("a.pdf") == "application/pdf"
    assert _source._media_type("a.PDF") == "application/pdf"
    assert _source._media_type("a.csv") == "text/csv"
    assert _source._media_type("a.mjs") == "text/javascript"
    assert _source._media_type("a.ico") == "image/vnd.microsoft.icon"
    assert _source._media_type("a.json") == "application/json"
    assert _source._media_type(".json") == "application/octet-stream"
    assert _source._media_type("x.İCO") == "application/octet-stream"
    assert _source._media_type("noext") == "application/octet-stream"


def test_a_note_with_a_lone_surrogate_becomes_a_replacement_character(
    tmp_path: Path,
) -> None:
    file = tmp_path / "file"
    file.write_text("x")
    source = open_source(
        policy(),
        str(file),
        work_dir=str(tmp_path),
        note="bad\udcff",
        report=lambda k, d: None,
    )
    try:
        assert source.offer().note == "bad�"
    finally:
        source.close()
    with pytest.raises(InvalidArgumentError) as caught:
        open_source(
            policy(),
            str(file),
            work_dir=str(tmp_path),
            note="\udcff" * 2000,
            report=lambda k, d: None,
        )
    assert caught.value.message == "the note is longer than 4096 bytes"


def test_the_owner_name_is_empty_when_the_lookup_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        pwd,
        "getpwuid",
        lambda uid: SimpleNamespace(pw_name="a" * 257),
    )
    assert _source._owner_name(1) == ""
    monkeypatch.setattr(
        pwd, "getpwuid", lambda uid: SimpleNamespace(pw_name="bad\udcff")
    )
    assert _source._owner_name(1) == "bad�"

    def missing(uid: int) -> object:
        raise KeyError(uid)

    monkeypatch.setattr(pwd, "getpwuid", missing)
    assert _source._owner_name(1) == ""


def test_close_is_idempotent(tmp_path: Path) -> None:
    file = tmp_path / "file"
    file.write_text("x")
    source = open_source(
        policy(), str(file), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    source.close()
    source.close()


def test_read_block_after_close_is_refused(tmp_path: Path) -> None:
    file = tmp_path / "channel.bin"
    file.write_bytes(b"c" * 800_000)
    source = open_source(
        policy(), str(file), work_dir=str(tmp_path), note="", report=lambda k, d: None
    )
    source.hash()
    source.close()
    with pytest.raises(SourceChanged):
        source.read_block(0, 65536)
