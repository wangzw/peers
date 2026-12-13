"""Tests of the C library calls, each on the platform it serves."""

from __future__ import annotations

import ctypes
import errno
import os
import pwd
import struct
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from peers._transfer import _libc
from peers._transfer._policy import cause_text


def _new_file(path: Path) -> int:
    return os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)


def _setxattr(path: Path, name: str, value: bytes) -> None:
    # Linux's os.setxattr is absent from macOS's typeshed, so reach it as Any.
    cast(Any, os).setxattr(path, name, value)


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="f_type is the Linux file-system type",
)
def test_linux_filesystem_type_is_an_integer(tmp_path: Path) -> None:
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        value = _libc.filesystem_type(fd)
    finally:
        os.close(fd)
    assert isinstance(value, int)
    assert not _libc.pseudo_filesystem(value)


@pytest.mark.skipif(
    sys.platform != "darwin",
    reason="f_fstypename is the macOS file-system type",
)
def test_darwin_filesystem_type_is_a_name(tmp_path: Path) -> None:
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        value = _libc.filesystem_type(fd)
    finally:
        os.close(fd)
    assert isinstance(value, str)
    assert value in ("apfs", "hfs", "hfsx")


def test_case_insensitive_by_platform(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "linux")
    assert _libc.case_insensitive(0) is False
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(os, "fpathconf", lambda fd, name: 1)
    assert _libc.case_insensitive(0) is False
    monkeypatch.setattr(os, "fpathconf", lambda fd, name: 0)
    assert _libc.case_insensitive(0) is True

    def broken(fd: int, name: int) -> int:
        raise OSError(errno.EINVAL, "bad")

    monkeypatch.setattr(os, "fpathconf", broken)
    assert _libc.case_insensitive(0) is True
    monkeypatch.setattr(sys, "platform", "win32")
    assert _libc.case_insensitive(0) is False


def test_memory_backed_types() -> None:
    assert _libc.memory_backed(_libc._TMPFS_MAGIC) is True
    assert _libc.memory_backed(_libc._RAMFS_MAGIC) is True
    assert _libc.memory_backed(0xEF53) is False
    assert _libc.memory_backed("tmpfs") is True
    assert _libc.memory_backed("apfs") is False


def test_pseudo_file_systems() -> None:
    assert _libc.pseudo_filesystem(_libc._PROC_MAGIC) is True
    assert _libc.pseudo_filesystem(0xEF53) is False
    assert _libc.pseudo_filesystem("procfs") is False


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="a descriptor's path comes from /proc on Linux",
)
def test_linux_descriptor_path(tmp_path: Path) -> None:
    target = tmp_path / "file"
    fd = _new_file(target)
    try:
        assert _libc.descriptor_path(fd) == os.fsencode(target)
    finally:
        os.close(fd)


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="a descriptor's path comes from /proc on Linux",
)
def test_linux_descriptor_path_strips_a_deleted_suffix(tmp_path: Path) -> None:
    target = tmp_path / "file"
    fd = _new_file(target)
    try:
        os.unlink(target)
        assert _libc.descriptor_path(fd) == os.fsencode(target)
    finally:
        os.close(fd)


@pytest.mark.skipif(
    sys.platform != "darwin",
    reason="a descriptor's path comes from F_GETPATH on macOS",
)
def test_darwin_descriptor_path(tmp_path: Path) -> None:
    target = tmp_path / "file"
    fd = _new_file(target)
    try:
        assert _libc.descriptor_path(fd) == os.fsencode(target)
    finally:
        os.close(fd)


def test_rename_no_replace(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.write_text("content")
    directory_fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        _libc.rename_no_replace(directory_fd, "source", directory_fd, "target")
        assert (tmp_path / "target").read_text() == "content"
        assert not source.exists()
        (tmp_path / "taken").write_text("other")
        with pytest.raises(FileExistsError):
            _libc.rename_no_replace(directory_fd, "target", directory_fd, "taken")
        assert (tmp_path / "taken").read_text() == "other"
    finally:
        os.close(directory_fd)


def test_fallocate_allocates_the_range(tmp_path: Path) -> None:
    target = tmp_path / "file"
    fd = _new_file(target)
    try:
        _libc.fallocate(fd, 0, 4096)
        os.ftruncate(fd, 4096)
    finally:
        os.close(fd)
    assert target.stat().st_size == 4096


@pytest.mark.skipif(
    sys.platform != "darwin",
    reason="macOS preallocates with F_PREALLOCATE, not fallocate(2)",
)
def test_darwin_allocation_never_resolves_the_linux_symbols(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse() -> Any:
        raise AssertionError("the Linux fallocate symbol was resolved")

    monkeypatch.setattr(_libc, "_libc", refuse)
    fd = _new_file(tmp_path / "file")
    try:
        _libc.fallocate(fd, 0, 4096)
    finally:
        os.close(fd)


def _raw_fallocate(fd: int, offset: int, length: int) -> OSError | None:
    import ctypes

    libc = ctypes.CDLL(None, use_errno=True)
    try:
        function = libc.fallocate64
    except AttributeError:
        function = libc.fallocate
    function.argtypes = [
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_longlong,
        ctypes.c_longlong,
    ]
    function.restype = ctypes.c_int
    if function(fd, 0, offset, length) != 0:
        err = ctypes.get_errno()
        return OSError(err, os.strerror(err))
    return None


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="fallocate(2) is Linux's, and it extends the file on a write-only descriptor",
)
def test_fallocate_succeeds_on_a_write_only_descriptor(tmp_path: Path) -> None:
    path = tmp_path / "file"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        _libc.fallocate(fd, 0, 4096)
        size = os.fstat(fd).st_size
        if size >= 4096:
            return
        probe = os.open(path, os.O_RDWR | os.O_CLOEXEC)
        try:
            error = _raw_fallocate(probe, 0, 4096)
        finally:
            os.close(probe)
        if error is not None:
            if error.errno in (
                errno.EOPNOTSUPP,
                errno.ENOSYS,
                errno.EINVAL,
            ):
                pytest.skip("the file system does not allocate with fallocate(2)")
            raise error
        assert size >= 4096, "the write-only fallocate left the file short"
    finally:
        os.close(fd)


def test_case_insensitive_path_by_platform(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(sys, "platform", "linux")
    assert _libc.case_insensitive_path("/x/y") is False
    monkeypatch.setattr(sys, "platform", "win32")
    assert _libc.case_insensitive_path("/x/y") is False


def test_a_missing_c_symbol_raises_an_os_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_libc, "_libc", lambda: SimpleNamespace())
    fd = os.open(os.devnull, os.O_RDONLY | os.O_CLOEXEC)
    try:
        with pytest.raises(OSError) as caught:
            _libc.filesystem_type(fd)
    finally:
        os.close(fd)
    assert caught.value.errno == errno.ENOSYS


def _acl_data(entries: list[tuple[int, int, int]]) -> bytes:
    payload = struct.pack("<I", 2)
    for entry in entries:
        payload += struct.pack("<HHI", *entry)
    return payload


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="system.posix_acl_access is the Linux ACL xattr",
)
def test_linux_acl_parser_reads_named_entries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        monkeypatch.setattr(
            os,
            "getxattr",
            lambda path, name: _acl_data(
                [
                    (0x01, 7, 0xFFFFFFFF),
                    (0x02, 7, 4321),
                    (0x04, 5, 0xFFFFFFFF),
                    (0x10, 7, 0xFFFFFFFF),
                    (0x20, 5, 0xFFFFFFFF),
                ]
            ),
        )
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is True

        monkeypatch.setattr(
            os,
            "getxattr",
            lambda path, name: _acl_data(
                [
                    (0x01, 7, 0xFFFFFFFF),
                    (0x08, 7, 4321),
                    (0x04, 5, 0xFFFFFFFF),
                    (0x10, 7, 0xFFFFFFFF),
                    (0x20, 5, 0xFFFFFFFF),
                ]
            ),
        )
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is True

        monkeypatch.setattr(
            os,
            "getxattr",
            lambda path, name: _acl_data(
                [
                    (0x01, 7, 0xFFFFFFFF),
                    (0x02, 2, 4321),
                    (0x04, 5, 0xFFFFFFFF),
                    (0x10, 0, 0xFFFFFFFF),
                    (0x20, 5, 0xFFFFFFFF),
                ]
            ),
        )
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is True

        monkeypatch.setattr(
            os,
            "getxattr",
            lambda path, name: _acl_data(
                [
                    (0x01, 7, 0xFFFFFFFF),
                    (0x04, 5, 0xFFFFFFFF),
                    (0x20, 5, 0xFFFFFFFF),
                ]
            ),
        )
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is False

        monkeypatch.setattr(os, "getxattr", lambda path, name: b"")
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is False

        for malformed in (b"\x02", struct.pack("<I", 9)):
            monkeypatch.setattr(os, "getxattr", lambda path, name, data=malformed: data)
            with pytest.raises(OSError) as caught:
                _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid)
            assert caught.value.strerror == "the attribute is malformed"
    finally:
        os.close(fd)


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="system.posix_acl_access is the Linux ACL xattr",
)
def test_linux_acl_errors_without_an_acl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)

    def missing(path: str, name: str) -> bytes:
        raise OSError(errno.ENODATA, "no data")

    def unsupported(path: str, name: str) -> bytes:
        raise OSError(errno.ENOTSUP, "not supported")

    try:
        monkeypatch.setattr(os, "getxattr", missing)
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is False
        monkeypatch.setattr(os, "getxattr", unsupported)
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is False

        def denied(path: str, name: str) -> bytes:
            raise OSError(errno.EACCES, "denied")

        monkeypatch.setattr(os, "getxattr", denied)
        with pytest.raises(OSError) as caught:
            _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid)
        assert caught.value.errno == errno.EACCES
        assert (caught.value.strerror or "").startswith(
            "cannot read the access control list: "
        )
    finally:
        os.close(fd)


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="system.posix_acl_access is the Linux ACL xattr",
)
def test_linux_acl_grants_write_to_another_user(tmp_path: Path) -> None:
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is False
        other = os.geteuid() + 1
        data = _acl_data(
            [
                (0x01, 7, 0xFFFFFFFF),
                (0x02, 7, other),
                (0x04, 5, 0xFFFFFFFF),
                (0x10, 7, 0xFFFFFFFF),
                (0x20, 5, 0xFFFFFFFF),
            ]
        )
        try:
            _setxattr(tmp_path, "system.posix_acl_access", data)
        except OSError as exc:
            pytest.skip(f"the file system refuses ACLs: {exc}")
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is True
        read_only = _acl_data(
            [
                (0x01, 7, 0xFFFFFFFF),
                (0x04, 5, 0xFFFFFFFF),
                (0x20, 5, 0xFFFFFFFF),
            ]
        )
        _setxattr(tmp_path, "system.posix_acl_access", read_only)
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is False
    finally:
        os.close(fd)


def _set_acl(directory: Path, acl: str) -> tuple[bool, str]:
    result = subprocess.run(
        ["/bin/chmod", "+a", acl, str(directory)],
        capture_output=True,
        text=True,
        check=False,
    )
    return result.returncode == 0, result.stderr.strip()


def _clear_acl(directory: Path) -> None:
    subprocess.run(
        ["/bin/chmod", "-N", str(directory)], capture_output=True, check=False
    )


@pytest.mark.skipif(
    sys.platform != "darwin",
    reason="acl_get_fd_np is the macOS ACL interface",
)
@pytest.mark.parametrize(
    "acl",
    [
        "everyone allow add_file",
        "everyone allow add_subdirectory",
        "everyone allow delete_child",
        "everyone allow writesecurity",
        "everyone allow write,file_inherit,only_inherit",
        "staff allow add_file",
    ],
)
def test_darwin_acl_refuses_write_for_another_principal(
    tmp_path: Path, acl: str
) -> None:
    directory = tmp_path / "dir"
    directory.mkdir()
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is False
        ok, error = _set_acl(directory, acl)
        if not ok:
            pytest.skip(f"the file system refuses ACLs: {error}")
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is True
    finally:
        _clear_acl(directory)
        os.close(fd)


@pytest.mark.skipif(
    sys.platform != "darwin",
    reason="acl_get_fd_np is the macOS ACL interface",
)
@pytest.mark.parametrize("acl", ["everyone deny add_file", "owner", None])
def test_darwin_acl_accepts_denies_owners_and_no_acl(
    tmp_path: Path, acl: str | None
) -> None:
    directory = tmp_path / "dir"
    directory.mkdir()
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        if acl is not None:
            if acl == "owner":
                acl = f"{pwd.getpwuid(os.geteuid()).pw_name} allow add_file"
            ok, error = _set_acl(directory, acl)
            if not ok:
                pytest.skip(f"the file system refuses ACLs: {error}")
        assert _libc.acl_grants_others_write(fd, os.fstat(fd).st_uid) is False
    finally:
        _clear_acl(directory)
        os.close(fd)


def _darwin_entry_grants(
    qualifier: bytes,
    owner_uuid: bytes,
    *,
    tag: int = _libc._ACL_EXTENDED_ALLOW,
    right: int = _libc._ACL_WRITE_DATA,
) -> bool:
    buffer = ctypes.create_string_buffer(qualifier, len(qualifier))

    def get_tag(entry: Any, value: Any) -> int:
        ctypes.cast(value, ctypes.POINTER(ctypes.c_int))[0] = tag
        return 0

    def get_permset(entry: Any, permset: Any) -> int:
        ctypes.cast(permset, ctypes.POINTER(ctypes.c_void_p))[0] = 1
        return 0

    def get_perm(permset: Any, perm: int) -> int:
        return 1 if perm == right else 0

    def get_qualifier(entry: Any) -> Any:
        return buffer

    def free(pointer: Any) -> int:
        return 0

    return _libc._darwin_entry_grants_write(
        ctypes.c_void_p(),
        owner_uuid,
        get_tag,
        get_permset,
        get_perm,
        get_qualifier,
        free,
    )


def test_darwin_acl_entry_principals() -> None:
    owner_uuid = bytes(range(16))
    another_uuid = bytes(range(16, 32))
    allow = _libc._ACL_EXTENDED_ALLOW
    deny = 2
    write = _libc._ACL_WRITE_DATA
    read = 1 << 1
    cases = [
        ("the owner's own UUID", owner_uuid, allow, write, False),
        ("the well-known owner GUID", _libc._WKG_OWNER, allow, write, False),
        ("the well-known everybody GUID", _libc._WKG_EVERYBODY, allow, write, True),
        ("the well-known group GUID", _libc._WKG_GROUP, allow, write, True),
        ("the well-known nobody GUID", _libc._WKG_NOBODY, allow, write, False),
        ("another account's UUID", another_uuid, allow, write, True),
        ("a deny entry", another_uuid, deny, write, False),
        (
            "an allow entry with only non-write rights",
            _libc._WKG_EVERYBODY,
            allow,
            read,
            False,
        ),
    ]
    for name, qualifier, tag, right, want in cases:
        verdict = _darwin_entry_grants(qualifier, owner_uuid, tag=tag, right=right)
        assert verdict is want, name


def test_darwin_acl_mapping_failure_refuses_the_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(uid: int, out: Any) -> int:
        ctypes.set_errno(errno.EINVAL)
        return errno.EIO

    libc = SimpleNamespace(
        acl_get_fd_np=lambda fd, kind: 1,
        acl_get_entry=lambda acl, which, entry: 1,
        acl_get_tag_type=lambda entry, tag: 0,
        acl_get_permset=lambda entry, permset: 0,
        acl_get_perm_np=lambda permset, perm: 0,
        acl_get_qualifier=lambda entry: None,
        acl_free=lambda pointer: 0,
        mbr_uid_to_uuid=fail,
    )
    monkeypatch.setattr(_libc, "_libc", lambda: libc)
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        with pytest.raises(OSError) as caught:
            _libc._darwin_acl_grants(fd, os.fstat(fd).st_uid)
    finally:
        os.close(fd)
    assert caught.value.errno == errno.EIO
    assert cause_text(caught.value) == "input/output error"


def test_an_unknown_platform_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "win32")
    with pytest.raises(OSError):
        _libc.filesystem_type(0)
    with pytest.raises(OSError):
        _libc.descriptor_path(0)
    with pytest.raises(OSError):
        _libc.rename_no_replace(0, "a", 0, "b")
    with pytest.raises(OSError):
        _libc.fallocate(0, 0, 1)
    with pytest.raises(OSError):
        _libc.acl_grants_others_write(0, 0)
    assert _libc.case_insensitive(0) is False
