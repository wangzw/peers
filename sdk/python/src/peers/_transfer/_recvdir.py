"""The receiving directory: where it is, and the checks it must pass.

The last component must be a real directory owned by the account and not
writable by others, over an ACL that grants no other principal write, on a
file system that is not memory-backed, outside the no-write list.  A symbolic
link above the last component is allowed; every later file operation is
relative to the directory's descriptor.
"""

from __future__ import annotations

import os
import stat
from collections.abc import Callable

from .._localpb import local_pb2
from . import _libc, _neversend, _part, _quota
from ._offercheck import bytes_text
from ._policy import Policy, cause_text, clip_detail, quote_untrusted

Report = Callable[[int, str], None]


class DirError(Exception):
    """The receiving directory fails a check; ``cause`` is the SDK text's part."""

    def __init__(self, cause: str) -> None:
        self.cause = cause
        super().__init__(cause)


class ReceiveDir:
    """One opened receiving directory, or the path it would have."""

    def __init__(self, *, fd: int, path: str, absent: bool) -> None:
        self._fd = fd
        self._path = path
        self._absent = absent

    @property
    def fd(self) -> int:
        """The directory's descriptor, or -1 when it was never opened."""
        return self._fd

    @property
    def path(self) -> str:
        """The configured path joined to the working directory, uncleaned."""
        return self._path

    @property
    def absent(self) -> bool:
        """Whether the last component is absent and only the checks ran."""
        return self._absent

    def reserve(self, size: int, policy: Policy) -> _quota.Reservation:
        """Check *size* and reserve it in one step under the directory's lock."""
        return _quota.reserve(self, size, policy)

    def create_part(self, reservation: _quota.Reservation) -> _part.Part:
        """Create and lock a part file for *reservation*."""
        return _part.create_part(self, reservation)

    def close(self) -> None:
        """Close the descriptor this object holds."""
        if self._fd >= 0:
            try:
                os.close(self._fd)
            finally:
                self._fd = -1


def open_receive_dir(
    policy: Policy,
    *,
    work_dir: str,
    create: bool,
    report: Report,
) -> ReceiveDir:
    """Open the receiving directory of *policy* and run its checks."""
    target = _receive_path(policy, work_dir)
    parent_path, name = os.path.split(target)
    if not name:
        try:
            fd = os.open(target, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        except OSError as exc:
            raise DirError(cause_text(exc)) from exc
        return _checked(fd, policy, report, target)
    try:
        parent_fd = os.open(parent_path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except OSError as exc:
        raise DirError(cause_text(exc)) from exc
    dir_fd = -1
    try:
        try:
            last = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            if not create:
                directory = _absent(name, policy, report, parent_fd, target)
                parent_fd = -1
                return directory
            try:
                os.mkdir(name, 0o700, dir_fd=parent_fd)
            except FileExistsError:
                pass
            except OSError as exc:
                raise DirError(cause_text(exc)) from exc
            try:
                dir_fd = _open_last(parent_fd, name)
            except OSError as exc:
                raise DirError(cause_text(exc)) from exc
        except OSError as exc:
            raise DirError(cause_text(exc)) from exc
        else:
            if stat.S_ISLNK(last.st_mode):
                raise DirError("it is a symbolic link")
            try:
                dir_fd = _open_last(parent_fd, name)
            except OSError as exc:
                raise DirError(cause_text(exc)) from exc
    finally:
        if parent_fd >= 0:
            os.close(parent_fd)
    return _checked(dir_fd, policy, report, target)


def _receive_path(policy: Policy, work_dir: str) -> str:
    value = policy.receive_dir
    if not value:
        value = ".peers-received"
    if not os.path.isabs(value):
        value = os.path.join(work_dir, value)
    if value != "/":
        value = value.rstrip("/")
    return value


def _open_last(parent_fd: int, name: str) -> int:
    return os.open(
        name,
        os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
        dir_fd=parent_fd,
    )


def _absent(
    name: str,
    policy: Policy,
    report: Report,
    parent_fd: int,
    display_path: str,
) -> ReceiveDir:
    try:
        if _libc.memory_backed(_libc.filesystem_type(parent_fd)):
            raise DirError("it is on a memory-backed file system")
        parent_bytes = _libc.descriptor_path(parent_fd)
    except OSError as exc:
        raise DirError(cause_text(exc)) from exc
    would_be = os.path.join(parent_bytes, os.fsencode(name))
    fold = _libc.case_insensitive(parent_fd)
    entry = _neversend.find_no_write_entry(would_be, policy.no_write_dirs, fold=fold)
    if entry is not None:
        report(
            local_pb2.AUDIT_EVENT_KIND_FILE_WRITE_REFUSED,
            clip_detail(bytes_text(would_be)),
        )
        raise DirError(f"it is under the no-write entry {quote_untrusted(entry)}")
    return ReceiveDir(fd=parent_fd, path=display_path, absent=True)


def _checked(fd: int, policy: Policy, report: Report, display_path: str) -> ReceiveDir:
    try:
        file_stat = os.fstat(fd)
        if file_stat.st_uid != os.geteuid():
            raise DirError("it is not owned by this account")
        if file_stat.st_mode & 0o022:
            raise DirError("it is writable by group or others")
        if _libc.acl_grants_others_write(fd, file_stat.st_uid):
            raise DirError("its ACL lets another account write to it")
        if _libc.memory_backed(_libc.filesystem_type(fd)):
            raise DirError("it is on a memory-backed file system")
        path_bytes = _libc.descriptor_path(fd)
        entry = _neversend.find_no_write_entry(
            path_bytes, policy.no_write_dirs, fold=_libc.case_insensitive(fd)
        )
        if entry is not None:
            report(
                local_pb2.AUDIT_EVENT_KIND_FILE_WRITE_REFUSED,
                clip_detail(bytes_text(path_bytes)),
            )
            raise DirError(f"it is under the no-write entry {quote_untrusted(entry)}")
        directory = ReceiveDir(fd=fd, path=display_path, absent=False)
        _part.cleanup_parts(directory)
        return directory
    except DirError:
        os.close(fd)
        raise
    except OSError as exc:
        os.close(fd)
        raise DirError(cause_text(exc)) from exc
    except BaseException:
        os.close(fd)
        raise
