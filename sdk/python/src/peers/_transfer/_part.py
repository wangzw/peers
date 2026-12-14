"""Part files: exclusive creation, verified writes, publication and cleanup.

Bytes go into a hidden locked part file; only after the size and the SHA-256
match the offer is the file published, without replacing anything and never
following a link at its name.
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import os
import secrets
import stat
from typing import TYPE_CHECKING

from . import _libc, _quota
from ._policy import SEGMENT_BYTES, cause_text
from ._quota import PART_PREFIX, NoSpace

if TYPE_CHECKING:
    from ._recvdir import ReceiveDir

PUBLISHED_PREFIX = "peers-"
ID_LENGTH = 26
_ALPHABET = "abcdefghijklmnopqrstuvwxyz234567"

_CREATE_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
_NO_HARD_LINKS = frozenset(
    {
        errno.EPERM,
        errno.EOPNOTSUPP,
        errno.ENOTSUP,
        errno.EXDEV,
        errno.EMLINK,
        errno.ENOSYS,
    }
)
_ALLOCATION_UNSUPPORTED = frozenset(
    {
        errno.EOPNOTSUPP,
        errno.ENOTSUP,
        errno.EINVAL,
        getattr(errno, "ENOTTY", errno.EINVAL),
    }
)
_MAX_NAMES = 8
_NO_SPACE = frozenset({errno.ENOSPC, getattr(errno, "EDQUOT", errno.ENOSPC)})


class SizeMismatch(Exception):
    """A write would end past the offered size, or the file is short."""


class ChecksumMismatch(Exception):
    """The written content's SHA-256 differs from the offer's."""


class WriteFailed(Exception):
    """A write, allocation, sync or publication failed."""


def draw_id() -> str:
    """One 26-character identifier of ``a``-``z`` and ``2``-``7``."""
    return "".join(secrets.choice(_ALPHABET) for _ in range(ID_LENGTH))


def create_part(directory: ReceiveDir, reservation: _quota.Reservation) -> Part:
    """Create and lock a hidden part file of the reservation's size."""
    key = _quota.directory_key(directory)
    size = reservation.size
    name: str | None = None
    fd = -1
    last_error: OSError | None = None
    try:
        for _attempt in range(_MAX_NAMES):
            if fd >= 0:
                os.close(fd)
                fd = -1
            candidate = PART_PREFIX + draw_id()
            try:
                fd = os.open(candidate, _CREATE_FLAGS, 0o600, dir_fd=directory.fd)
            except FileExistsError as exc:
                last_error = exc
                name = None
                continue
            name = candidate
            os.fchmod(fd, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno not in (errno.EWOULDBLOCK, errno.EAGAIN):
                    raise
                last_error = exc
                try:
                    os.unlink(candidate, dir_fd=directory.fd)
                except OSError:
                    pass
                name = None
                continue
            file_stat = os.fstat(fd)
            try:
                named = os.stat(candidate, dir_fd=directory.fd, follow_symlinks=False)
            except OSError as exc:
                last_error = exc
                name = None
                continue
            if (named.st_dev, named.st_ino) != (file_stat.st_dev, file_stat.st_ino):
                last_error = OSError(errno.ENOENT, "the part file's name was taken")
                name = None
                continue
            os.ftruncate(fd, size)
            _quota.commit_part(key, size, file_stat.st_dev, file_stat.st_ino)
            reservation.consume()
            return Part(directory, name, fd, size)
        if last_error is not None:
            raise WriteFailed(cause_text(last_error)) from last_error
        raise WriteFailed("the part file could not be created")
    except BaseException as exc:
        _discard(name, fd, directory.fd)
        reservation.release()
        if isinstance(exc, OSError) and exc.errno in _NO_SPACE:
            raise NoSpace(size, 0, "files.min_free_mib") from exc
        if isinstance(exc, OSError):
            raise WriteFailed(cause_text(exc)) from exc
        raise


def _discard(name: str | None, fd: int, dir_fd: int) -> None:
    if fd >= 0:
        try:
            os.close(fd)
        except OSError:
            pass
    if name is not None:
        try:
            os.unlink(name, dir_fd=dir_fd)
        except OSError:
            pass


class Part:
    """One locked part file receiving verified bytes."""

    def __init__(self, directory: ReceiveDir, name: str, fd: int, size: int) -> None:
        self._directory = directory
        self._key = _quota.directory_key(directory)
        self._name = name
        self._fd = fd
        self._size = size
        self._verified = 0
        self._allocated = 0
        self._hasher = hashlib.sha256()
        file_stat = os.fstat(fd)
        self._device = file_stat.st_dev
        self._inode = file_stat.st_ino
        self._closed = False

    @property
    def verified(self) -> int:
        """How many bytes arrived in order."""
        return self._verified

    def write_at(self, offset: int, data: bytes) -> None:
        """Write *data* at *offset*, allocating the segment it reaches."""
        if self._closed:
            raise WriteFailed("the part file is closed")
        if offset + len(data) > self._size:
            raise SizeMismatch(
                f"the content would end at {offset + len(data)}, "
                f"past the offered size {self._size}"
            )
        if offset != self._verified:
            raise WriteFailed(
                f"the write at {offset} does not continue at {self._verified}"
            )
        self._allocate_through(offset + len(data))
        self._write(offset, data)
        self._hasher.update(data)
        self._verified += len(data)

    def finish(self, sha256: str) -> str:
        """Run the end check, sync and publish; return the published path."""
        if self._closed:
            raise WriteFailed("the part file is closed")
        if self._verified != self._size:
            raise SizeMismatch(f"the file holds {self._verified} of {self._size} bytes")
        if self._hasher.hexdigest() != sha256:
            raise ChecksumMismatch("the content's SHA-256 differs from the offer")
        try:
            os.fsync(self._fd)
        except OSError as exc:
            if exc.errno in _NO_SPACE:
                raise self._no_space() from exc
            raise WriteFailed(cause_text(exc)) from exc
        published = self._publish()
        return os.path.join(self._directory.path, published)

    def abort(self) -> None:
        """Delete the part file and forget its inode."""
        if self._closed:
            return
        try:
            os.unlink(self._name, dir_fd=self._directory.fd)
        except FileNotFoundError:
            pass
        finally:
            self._close()

    def _allocate_through(self, end: int) -> None:
        if end <= self._allocated:
            return
        target = min(
            self._size,
            ((end + SEGMENT_BYTES - 1) // SEGMENT_BYTES) * SEGMENT_BYTES,
        )
        try:
            _libc.fallocate(self._fd, self._allocated, target - self._allocated)
        except OSError as exc:
            if exc.errno in _ALLOCATION_UNSUPPORTED:
                self._allocated = target
                return
            if exc.errno in _NO_SPACE:
                raise self._no_space() from exc
            raise WriteFailed(cause_text(exc)) from exc
        self._allocated = target

    def _write(self, offset: int, data: bytes) -> None:
        position = offset
        remaining = memoryview(data)
        while remaining:
            try:
                written = os.pwrite(self._fd, remaining, position)
            except OSError as exc:
                if exc.errno in _NO_SPACE:
                    raise self._no_space() from exc
                raise WriteFailed(cause_text(exc)) from exc
            if written <= 0:
                raise WriteFailed("a write made no progress")
            position += written
            remaining = remaining[written:]

    def _publish(self) -> str:
        for _attempt in range(_MAX_NAMES):
            name = PUBLISHED_PREFIX + draw_id()
            try:
                os.link(
                    self._name,
                    name,
                    src_dir_fd=self._directory.fd,
                    dst_dir_fd=self._directory.fd,
                    follow_symlinks=False,
                )
            except FileExistsError:
                continue
            except OSError as exc:
                if exc.errno in _NO_HARD_LINKS:
                    return self._publish_by_rename()
                raise WriteFailed(cause_text(exc)) from exc
            self._unlink_part()
            self._close()
            return name
        raise WriteFailed("cannot draw a free published name")

    def _publish_by_rename(self) -> str:
        for _attempt in range(_MAX_NAMES):
            name = PUBLISHED_PREFIX + draw_id()
            try:
                _libc.rename_no_replace(
                    self._directory.fd, self._name, self._directory.fd, name
                )
            except FileExistsError:
                continue
            except OSError as exc:
                raise WriteFailed(cause_text(exc)) from exc
            self._close()
            return name
        raise WriteFailed("cannot draw a free published name")

    def _unlink_part(self) -> None:
        try:
            os.unlink(self._name, dir_fd=self._directory.fd)
        except FileNotFoundError:
            pass

    def _close(self) -> None:
        if self._closed:
            return
        self._closed = True
        fd = self._fd
        self._fd = -1
        try:
            os.close(fd)
        finally:
            _quota.unregister_inode(self._key, self._device, self._inode)

    def _no_space(self) -> NoSpace:
        available = max(0, _quota.available_bytes(self._directory.fd))
        return NoSpace(self._size, available, "files.min_free_mib")


def cleanup_parts(directory: ReceiveDir) -> None:
    """Delete unlocked, unregistered part files a dead process left."""
    if directory.absent:
        return
    key = _quota.directory_key(directory)
    names = os.listdir(directory.fd)
    for name in names:
        if not name.startswith(PART_PREFIX):
            continue
        try:
            before = os.stat(name, dir_fd=directory.fd, follow_symlinks=False)
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(before.st_mode):
            continue
        if _quota.is_registered(key, before.st_dev, before.st_ino):
            continue
        try:
            fd = os.open(
                name,
                os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                dir_fd=directory.fd,
            )
        except FileNotFoundError:
            continue
        try:
            file_stat = os.fstat(fd)
            if (file_stat.st_dev, file_stat.st_ino) != (
                before.st_dev,
                before.st_ino,
            ):
                continue
            if not stat.S_ISREG(file_stat.st_mode):
                continue
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno in (errno.EWOULDBLOCK, errno.EAGAIN):
                    continue
                raise
            try:
                os.unlink(name, dir_fd=directory.fd)
            except FileNotFoundError:
                pass
        finally:
            os.close(fd)
