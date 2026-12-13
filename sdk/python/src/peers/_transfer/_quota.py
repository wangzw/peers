"""Quota, free space, reservations and the registered part-file inodes.

The quota is an account kept at the accept, from one scan of the regular
files directly in the receiving directory; a file counts once per device and
inode at its allocated size, and an inode with a part-file name at its length.
Reservations and inodes are shared by every agent of the process per receiving
directory, keyed by the directory's device and inode, under one lock held only
while counted or changed.
"""

from __future__ import annotations

import os
import stat
import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING

from ._policy import MIB, Policy

if TYPE_CHECKING:
    from ._recvdir import ReceiveDir

PART_PREFIX = ".peers-part-"

DirectoryKey = tuple[int, int, str]

_LOCK = threading.Lock()
_RESERVATIONS: dict[DirectoryKey, int] = {}
_REGISTERED: dict[DirectoryKey, set[tuple[int, int]]] = {}


class QuotaShort(Exception):
    """The receiving directory's quota leaves too little room."""

    def __init__(self, needed: int, available: int, limit: str) -> None:
        self.needed = needed
        self.available = available
        self.limit = limit
        super().__init__(self.text)

    @property
    def text(self) -> str:
        return (
            f"not enough room: {self.needed} bytes needed, "
            f"{self.available} available under {self.limit}"
        )


class NoSpace(QuotaShort):
    """The volume leaves too little free space above ``files.min_free_mib``."""


@dataclass
class Reservation:
    """One accepted size counted against its directory until it is used."""

    key: DirectoryKey
    size: int
    consumed: bool = False
    released: bool = False

    def release(self) -> None:
        """Give back a reservation that never became a part file."""
        if self.released:
            return
        self.released = True
        if not self.consumed:
            _release(self.key, self.size)

    def consume(self) -> None:
        """Mark the reservation used by a part file that now counts itself."""
        self.consumed = True


@dataclass
class Scan:
    """One scan's used bytes and each part inode's length and allocation."""

    used: int
    parts: list[tuple[int, int, int, int]]


def directory_key(directory: ReceiveDir) -> DirectoryKey:
    """The directory's device and inode, and its name when it is absent."""
    file_stat = os.fstat(directory.fd)
    if directory.absent:
        return (
            file_stat.st_dev,
            file_stat.st_ino,
            os.path.basename(directory.path),
        )
    return (file_stat.st_dev, file_stat.st_ino, "")


def available_bytes(fd: int) -> int:
    """The space an unprivileged writer has on the volume holding *fd*."""
    stats = os.statvfs(fd)
    block = stats.f_frsize or stats.f_bsize
    return int(stats.f_bavail * block)


def reserve(directory: ReceiveDir, size: int, policy: Policy) -> Reservation:
    """Check *size* and reserve it in one step under the directory's lock."""
    key = directory_key(directory)
    try:
        _cleanup(directory)
        with _LOCK:
            if directory.absent:
                used = 0
                parts: list[tuple[int, int, int, int]] = []
            else:
                result = scan(directory.fd)
                used = result.used
                parts = result.parts
            reserved = _RESERVATIONS.get(key, 0)
            quota_available = policy.receive_quota_mib * MIB - used - reserved
            if size > quota_available:
                raise QuotaShort(
                    size, max(quota_available, 0), "files.receive_quota_mib"
                )
            tail = sum(
                max(0, length - allocated)
                for _device, _inode, length, allocated in parts
            )
            free_available = (
                available_bytes(directory.fd)
                - tail
                - reserved
                - policy.min_free_mib * MIB
            )
            if size > free_available:
                raise NoSpace(size, max(free_available, 0), "files.min_free_mib")
            _RESERVATIONS[key] = reserved + size
    except OSError as exc:
        raise _dir_error(exc) from exc
    return Reservation(key, size)


def _dir_error(exc: OSError) -> Exception:
    from ._policy import cause_text
    from ._recvdir import DirError

    return DirError(cause_text(exc))


def commit_part(key: DirectoryKey, size: int, device: int, inode: int) -> None:
    """Register a part file's inode and drop its now-counted reservation."""
    with _LOCK:
        _REGISTERED.setdefault(key, set()).add((device, inode))
        _drop_reservation(key, size)


def register_inode(key: DirectoryKey, device: int, inode: int) -> None:
    """Register *inode* as this process's part file under *key*."""
    with _LOCK:
        _REGISTERED.setdefault(key, set()).add((device, inode))


def unregister_inode(key: DirectoryKey, device: int, inode: int) -> None:
    """Forget a part file's inode."""
    with _LOCK:
        inodes = _REGISTERED.get(key)
        if inodes is None:
            return
        inodes.discard((device, inode))
        if not inodes:
            _REGISTERED.pop(key, None)


def is_registered(key: DirectoryKey, device: int, inode: int) -> bool:
    """Whether *inode* is one of this process's part files under *key*."""
    with _LOCK:
        return (device, inode) in _REGISTERED.get(key, ())


def _drop_reservation(key: DirectoryKey, size: int) -> None:
    value = max(0, _RESERVATIONS.get(key, 0) - size)
    if value:
        _RESERVATIONS[key] = value
    else:
        _RESERVATIONS.pop(key, None)


def _release(key: DirectoryKey, size: int) -> None:
    with _LOCK:
        _drop_reservation(key, size)


def scan(dir_fd: int) -> Scan:
    """The directory's used bytes and its part inodes, each inode once.

    The names are collected before any is counted, so an inode linked under a
    part name and a published name counts once at its length whichever name is
    read first.
    """
    collected: dict[tuple[int, int], tuple[os.stat_result, bool]] = {}
    with os.scandir(dir_fd) as iterator:
        for entry in iterator:
            try:
                file_stat = entry.stat(follow_symlinks=False)
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(file_stat.st_mode):
                continue
            key = (file_stat.st_dev, file_stat.st_ino)
            part = entry.name.startswith(PART_PREFIX)
            if key in collected:
                part = part or collected[key][1]
            collected[key] = (file_stat, part)
    used = 0
    parts: list[tuple[int, int, int, int]] = []
    for (device, inode), (file_stat, part) in collected.items():
        allocated = file_stat.st_blocks * 512
        if part:
            used += file_stat.st_size
            parts.append((device, inode, file_stat.st_size, allocated))
        else:
            used += allocated
    return Scan(used, parts)


def _cleanup(directory: ReceiveDir) -> None:
    from . import _part

    _part.cleanup_parts(directory)
