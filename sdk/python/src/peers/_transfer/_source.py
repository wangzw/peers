"""The sending side of the engine: pin one regular file and describe it.

The file is opened once and every later check and read uses that descriptor,
so a file swapped or changed after the offer fails as changed instead of
travelling under the offer's checksum.
"""

from __future__ import annotations

import hashlib
import json
import os
import pwd
import stat
import string
import sys
from collections.abc import Callable
from datetime import UTC, datetime

from .._localpb import local_pb2
from .._names import wire_text
from . import _libc, _neversend
from ._offercheck import (
    MAX_SIZE,
    bytes_text,
    component_rule,
    member_from_bytes,
    valid_media_type,
)
from ._policy import (
    BLOCK_SIZE,
    INLINE_MAX,
    MAX_DATA_PART_BYTES,
    MAX_NOTE_BYTES,
    MAX_OWNER_BYTES,
    MAX_PATH_BYTES,
    Policy,
    PolicyError,
    cause_text,
    clip_detail,
    invalid_argument,
    own_home,
    quote_untrusted,
)

Report = Callable[[int, str], None]

OFFER_TOO_LARGE_TEXT = (
    "offer too large: {encoded} bytes encoded, limit {limit}; shorten the note"
)

_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)

# design-sdk-transfer.md's fixed extension table.
_MEDIA_TYPES = {
    "avif": "image/avif",
    "css": "text/css",
    "csv": "text/csv",
    "gif": "image/gif",
    "gz": "application/gzip",
    "htm": "text/html",
    "html": "text/html",
    "ico": "image/vnd.microsoft.icon",
    "jpeg": "image/jpeg",
    "jpg": "image/jpeg",
    "js": "text/javascript",
    "mjs": "text/javascript",
    "json": "application/json",
    "md": "text/markdown",
    "mp3": "audio/mpeg",
    "mp4": "video/mp4",
    "ogg": "audio/ogg",
    "pdf": "application/pdf",
    "png": "image/png",
    "svg": "image/svg+xml",
    "tar": "application/x-tar",
    "toml": "application/toml",
    "txt": "text/plain",
    "wav": "audio/wav",
    "webm": "video/webm",
    "webp": "image/webp",
    "xml": "application/xml",
    "yaml": "application/yaml",
    "yml": "application/yaml",
    "zip": "application/zip",
}


class SourceChanged(Exception):
    """The file differs from what was hashed."""


class Source:
    """One file pinned by an open descriptor and its SHA-256."""

    def __init__(
        self,
        *,
        fd: int,
        given: str,
        real_path_bytes: bytes,
        path_type: str,
        note: str,
        media_type: str,
        file_stat: os.stat_result,
    ) -> None:
        self._fd = fd
        self._given = given
        self._given_bytes = os.fsencode(given)
        self._real_path_bytes = real_path_bytes
        self._path_type = path_type
        self._note = note
        self._media_type = media_type
        self._stat = file_stat
        self._size = file_stat.st_size
        self._dev = file_stat.st_dev
        self._ino = file_stat.st_ino
        self._mtime_ns = file_stat.st_mtime_ns
        self._ctime_ns = file_stat.st_ctime_ns
        self._delivery = "inline" if self._size <= INLINE_MAX else "channel"
        self._digest = ""
        self._inline = b""
        self._blocks: list[bytes] = []

    @property
    def size(self) -> int:
        """The file's size from the open descriptor."""
        return self._size

    @property
    def delivery(self) -> str:
        """``inline`` when the size is at most 750 000 bytes, else ``channel``."""
        return self._delivery

    def hash(self) -> None:
        """Record the file's identity and hash it from the descriptor."""
        file_stat = os.fstat(self._fd)
        self._stat = file_stat
        self._size = file_stat.st_size
        self._dev = file_stat.st_dev
        self._ino = file_stat.st_ino
        self._mtime_ns = file_stat.st_mtime_ns
        self._ctime_ns = file_stat.st_ctime_ns
        self._delivery = "inline" if self._size <= INLINE_MAX else "channel"
        hasher = hashlib.sha256()
        self._blocks = []
        if self._delivery == "inline":
            self._inline = self._read_exact(0, self._size)
            hasher.update(self._inline)
        else:
            self._inline = b""
            offset = 0
            while offset < self._size:
                span = min(BLOCK_SIZE, self._size - offset)
                block = self._read_exact(offset, span)
                hasher.update(block)
                self._blocks.append(hashlib.sha256(block).digest())
                offset += span
        self._digest = hasher.hexdigest()

    def offer(self) -> local_pb2.FileOffer:
        """The offer's members, every one but ``key`` and ``expires_in_ms``."""
        offer = local_pb2.FileOffer()
        offer.path, offer.path_bytes = member_from_bytes(self._given_bytes)
        offer.real_path, offer.real_path_bytes = member_from_bytes(
            self._real_path_bytes
        )
        offer.name, offer.name_bytes = member_from_bytes(
            os.path.basename(self._given_bytes)
        )
        offer.path_type = self._path_type
        offer.size = self._size
        offer.sha256 = self._digest
        offer.mode = self._stat.st_mode & 0o7777
        offer.owner.uid = self._stat.st_uid
        offer.owner.name = _owner_name(self._stat.st_uid)
        offer.modified = _modified(self._stat)
        offer.delivery = self._delivery
        offer.note = self._note
        offer.media_type = self._media_type
        return offer

    def unchanged(self) -> None:
        """Raise :class:`SourceChanged` when the file is not the hashed one."""
        try:
            current = os.fstat(self._fd)
        except OSError as exc:
            raise SourceChanged(str(exc)) from exc
        if (
            current.st_dev,
            current.st_ino,
            current.st_size,
            current.st_mtime_ns,
            current.st_ctime_ns,
        ) != (
            self._dev,
            self._ino,
            self._size,
            self._mtime_ns,
            self._ctime_ns,
        ):
            raise SourceChanged("the file changed after it was hashed")

    def inline(self) -> bytes:
        """The hashed buffer of an inline delivery."""
        return self._inline

    def read_block(self, offset: int, length: int) -> bytes:
        """Read a range of a channel delivery, checking each block's hash."""
        if self._fd < 0:
            raise SourceChanged("the source is closed")
        if self._delivery != "channel":
            raise SourceChanged("read_block is for a channel delivery")
        if length == 0:
            return b""
        if offset < 0 or length < 0 or offset + length > self._size:
            raise SourceChanged("the block lies outside the file")
        first = offset // BLOCK_SIZE
        last = (offset + length - 1) // BLOCK_SIZE
        pieces: list[bytes] = []
        for index in range(first, last + 1):
            start = index * BLOCK_SIZE
            span = min(BLOCK_SIZE, self._size - start)
            block = self._read_exact(start, span)
            if hashlib.sha256(block).digest() != self._blocks[index]:
                raise SourceChanged("a block differs from its hash")
            pieces.append(block)
        combined = b"".join(pieces)
        begin = offset - first * BLOCK_SIZE
        return combined[begin : begin + length]

    def direct_source_message(
        self, offer_id: str, token: bytes
    ) -> tuple[local_pb2.DirectCopySource, int]:
        """The direct-copy source message and a duplicated read-only descriptor.

        The caller closes the returned descriptor after sending it in an
        SCM_RIGHTS message.  The source must already be hashed as a channel.
        """
        if self._fd < 0:
            raise SourceChanged("the source is closed")
        if self._delivery != "channel":
            raise SourceChanged("direct copy is for a channel delivery")
        fd = os.dup(self._fd)
        try:
            os.set_inheritable(fd, False)
            file_stat = self._stat
            mtime_ns = file_stat.st_mtime_ns
            ctime_ns = file_stat.st_ctime_ns
            source_stat = local_pb2.DirectCopyStat(
                dev=file_stat.st_dev,
                ino=file_stat.st_ino,
                size=file_stat.st_size,
                mode=file_stat.st_mode & 0o7777,
                uid=file_stat.st_uid,
                gid=file_stat.st_gid,
                mtime_sec=mtime_ns // 1_000_000_000,
                mtime_nsec=mtime_ns % 1_000_000_000,
                ctime_sec=ctime_ns // 1_000_000_000,
                ctime_nsec=ctime_ns % 1_000_000_000,
            )
            message = local_pb2.DirectCopySource(
                offer_id=offer_id,
                token=token,
                size=self._size,
                sha256=self._digest,
                block_sha256=list(self._blocks),
                stat=source_stat,
            )
        except BaseException:
            os.close(fd)
            raise
        return message, fd

    def close(self) -> None:
        """Close the descriptor."""
        if self._fd >= 0:
            fd = self._fd
            self._fd = -1
            try:
                os.close(fd)
            finally:
                pass

    def _read_exact(self, offset: int, length: int) -> bytes:
        pieces: list[bytes] = []
        position = offset
        remaining = length
        while remaining > 0:
            try:
                chunk = os.pread(self._fd, remaining, position)
            except OSError as exc:
                raise SourceChanged(str(exc)) from exc
            if not chunk:
                raise SourceChanged("the file ended before the offered size")
            pieces.append(chunk)
            position += len(chunk)
            remaining -= len(chunk)
        return b"".join(pieces)


def open_source(
    policy: Policy,
    path: str,
    *,
    work_dir: str,
    note: str,
    report: Report,
) -> Source:
    """Make *path* absolute, check it and open it for hashing."""
    given = _absolute(path, work_dir)
    note = wire_text(note)
    try:
        _refuse_given_never_send(policy, given, report)
    except PolicyError as exc:
        raise invalid_argument(f"cannot open {quote_untrusted(given)}: {exc}") from exc
    if _byte_length(given) > MAX_PATH_BYTES:
        raise invalid_argument("the path is longer than 4096 bytes")
    path_type = "symlink" if os.path.islink(given) else "file"
    fd = _open_regular(given, given)
    try:
        try:
            file_stat = os.fstat(fd)
            real_bytes = _libc.descriptor_path(fd)
            fold = _libc.case_insensitive(fd)
        except OSError as exc:
            raise invalid_argument(
                f"cannot open {quote_untrusted(given)}: {cause_text(exc)}"
            ) from exc
        try:
            _refuse_real_never_send(
                policy,
                real_bytes,
                file_stat,
                report,
                fold,
            )
        except PolicyError as exc:
            raise invalid_argument(
                f"cannot open {quote_untrusted(given)}: {exc}"
            ) from exc
        if len(real_bytes) > MAX_PATH_BYTES:
            raise invalid_argument("the path is longer than 4096 bytes")
        _check_name(os.fsencode(given))
        _check_size(file_stat, given)
        if _byte_length(note) > MAX_NOTE_BYTES:
            raise invalid_argument("the note is longer than 4096 bytes")
        delivery = "inline" if file_stat.st_size <= INLINE_MAX else "channel"
        name = bytes_text(os.path.basename(os.fsencode(given)))
        media_type = _media_type(name)
        owner_name = _owner_name(file_stat.st_uid)
        _check_data_part(
            given,
            bytes_text(real_bytes),
            name,
            path_type,
            file_stat,
            delivery,
            note,
            media_type,
            owner_name,
        )
        return Source(
            fd=fd,
            given=given,
            real_path_bytes=real_bytes,
            path_type=path_type,
            note=note,
            media_type=media_type,
            file_stat=file_stat,
        )
    except BaseException:
        os.close(fd)
        raise


def _absolute(path: str, work_dir: str) -> str:
    if path.startswith("~/"):
        return own_home().rstrip("/") + "/" + path[2:]
    if os.path.isabs(path):
        return path
    return os.path.join(work_dir, path)


def _byte_length(value: str) -> int:
    return len(os.fsencode(value))


def _open_regular(path: str, given: str) -> int:
    """Open *path* for reading without ever opening a device or FIFO."""
    quoted = quote_untrusted(given)
    if sys.platform.startswith("linux"):
        try:
            path_fd = os.open(path, os.O_PATH | os.O_CLOEXEC)
        except OSError as exc:
            raise invalid_argument(f"cannot open {quoted}: {cause_text(exc)}") from exc
        try:
            try:
                path_stat = os.fstat(path_fd)
                _refuse_known_type(path_stat, given)
                _check_pseudo(path_fd, given)
            except OSError as exc:
                raise invalid_argument(
                    f"cannot open {quoted}: {cause_text(exc)}"
                ) from exc
            try:
                fd = os.open(
                    f"/proc/self/fd/{path_fd}",
                    os.O_RDONLY | os.O_CLOEXEC | os.O_NOCTTY,
                )
            except OSError as exc:
                raise invalid_argument(
                    f"cannot open {quoted}: {cause_text(exc)}"
                ) from exc
            try:
                opened = os.fstat(fd)
            except OSError as exc:
                os.close(fd)
                raise invalid_argument(
                    f"cannot open {quoted}: {cause_text(exc)}"
                ) from exc
            if (opened.st_dev, opened.st_ino) != (
                path_stat.st_dev,
                path_stat.st_ino,
            ):
                os.close(fd)
                raise invalid_argument(
                    f"cannot open {quoted}: the file changed while it was opened"
                )
            return fd
        finally:
            os.close(path_fd)
    if sys.platform == "darwin":
        try:
            linked = os.stat(path)
        except OSError as exc:
            raise invalid_argument(f"cannot open {quoted}: {cause_text(exc)}") from exc
        _refuse_known_type(linked, given)
        try:
            fd = os.open(
                path,
                os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC | os.O_NOCTTY,
            )
        except OSError as exc:
            raise invalid_argument(f"cannot open {quoted}: {cause_text(exc)}") from exc
        try:
            opened = os.fstat(fd)
        except OSError as exc:
            os.close(fd)
            raise invalid_argument(f"cannot open {quoted}: {cause_text(exc)}") from exc
        if (
            opened.st_dev,
            opened.st_ino,
            stat.S_IFMT(opened.st_mode),
        ) != (
            linked.st_dev,
            linked.st_ino,
            stat.S_IFMT(linked.st_mode),
        ):
            os.close(fd)
            raise invalid_argument(
                f"cannot open {quoted}: the file changed while it was opened"
            )
        return fd
    raise invalid_argument(f"cannot open {quoted}: unsupported platform")


def _check_pseudo(fd: int, given: str) -> None:
    if sys.platform.startswith("linux") and _libc.pseudo_filesystem(
        _libc.filesystem_type(fd)
    ):
        raise invalid_argument(
            f"{quote_untrusted(given)} is a file on a pseudo file system; "
            "only a regular file can be sent"
        )


def _check_size(file_stat: os.stat_result, given: str) -> None:
    if file_stat.st_size > MAX_SIZE:
        raise invalid_argument(
            f"{quote_untrusted(given)} is larger than {MAX_SIZE} bytes"
        )


def _refuse_known_type(file_stat: os.stat_result, given: str) -> None:
    quoted = quote_untrusted(given)
    if stat.S_ISDIR(file_stat.st_mode):
        raise invalid_argument(f"{quoted} is a directory; pack it into one file first")
    if stat.S_ISREG(file_stat.st_mode):
        return
    if stat.S_ISCHR(file_stat.st_mode) or stat.S_ISBLK(file_stat.st_mode):
        kind = "device"
    elif stat.S_ISFIFO(file_stat.st_mode):
        kind = "FIFO"
    elif stat.S_ISSOCK(file_stat.st_mode):
        kind = "socket"
    else:
        kind = "device"
    raise invalid_argument(f"{quoted} is a {kind}; only a regular file can be sent")


def _refuse_given_never_send(policy: Policy, given: str, report: Report) -> None:
    given_bytes = os.fsencode(given)
    given_dir = _given_dir(given_bytes)
    match = _neversend.find_send_match(
        (given_bytes, given_dir),
        policy.never_send,
        fold=_libc.case_insensitive_path(given),
    )
    if match is not None:
        candidate, entry = match
        try:
            resolved = os.fsencode(os.path.realpath(given, strict=True))
        except OSError:
            resolved = given_dir
        report(
            local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED,
            clip_detail(bytes_text(resolved)),
        )
        raise invalid_argument(
            f"{quote_untrusted(bytes_text(candidate))} is under the never-send entry "
            f"{quote_untrusted(entry)}"
        )


def _given_dir(given: bytes) -> bytes:
    """The given path with its directory components resolved by the kernel."""
    parent = os.path.dirname(given) or b"."
    if sys.platform.startswith("linux"):
        flags = os.O_PATH | os.O_DIRECTORY | os.O_CLOEXEC
    else:
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC
    try:
        fd = os.open(parent, flags)
    except OSError:
        return given
    try:
        resolved = _libc.descriptor_path(fd)
    except OSError:
        return given
    finally:
        os.close(fd)
    name = os.path.basename(given)
    if not name:
        return resolved.rstrip(b"/") or b"/"
    return os.path.join(resolved, name)


def _refuse_real_never_send(
    policy: Policy,
    real_bytes: bytes,
    file_stat: os.stat_result,
    report: Report,
    fold: bool,
) -> None:
    real_text = bytes_text(real_bytes)
    match = _neversend.find_send_match((real_bytes,), policy.never_send, fold=fold)
    if match is not None:
        _entry = match[1]
        report(local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED, clip_detail(real_text))
        raise invalid_argument(
            f"{quote_untrusted(real_text)} is under the never-send entry "
            f"{quote_untrusted(_entry)}"
        )
    if file_stat.st_nlink > 1:
        hard_link = _neversend.hard_links_under_source(
            file_stat.st_dev, file_stat.st_ino, policy.never_send
        )
        if hard_link.entry is not None and hard_link.path is not None:
            report(local_pb2.AUDIT_EVENT_KIND_FILE_SEND_REFUSED, clip_detail(real_text))
            raise invalid_argument(
                f"{quote_untrusted(bytes_text(hard_link.path))} is under the "
                f"never-send entry {quote_untrusted(hard_link.entry)}"
            )


def _check_name(given: bytes) -> None:
    name = os.path.basename(given)
    rule = component_rule(bytes_text(name), byte_length=len(name))
    if rule is not None:
        raise invalid_argument(
            f"{quote_untrusted(bytes_text(given))} has a name that cannot be offered: "
            f"{rule}; rename the file first"
        )


def _owner_name(uid: int) -> str:
    try:
        name = wire_text(pwd.getpwuid(uid).pw_name)
    except KeyError:
        return ""
    if _byte_length(name) > MAX_OWNER_BYTES:
        return ""
    return name


def _modified(file_stat: os.stat_result) -> str:
    seconds = file_stat.st_mtime_ns // 1_000_000_000
    moment = datetime.fromtimestamp(seconds, tz=UTC)
    return moment.isoformat(timespec="seconds").replace("+00:00", "Z")


def _media_type(name: str) -> str:
    index = name.rfind(".")
    if index <= 0:
        return "application/octet-stream"
    extension = name[index + 1 :].translate(_ASCII_LOWER)
    guess = _MEDIA_TYPES.get(extension)
    if guess is not None and valid_media_type(guess):
        return guess
    return "application/octet-stream"


def _check_data_part(
    given: str,
    real_path: str,
    name: str,
    path_type: str,
    file_stat: os.stat_result,
    delivery: str,
    note: str,
    media_type: str,
    owner_name: str,
) -> None:
    encoded = _encoded_data_part_size(
        path=given,
        real_path=real_path,
        name=name,
        path_type=path_type,
        size=file_stat.st_size,
        mode=file_stat.st_mode & 0o7777,
        owner_uid=file_stat.st_uid,
        owner_name=owner_name,
        modified=_modified(file_stat),
        delivery=delivery,
        note=note,
        media_type=media_type,
    )
    if encoded > MAX_DATA_PART_BYTES:
        raise invalid_argument(
            OFFER_TOO_LARGE_TEXT.format(encoded=encoded, limit=MAX_DATA_PART_BYTES)
        )


def _encoded_data_part_size(
    *,
    path: str,
    real_path: str,
    name: str,
    path_type: str,
    size: int,
    mode: int,
    owner_uid: int,
    owner_name: str,
    modified: str,
    delivery: str,
    note: str,
    media_type: str,
) -> int:
    # The data part also carries the offer id, token and key base64, the file
    # part and the agent fields; the margin covers them, and an ASCII encoding
    # is the widest form of a non-ASCII string.
    data = {
        "type": "peers.file.offer",
        "offer_id": "00000000-0000-4000-8000-000000000000",
        "path": path,
        "real_path": real_path,
        "name": name,
        "path_type": path_type,
        "size": size,
        "sha256": "",
        "mode": mode,
        "owner": {"uid": owner_uid, "name": owner_name},
        "modified": modified,
        "delivery": delivery,
        "expires_in_ms": 0,
        "note": note,
        "media_type": media_type,
        "key": "",
    }
    return len(json.dumps(data, ensure_ascii=True).encode("utf-8")) + 4096
