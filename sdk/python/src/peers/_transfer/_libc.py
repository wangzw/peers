"""The C library calls the file-transfer engine needs but Python lacks.

On Linux the engine also uses ``os.getxattr`` for the receiving directory's
access ACL; on macOS the ACL is read through ``acl_get_fd_np`` and the ACL
entry functions.  A call that fails raises :class:`OSError` with the C
library's errno; the account-identity mapping reports its error number as
a return value instead.
"""

from __future__ import annotations

import ctypes
import errno
import fcntl
import os
import struct
import sys
from typing import Any, NoReturn

_RENAME_NOREPLACE = 1
_RENAME_EXCL = 4

# Linux file-system magic numbers of statfs(2)'s f_type.
_TMPFS_MAGIC = 0x01021994
_RAMFS_MAGIC = 0x858458F6
_PROC_MAGIC = 0x9FA0
_SYSFS_MAGIC = 0x62656572
_DEBUGFS_MAGIC = 0x64626720
_SECURITYFS_MAGIC = 0x73636673
_TRACEFS_MAGIC = 0x74726163
_PSEUDO_MAGIC = frozenset(
    {
        _PROC_MAGIC,
        _SYSFS_MAGIC,
        _DEBUGFS_MAGIC,
        _SECURITYFS_MAGIC,
        _TRACEFS_MAGIC,
    }
)

_STATFS_BUFFER = 4096
# struct statfs (the $INODE64 variant) on macOS holds f_fstypename here.
_DARWIN_FSTYPENAME_OFFSET = 72
_DARWIN_FSTYPENAME_LENGTH = 16
_MAXPATHLEN = 1024
_PC_CASE_SENSITIVE = 11

# macOS ACL constants from <sys/acl.h>.  An extended ACL's tag is
# ACL_EXTENDED_ALLOW (1) or ACL_EXTENDED_DENY (2); 2 is not a user entry.
_ACL_TYPE_EXTENDED = 0x100
_ACL_FIRST_ENTRY = 0
_ACL_NEXT_ENTRY = -1
_ACL_EXTENDED_ALLOW = 1
_ACL_WRITE_DATA = 1 << 2
_ACL_DELETE = 1 << 4
_ACL_APPEND_DATA = 1 << 5
_ACL_DELETE_CHILD = 1 << 6
_ACL_WRITE_SECURITY = 1 << 12
_ACL_CHANGE_OWNER = 1 << 13
_ACL_GENERIC_ALL = 1 << 21
_ACL_GENERIC_WRITE = 1 << 23

# macOS <sys/kauth.h>'s well-known principals: a 12-byte fingerprint and a
# big-endian code.  The well-known owner GUID names the directory's owner and
# nobody names no principal.
_WKG_FINGERPRINT = bytes((0xAB, 0xCD, 0xEF)) * 4
_WKG_OWNER = _WKG_FINGERPRINT + b"\x00\x00\x00\x0a"
_WKG_GROUP = _WKG_FINGERPRINT + b"\x00\x00\x00\x10"
_WKG_EVERYBODY = _WKG_FINGERPRINT + b"\x00\x00\x00\x0c"
_WKG_NOBODY = _WKG_FINGERPRINT + b"\xff\xff\xff\xfe"

# macOS <sys/fcntl.h> F_PREALLOCATE and <sys/attr.h> fstore_t.
_F_PREALLOCATE = 42
_F_ALLOCATECONTIG = 0x00000002
_F_ALLOCATEALL = 0x00000004
_F_PEOFPOSMODE = 3

# Linux access ACL xattr values: struct posix_acl_xattr_entry.
_ACL_XATTR_VERSION = 2
_ACL_XATTR_USER = 0x02
_ACL_XATTR_GROUP = 0x08
_ACL_XATTR_WRITE = 0x02

_ENOATTR = getattr(errno, "ENOATTR", errno.ENODATA)
_NOT_SUPPORTED = {errno.ENOTSUP}
if hasattr(errno, "EOPNOTSUPP"):
    _NOT_SUPPORTED.add(errno.EOPNOTSUPP)
_NO_PREALLOCATION = {errno.ENOTSUP, errno.EINVAL}
_NO_PREALLOCATION.add(getattr(errno, "ENOTTY", errno.EINVAL))
if hasattr(errno, "EOPNOTSUPP"):
    _NO_PREALLOCATION.add(errno.EOPNOTSUPP)
_LINUX_FALLOCATE_UNSUPPORTED = {errno.EINVAL, errno.ENOSYS}
if hasattr(errno, "EOPNOTSUPP"):
    _LINUX_FALLOCATE_UNSUPPORTED.add(errno.EOPNOTSUPP)
_LINUX_FALLOCATE_UNSUPPORTED.add(errno.ENOTSUP)


def memory_backed(fs_type: int | str) -> bool:
    """Whether a file-system type names a memory-backed file system."""
    if isinstance(fs_type, str):
        return fs_type == "tmpfs"
    return fs_type in (_TMPFS_MAGIC, _RAMFS_MAGIC)


def pseudo_filesystem(fs_type: int | str) -> bool:
    """Whether a file-system type is one of Linux's kernel pseudo file systems."""
    if isinstance(fs_type, str):
        return False
    return fs_type in _PSEUDO_MAGIC


def _libc() -> ctypes.CDLL:
    try:
        return ctypes.CDLL(None, use_errno=True)
    except OSError as exc:
        raise OSError(errno.ENOSYS, "the C library is not available") from exc


def _func(libc: ctypes.CDLL, name: str, argtypes: list[Any], restype: Any) -> Any:
    try:
        fn = getattr(libc, name)
    except AttributeError as exc:
        raise OSError(errno.ENOSYS, f"the C library has no {name}") from exc
    fn.argtypes = argtypes
    fn.restype = restype
    return fn


def _raise_errno(name: str) -> NoReturn:
    err = ctypes.get_errno()
    raise OSError(err, os.strerror(err), name)


def filesystem_type(fd: int) -> int | str:
    """The file-system type of the open *fd*: f_type on Linux, its name on macOS."""
    if sys.platform.startswith("linux"):
        buf = ctypes.create_string_buffer(_STATFS_BUFFER)
        fstatfs = _func(
            _libc(), "fstatfs", [ctypes.c_int, ctypes.c_void_p], ctypes.c_int
        )
        if fstatfs(fd, buf) != 0:
            _raise_errno("fstatfs")
        return int(struct.unpack_from("l", buf.raw, 0)[0])
    if sys.platform == "darwin":
        buf = ctypes.create_string_buffer(_STATFS_BUFFER)
        libc = _libc()
        try:
            fstatfs = _func(
                libc,
                "fstatfs$INODE64",
                [ctypes.c_int, ctypes.c_void_p],
                ctypes.c_int,
            )
        except OSError:
            fstatfs = _func(
                libc, "fstatfs", [ctypes.c_int, ctypes.c_void_p], ctypes.c_int
            )
        if fstatfs(fd, buf) != 0:
            _raise_errno("fstatfs")
        start = _DARWIN_FSTYPENAME_OFFSET
        end = start + _DARWIN_FSTYPENAME_LENGTH
        raw = buf.raw[start:end].split(b"\0", 1)[0]
        return raw.decode("ascii", "replace")
    raise OSError(
        errno.ENOSYS, f"the file system type is not supported on {sys.platform}"
    )


def descriptor_path(fd: int) -> bytes:
    """The exact bytes of the open *fd*'s path."""
    if sys.platform.startswith("linux"):
        path = os.readlink(f"/proc/self/fd/{fd}".encode())
        if path.endswith(b" (deleted)") and os.fstat(fd).st_nlink == 0:
            return path[: -len(b" (deleted)")]
        return path
    if sys.platform == "darwin":
        getpath = getattr(fcntl, "F_GETPATH", None)
        if getpath is None:
            raise OSError(errno.ENOSYS, "Python has no F_GETPATH")
        result = fcntl.fcntl(fd, getpath, bytes(_MAXPATHLEN))
        data = result if isinstance(result, bytes) else bytes(result)
        return data.split(b"\0", 1)[0]
    raise OSError(
        errno.ENOSYS, f"a descriptor's path is not supported on {sys.platform}"
    )


def rename_no_replace(src_dir_fd: int, src: str, dst_dir_fd: int, dst: str) -> None:
    """Rename *src* to *dst* within their directories, never replacing *dst*."""
    if sys.platform.startswith("linux"):
        renameat2 = _func(
            _libc(),
            "renameat2",
            [
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_uint,
            ],
            ctypes.c_int,
        )
        if (
            renameat2(
                src_dir_fd,
                os.fsencode(src),
                dst_dir_fd,
                os.fsencode(dst),
                _RENAME_NOREPLACE,
            )
            != 0
        ):
            _raise_errno("renameat2")
        return
    if sys.platform == "darwin":
        renameatx = _func(
            _libc(),
            "renameatx_np",
            [
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_uint,
            ],
            ctypes.c_int,
        )
        if (
            renameatx(
                src_dir_fd,
                os.fsencode(src),
                dst_dir_fd,
                os.fsencode(dst),
                _RENAME_EXCL,
            )
            != 0
        ):
            _raise_errno("renameatx_np")
        return
    raise OSError(
        errno.ENOSYS, f"a no-replace rename is not supported on {sys.platform}"
    )


def fallocate(fd: int, offset: int, length: int) -> None:
    """Allocate disk blocks for *length* bytes of the open *fd* at *offset*."""
    if sys.platform.startswith("linux"):
        libc = _libc()
        try:
            allocate = _func(
                libc,
                "fallocate64",
                [
                    ctypes.c_int,
                    ctypes.c_int,
                    ctypes.c_longlong,
                    ctypes.c_longlong,
                ],
                ctypes.c_int,
            )
        except OSError:
            try:
                allocate = _func(
                    libc,
                    "fallocate",
                    [
                        ctypes.c_int,
                        ctypes.c_int,
                        ctypes.c_longlong,
                        ctypes.c_longlong,
                    ],
                    ctypes.c_int,
                )
            except OSError as exc:
                if exc.errno == errno.ENOSYS:
                    return
                raise
        if allocate(fd, 0, offset, length) != 0:
            err = ctypes.get_errno()
            if err in _LINUX_FALLOCATE_UNSUPPORTED:
                return
            raise OSError(err, os.strerror(err), "fallocate")
        return
    if sys.platform == "darwin":
        preallocate = getattr(fcntl, "F_PREALLOCATE", _F_PREALLOCATE)
        # Segments are allocated in order, so the part file's physical end is
        # the segment's start and the system is told only the length.
        try:
            fcntl.fcntl(fd, preallocate, _fstore(_F_ALLOCATECONTIG, length))
            return
        except OSError:
            pass
        try:
            fcntl.fcntl(fd, preallocate, _fstore(_F_ALLOCATEALL, length))
        except OSError as exc:
            if exc.errno in _NO_PREALLOCATION:
                return
            raise
        return
    raise OSError(errno.ENOSYS, f"allocation is not supported on {sys.platform}")


def case_insensitive(fd: int) -> bool:
    """Whether the volume holding *fd* compares names without regard to case."""
    if sys.platform.startswith("linux"):
        return False
    if sys.platform == "darwin":
        try:
            return os.fpathconf(fd, _PC_CASE_SENSITIVE) == 0
        except OSError:
            return True
    return False


def case_insensitive_path(path: str) -> bool:
    """Whether the volume holding *path* compares names without regard to case."""
    if sys.platform.startswith("linux"):
        return False
    if sys.platform == "darwin":
        parent = os.path.dirname(path) or "."
        try:
            fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        except OSError:
            return True
        try:
            return case_insensitive(fd)
        finally:
            os.close(fd)
    return False


def _fstore(flags: int, length: int) -> bytes:
    return struct.pack("=I i q q q", flags, _F_PEOFPOSMODE, 0, length, 0)


def acl_grants_others_write(fd: int, uid: int) -> bool:
    """Whether the directory's ACL lets a principal other than its owner write.

    *uid* is the directory's ``st_uid`` from the ownership check's fstat.
    """
    if sys.platform.startswith("linux"):
        return _linux_acl_grants(fd)
    if sys.platform == "darwin":
        return _darwin_acl_grants(fd, uid)
    raise OSError(errno.ENOSYS, f"an ACL is not supported on {sys.platform}")


def _linux_acl_grants(fd: int) -> bool:
    path = f"/proc/self/fd/{fd}"
    getxattr = getattr(os, "getxattr", None)
    if getxattr is None:
        raise OSError(errno.ENOTSUP, "this platform has no getxattr")
    try:
        data = bytes(getxattr(path, "system.posix_acl_access"))
    except OSError as exc:
        if exc.errno == _ENOATTR or exc.errno in _NOT_SUPPORTED:
            return False
        detail = os.strerror(exc.errno) if exc.errno is not None else str(exc)
        raise OSError(
            exc.errno,
            "cannot read the access control list: " + detail[:1].lower() + detail[1:],
        ) from exc
    if not data:
        return False
    if (
        len(data) < 4
        or struct.unpack_from("<I", data, 0)[0] != _ACL_XATTR_VERSION
        or (len(data) - 4) % 8 != 0
    ):
        raise OSError(errno.EINVAL, "the attribute is malformed")
    offset = 4
    while offset + 8 <= len(data):
        tag, perm, _id = struct.unpack_from("<HHI", data, offset)
        offset += 8
        if tag in (_ACL_XATTR_USER, _ACL_XATTR_GROUP) and perm & _ACL_XATTR_WRITE:
            return True
    return False


def _darwin_acl_grants(fd: int, uid: int) -> bool:
    libc = _libc()
    get_acl = _func(
        libc, "acl_get_fd_np", [ctypes.c_int, ctypes.c_int], ctypes.c_void_p
    )
    get_entry = _func(
        libc,
        "acl_get_entry",
        [ctypes.c_void_p, ctypes.c_int, ctypes.POINTER(ctypes.c_void_p)],
        ctypes.c_int,
    )
    get_tag = _func(
        libc,
        "acl_get_tag_type",
        [ctypes.c_void_p, ctypes.POINTER(ctypes.c_int)],
        ctypes.c_int,
    )
    get_permset = _func(
        libc,
        "acl_get_permset",
        [ctypes.c_void_p, ctypes.POINTER(ctypes.c_void_p)],
        ctypes.c_int,
    )
    get_perm = _func(
        libc, "acl_get_perm_np", [ctypes.c_void_p, ctypes.c_int], ctypes.c_int
    )
    get_qualifier = _func(libc, "acl_get_qualifier", [ctypes.c_void_p], ctypes.c_void_p)
    free = _func(libc, "acl_free", [ctypes.c_void_p], ctypes.c_int)
    uid_to_uuid = _func(
        libc, "mbr_uid_to_uuid", [ctypes.c_uint32, ctypes.c_void_p], ctypes.c_int
    )
    acl = get_acl(fd, _ACL_TYPE_EXTENDED)
    if not acl:
        err = ctypes.get_errno()
        if err in (0, errno.ENOENT) or err in _NOT_SUPPORTED:
            return False
        _raise_errno("acl_get_fd_np")
    owner_uuid = ctypes.create_string_buffer(16)
    result = uid_to_uuid(uid, owner_uuid)
    if result != 0:
        free(acl)
        raise OSError(result, os.strerror(result), "mbr_uid_to_uuid")
    try:
        entry = ctypes.c_void_p()
        entry_id = _ACL_FIRST_ENTRY
        while True:
            got = get_entry(acl, entry_id, ctypes.byref(entry))
            if got == -1:
                err = ctypes.get_errno()
                if err in (0, errno.EINVAL):
                    return False
                _raise_errno("acl_get_entry")
            if got != 0:
                return False
            entry_id = _ACL_NEXT_ENTRY
            if _darwin_entry_grants_write(
                entry,
                owner_uuid.raw,
                get_tag,
                get_permset,
                get_perm,
                get_qualifier,
                free,
            ):
                return True
    finally:
        free(acl)


def _darwin_entry_grants_write(
    entry: Any,
    owner_uuid: bytes,
    get_tag: Any,
    get_permset: Any,
    get_perm: Any,
    get_qualifier: Any,
    free: Any,
) -> bool:
    tag = ctypes.c_int()
    if get_tag(entry, ctypes.byref(tag)) != 0:
        _raise_errno("acl_get_tag_type")
    if tag.value != _ACL_EXTENDED_ALLOW:
        return False
    permset = ctypes.c_void_p()
    if get_permset(entry, ctypes.byref(permset)) != 0:
        _raise_errno("acl_get_permset")
    perms = (
        _ACL_WRITE_DATA,
        _ACL_APPEND_DATA,
        _ACL_DELETE,
        _ACL_DELETE_CHILD,
        _ACL_WRITE_SECURITY,
        _ACL_CHANGE_OWNER,
        _ACL_GENERIC_ALL,
        _ACL_GENERIC_WRITE,
    )
    if not any(get_perm(permset, perm) > 0 for perm in perms):
        return False
    qualifier = get_qualifier(entry)
    if not qualifier:
        return True
    try:
        principal = ctypes.string_at(qualifier, 16)
    finally:
        free(qualifier)
    if principal == _WKG_NOBODY:
        return False
    return principal != _WKG_OWNER and principal != owner_uuid
