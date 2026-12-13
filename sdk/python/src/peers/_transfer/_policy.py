"""The file policy, the engine's fixed sizes and its small shared texts.

The values come from ``GetFilePolicy``; a missing or invalid member is refused
with a cause that the SDK puts after ``file policy unavailable: ``.  The sizes
are the same in every language's engine.
"""

from __future__ import annotations

import os
import pwd
import sys
from collections.abc import Sequence
from dataclasses import dataclass

from .. import _unicode_tables as tables
from .._errors import InvalidArgumentError
from .._localpb import local_pb2
from .._names import is_control, is_format, wire_text
from .._status import Code

INLINE_MAX = 750_000
BLOCK_SIZE = 65_536
MAX_PATH_BYTES = 4096
MAX_NOTE_BYTES = 4096
MAX_NAME_BYTES = 255
MAX_OWNER_BYTES = 256
MAX_MEDIA_TYPE = 127
MAX_DETAIL_BYTES = 256
MAX_DATA_PART_BYTES = 128 << 10
SEGMENT_BYTES = 64 << 20
MAX_RESUMES = 16
READY_TIMEOUT = 30.0

# A file event's detail is the resolved local path, at most this many bytes.
MAX_REPORT_DETAIL_BYTES = 1024

MIB = 1024 * 1024


class PolicyError(Exception):
    """A file policy the adapter refuses; ``str`` is the cause of the SDK text."""


@dataclass(frozen=True)
class Policy:
    """The part of a Broker's file policy an adapter enforces."""

    receive_dir: str
    receive_quota_mib: int
    min_free_mib: int
    no_write_dirs: list[str]
    never_send: list[str]
    offer_lifetime: float
    resume_window: float
    stall_timeout: float


def parse_policy(p: local_pb2.FilePolicy | None) -> Policy:
    """Check and convert a ``GetFilePolicy`` answer; nothing defaults."""
    if p is None:
        raise PolicyError("file policy: the Broker returned no policy")
    quota = p.receive_quota_mib
    if quota < 1 or quota > 1_048_576:
        raise PolicyError(
            f"files.receive_quota_mib: must be between 1 and 1048576, got {quota}"
        )
    offer_lifetime = _positive_duration("files.offer_lifetime", p, "offer_lifetime")
    resume_window = _positive_duration("files.resume_window", p, "resume_window")
    stall_timeout = _positive_duration("files.stall_timeout", p, "stall_timeout")
    for entry in p.no_write_dirs:
        if not _valid_no_write_dir(entry):
            raise PolicyError(
                f"files.no_write_dirs entry {quote_untrusted(entry)}: must be an "
                "absolute path, ~/…, or one path component without /"
            )
    for entry in p.never_send:
        if not _valid_never_send(entry):
            raise PolicyError(
                f"files.never_send entry {quote_untrusted(entry)}: must be an "
                "absolute path or ~/…"
            )
    return Policy(
        receive_dir=p.receive_dir,
        receive_quota_mib=quota,
        min_free_mib=p.min_free_mib,
        no_write_dirs=list(p.no_write_dirs),
        never_send=list(p.never_send),
        offer_lifetime=offer_lifetime,
        resume_window=resume_window,
        stall_timeout=stall_timeout,
    )


def _positive_duration(member: str, p: local_pb2.FilePolicy, field: str) -> float:
    if not p.HasField(field):
        raise PolicyError(f"{member}: must be present and positive")
    duration = getattr(p, field)
    total_ns = int(duration.seconds) * 1_000_000_000 + int(duration.nanos)
    value = total_ns / 1_000_000_000
    if value <= 0:
        raise PolicyError(f"{member}: must be positive, got {_duration_text(total_ns)}")
    return value


def _duration_text(total_ns: int) -> str:
    """A duration in Go's time.Duration.String form."""
    sign = "-" if total_ns < 0 else ""
    ns = abs(total_ns)
    if ns == 0:
        return "0s"
    if ns < 1_000:
        return f"{sign}{ns}ns"
    if ns < 1_000_000:
        return sign + _scaled_text(ns, 1_000, "µs")
    if ns < 1_000_000_000:
        return sign + _scaled_text(ns, 1_000_000, "ms")
    whole, fraction = divmod(ns, 1_000_000_000)
    hours, rest = divmod(whole, 3600)
    minutes, seconds = divmod(rest, 60)
    text = ""
    if hours:
        text += f"{hours}h"
    if hours or minutes:
        text += f"{minutes}m"
    text += f"{seconds}"
    if fraction:
        text += "." + f"{fraction:09d}".rstrip("0")
    return sign + text + "s"


def _scaled_text(ns: int, unit: int, suffix: str) -> str:
    whole, fraction = divmod(ns, unit)
    if fraction:
        digits = len(str(unit)) - 1
        return f"{whole}.{fraction:0{digits}d}".rstrip("0") + suffix
    return f"{whole}{suffix}"


def _valid_no_write_dir(entry: str) -> bool:
    if entry == "":
        return False
    return entry.startswith("/") or entry.startswith("~/") or "/" not in entry


def _valid_never_send(entry: str) -> bool:
    if entry == "":
        return False
    return entry.startswith("/") or entry.startswith("~/")


def own_home() -> str:
    """The home directory of the adapter's account."""
    home = os.environ.get("HOME", "")
    if home and os.path.isabs(home):
        return home
    return _home_of(os.geteuid())


def _home_of(uid: int) -> str:
    try:
        return pwd.getpwuid(uid).pw_dir
    except KeyError as exc:
        raise PolicyError(f"the account database has no entry for uid {uid}") from exc


def _homes() -> list[str]:
    """Every home a leading ``~/`` covers for this process."""
    if os.geteuid() != 0:
        return [own_home()]
    if sys.platform == "darwin":
        return _darwin_root_homes()
    return _dedupe(_passwd_homes())


def _darwin_root_homes() -> list[str]:
    return _dedupe([*_passwd_homes(), *_users_homes()])


def _passwd_homes() -> list[str]:
    """The home directories ``/etc/passwd`` lists."""
    homes: list[str] = []
    try:
        with open("/etc/passwd", encoding="utf-8", errors="surrogateescape") as handle:
            for line in handle:
                fields = line.rstrip("\n").split(":")
                if len(fields) >= 6 and fields[5]:
                    homes.append(fields[5])
    except OSError as exc:
        raise PolicyError(f"cannot read /etc/passwd: {cause_text(exc)}") from exc
    return homes


def _users_homes() -> list[str]:
    """Every directory directly under ``/Users`` other than ``Shared``."""
    homes: list[str] = []
    try:
        iterator = os.scandir("/Users")
    except OSError as exc:
        raise PolicyError(f"cannot read /Users: {cause_text(exc)}") from exc
    with iterator:
        for entry in iterator:
            if entry.name == "Shared":
                continue
            try:
                if entry.is_dir(follow_symlinks=False):
                    homes.append(entry.path)
            except OSError as exc:
                raise PolicyError(f"cannot read /Users: {cause_text(exc)}") from exc
    return homes


def _dedupe(homes: Sequence[str]) -> list[str]:
    result: list[str] = []
    for home in homes:
        if home and home not in result:
            result.append(home)
    return result


def _expand_entry(entry: str) -> list[str]:
    if entry.startswith("~/"):
        remainder = entry[2:]
        return [home.rstrip("/") + "/" + remainder for home in _homes()]
    return [entry]


def expand_entries(entries: Sequence[str]) -> list[str]:
    """Expand each entry's leading ``~/``; other entries pass through."""
    expanded: list[str] = []
    for entry in entries:
        expanded.extend(_expand_entry(entry))
    return expanded


def expand_with_source(entries: Sequence[str]) -> list[tuple[str, str]]:
    """Pair each expansion with the entry as it was configured."""
    pairs: list[tuple[str, str]] = []
    for entry in entries:
        for expanded in _expand_entry(entry):
            pairs.append((entry, expanded))
    return pairs


_TAG_FIRST = 0xE0000
_TAG_LAST = 0xE007F
_VARIATION_FIRST = 0xFE00
_VARIATION_LAST = 0xFE0F
_SUPPLEMENT_VARIATION_FIRST = 0xE0100
_SUPPLEMENT_VARIATION_LAST = 0xE01EF


def _in_table(code: int, ranges: Sequence[tuple[int, int]]) -> bool:
    return any(low <= code <= high for low, high in ranges)


def quote_untrusted(value: str) -> str:
    """*value* in design-envelope.md's quoted form for a text's path.

    The form is the same the file-transfer notices use: quotes and backslashes
    escaped, every Cc, Cf, Zl and Zp code point, the tag block and the
    variation selectors written as ``\\u`` escapes (an astral code point as its
    surrogate pair), everything else literally.
    """
    out = ['"']
    for char in wire_text(value):
        code = ord(char)
        if code == 0x22:
            out.append('\\"')
        elif code == 0x5C:
            out.append("\\\\")
        elif (
            _TAG_FIRST <= code <= _TAG_LAST
            or _VARIATION_FIRST <= code <= _VARIATION_LAST
            or _SUPPLEMENT_VARIATION_FIRST <= code <= _SUPPLEMENT_VARIATION_LAST
            or is_control(code)
            or is_format(code)
            or _in_table(code, tables.LINE_SEPARATOR)
            or _in_table(code, tables.PARAGRAPH_SEPARATOR)
        ):
            if code > 0xFFFF:
                value16 = code - 0x10000
                high = 0xD800 + (value16 >> 10)
                low = 0xDC00 + (value16 & 0x3FF)
                out.append(f"\\u{high:04x}\\u{low:04x}")
            else:
                out.append(f"\\u{code:04x}")
        else:
            out.append(char)
    out.append('"')
    return "".join(out)


def cause_text(exc: BaseException) -> str:
    """The cause of a text: an errno's strerror, or an engine-written cause."""
    if isinstance(exc, OSError):
        standard = os.strerror(exc.errno) if exc.errno is not None else ""
        text = exc.strerror or standard or str(exc)
        if text and text != standard:
            return _lower_first(text)
        if standard:
            return _lower_first(standard)
    text = str(exc)
    return text if text else type(exc).__name__


def _lower_first(text: str) -> str:
    return text[:1].lower() + text[1:]


def clip_detail(text: str) -> str:
    """*text* cut to the report detail's bound on a character boundary."""
    data = text.encode("utf-8")
    if len(data) <= MAX_REPORT_DETAIL_BYTES:
        return text
    end = MAX_REPORT_DETAIL_BYTES
    while end > 0 and (data[end] & 0xC0) == 0x80:
        end -= 1
    return data[:end].decode("utf-8", "ignore")


def invalid_argument(text: str) -> InvalidArgumentError:
    """The engine's refusal of a send, carrying *text*."""
    return InvalidArgumentError(code=Code.INVALID_ARGUMENT, message=text)
