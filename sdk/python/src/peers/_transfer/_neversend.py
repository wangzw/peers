"""The never-send list and the whole-component path comparison it shares.

The same comparison serves ``files.no_write_dirs`` on the receiving side, so
the two checks cannot drift apart.  An entry matches itself and every path
below it by whole components; a no-write entry without ``/`` names one path
component.  Paths are compared case-folded on a case-insensitive volume, by
the simple lowercase of each code point from the generated table; invalid
UTF-8 bytes stay unchanged.
"""

from __future__ import annotations

import logging
import os
import stat
from collections.abc import Iterator, Sequence
from dataclasses import dataclass

from .. import _unicode_tables as tables
from . import _policy

_LOGGER = logging.getLogger("peers")

DEFAULT_HARD_LINK_LIMIT = 10_000

_SIMPLE_LOWER = {source: chr(target) for source, target in tables.LOWERCASE}


@dataclass(frozen=True)
class HardLinkMatch:
    """The entry another hard link lies under, the link found, and the walk."""

    entry: str | None
    path: bytes | None
    truncated: bool


class _WalkState:
    def __init__(self) -> None:
        self.seen = 0
        self.matched: str | None = None
        self.matched_path: bytes | None = None
        self.truncated = False


def _simple_lower(char: str) -> str:
    return _SIMPLE_LOWER.get(ord(char), char)


def _fold(value: bytes) -> bytes:
    text = value.decode("utf-8", "surrogateescape")
    folded = "".join(_simple_lower(char) for char in text)
    return folded.encode("utf-8", "surrogateescape")


def _parts(path: bytes) -> tuple[bytes, ...]:
    return tuple(part for part in path.split(b"/") if part)


def _same(left: bytes, right: bytes, fold: bool) -> bool:
    if fold:
        return _fold(left) == _fold(right)
    return left == right


def path_under(candidate: bytes, entry: bytes, *, fold: bool) -> bool:
    """Whether *candidate* is *entry* or lies below it, by whole components."""
    candidate_parts = _parts(candidate)
    entry_parts = _parts(entry)
    if len(candidate_parts) < len(entry_parts):
        return False
    return all(
        _same(part, expected, fold)
        for part, expected in zip(candidate_parts, entry_parts, strict=False)
    )


def _under_any(path: bytes, homes: Sequence[bytes]) -> bool:
    parts = _parts(path)
    for home in homes:
        home_parts = _parts(home)
        if len(parts) >= len(home_parts) and parts[: len(home_parts)] == home_parts:
            return True
    return False


def _other_homes() -> list[bytes]:
    """The homes that are not the adapter's own, when the adapter runs as root."""
    if os.geteuid() != 0:
        return []
    own = os.fsencode(_policy.own_home())
    return [
        os.fsencode(home)
        for home in _policy._homes()
        if home and home != "/" and os.fsencode(home) != own
    ]


def iter_expanded(entries: Sequence[str]) -> Iterator[tuple[str, bytes, bytes]]:
    """Pair every entry with its home-expanded bytes, as written and resolved.

    When root resolves an entry inside another account's home, a link there is
    not followed and the entry is compared as written.
    """
    guard = _other_homes()
    pairs = list(_policy.expand_with_source(entries))
    pairs.sort(key=lambda pair: 0 if pair[0].startswith("~/") else 1)
    for original, expanded in pairs:
        written = os.fsencode(expanded)
        resolved = written if _under_any(written, guard) else os.path.realpath(written)
        yield original, written, resolved


def find_entry(
    candidate: bytes,
    entries: Sequence[str],
    *,
    component: bool,
    fold: bool,
) -> str | None:
    """The entry *candidate* falls under, or None.

    A no-write entry without ``/`` matches any single path component.  An
    entry is compared as written and as resolved.
    """
    for original, written, resolved in iter_expanded(entries):
        original_bytes = os.fsencode(original)
        if component and b"/" not in original_bytes:
            if any(_same(part, original_bytes, fold) for part in _parts(candidate)):
                return original
        elif path_under(candidate, written, fold=fold) or path_under(
            candidate, resolved, fold=fold
        ):
            return original
    return None


def find_send_match(
    paths: Sequence[bytes],
    entries: Sequence[str],
    *,
    fold: bool,
) -> tuple[bytes, str] | None:
    """The first (path, entry) pair under a never-send entry."""
    for candidate in paths:
        entry = find_entry(candidate, entries, component=False, fold=fold)
        if entry is not None:
            return candidate, entry
    return None


def find_send_entry(
    paths: Sequence[bytes],
    entries: Sequence[str],
    *,
    fold: bool,
) -> str | None:
    """The first never-send entry one of *paths* falls under."""
    match = find_send_match(paths, entries, fold=fold)
    return None if match is None else match[1]


def find_no_write_entry(
    path: bytes, entries: Sequence[str], *, fold: bool
) -> str | None:
    """The no-write entry *path* falls under, component entries included."""
    return find_entry(path, entries, component=True, fold=fold)


def hard_links_under_source(
    device: int,
    inode: int,
    entries: Sequence[str],
    *,
    limit: int = DEFAULT_HARD_LINK_LIMIT,
) -> HardLinkMatch:
    """Look for another hard link of (device, inode) under the entries."""
    state = _WalkState()
    ordered = list(iter_expanded(entries))
    ordered.sort(key=lambda item: 0 if item[0].startswith("~/") else 1)
    for original, _written, resolved in ordered:
        _walk_entry(original, resolved, device, inode, state, limit)
        if state.matched is not None or state.truncated:
            break
    return HardLinkMatch(state.matched, state.matched_path, state.truncated)


def _walk_entry(
    entry: str,
    root: bytes,
    device: int,
    inode: int,
    state: _WalkState,
    limit: int,
) -> None:
    try:
        root_stat = os.stat(root, follow_symlinks=False)
    except OSError:
        return
    if root_stat.st_dev != device:
        return
    if stat.S_ISREG(root_stat.st_mode):
        _examine(root, root_stat, entry, device, inode, state, limit)
        return
    if stat.S_ISDIR(root_stat.st_mode):
        _walk_dir(root, entry, device, inode, state, limit)


def _walk_dir(
    root: bytes,
    entry: str,
    device: int,
    inode: int,
    state: _WalkState,
    limit: int,
) -> None:
    try:
        iterator = os.scandir(root)
    except OSError:
        return
    children: list[tuple[bytes, bytes, os.stat_result]] = []
    with iterator:
        for item in iterator:
            try:
                file_stat = item.stat(follow_symlinks=False)
            except OSError:
                continue
            children.append((item.name, item.path, file_stat))
    children.sort(key=lambda child: child[0])
    for _name, path, file_stat in children:
        if state.matched is not None or state.truncated:
            return
        if file_stat.st_dev != device:
            continue
        if stat.S_ISDIR(file_stat.st_mode):
            _walk_dir(path, entry, device, inode, state, limit)
        elif stat.S_ISREG(file_stat.st_mode):
            _examine(path, file_stat, entry, device, inode, state, limit)


def _examine(
    path: bytes,
    file_stat: os.stat_result,
    entry: str,
    device: int,
    inode: int,
    state: _WalkState,
    limit: int,
) -> None:
    state.seen += 1
    if state.seen > limit:
        _LOGGER.warning(
            "the never-send hard-link check is incomplete: it examined %d files "
            "and stopped, so another link of the file may not have been found",
            limit,
        )
        state.truncated = True
        return
    if (file_stat.st_dev, file_stat.st_ino) == (device, inode):
        state.matched = entry
        state.matched_path = path
