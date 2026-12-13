"""Tests of the never-send match, the shared comparison and the hard-link walk."""

from __future__ import annotations

import logging
import os
from pathlib import Path

import pytest

from peers._transfer import _neversend, _policy


def test_an_entry_matches_itself_and_below_but_not_a_sibling() -> None:
    entries = ["/home/u/.ssh"]
    assert (
        _neversend.find_send_entry([b"/home/u/.ssh"], entries, fold=False)
        == "/home/u/.ssh"
    )
    assert (
        _neversend.find_send_entry([b"/home/u/.ssh/id"], entries, fold=False)
        == "/home/u/.ssh"
    )
    assert _neversend.find_send_entry([b"/home/u/.sshx/f"], entries, fold=False) is None
    assert _neversend.find_send_entry([b"/home/u"], entries, fold=False) is None


def test_a_link_in_an_entry_is_matched_as_written_and_resolved(
    tmp_path: Path,
) -> None:
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real)
    assert _neversend.find_send_entry(
        [os.fsencode(link / "file")], [str(link)], fold=False
    ) == str(link)
    assert _neversend.find_send_entry(
        [os.fsencode(real / "file")], [str(link)], fold=False
    ) == str(link)


def test_the_case_fold_is_by_code_point() -> None:
    assert (
        _neversend.find_entry(
            b"/home/u/.SSH/id", ["/home/u/.ssh"], component=False, fold=True
        )
        == "/home/u/.ssh"
    )
    assert (
        _neversend.find_entry(
            b"/home/u/.SSH/id", ["/home/u/.ssh"], component=False, fold=False
        )
        is None
    )
    assert _neversend.path_under(b"/x/\xc3\x84", b"/x/\xc3\xa4", fold=True)
    assert not _neversend.path_under(b"/x/\xc3\x84", b"/x/\xc3\xa4", fold=False)
    assert _neversend.path_under(b"/x/\xc4\xb0", b"/x/i", fold=True)
    assert _neversend.path_under(b"/x/\xff", b"/x/\xff", fold=True)
    assert not _neversend.path_under(b"/x/\xff", b"/x/\xfe", fold=True)


def test_a_component_entry_matches_any_component() -> None:
    assert _neversend.find_no_write_entry(b"/a/.git/x", [".git"], fold=False) == ".git"
    assert _neversend.find_no_write_entry(b"/a/.github/x", [".git"], fold=False) is None
    assert _neversend.find_no_write_entry(b"/a/.GIT/x", [".git"], fold=True) == ".git"


def test_a_no_write_absolute_entry_is_whole_component() -> None:
    entries = ["/etc"]
    assert _neversend.find_no_write_entry(b"/etc/x", entries, fold=False) == "/etc"
    assert _neversend.find_no_write_entry(b"/etcx", entries, fold=False) is None


def test_a_root_home_of_slash_is_not_another_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(_policy, "own_home", lambda: "/root")
    monkeypatch.setattr(_policy, "_homes", lambda: ["/", "/root"])
    assert _neversend._other_homes() == []
    target = tmp_path / "D"
    target.mkdir()
    (target / "file").write_text("x")
    link = tmp_path / "link"
    link.symlink_to(target)
    assert _neversend.find_send_entry(
        [os.fsencode(target / "file")], [str(link)], fold=False
    ) == str(link)


def test_home_entries_are_matched_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_policy, "own_home", lambda: str(tmp_path))
    monkeypatch.setattr(_policy, "_homes", lambda: [str(tmp_path)])
    assert (
        _neversend.find_send_entry(
            [os.fsencode(tmp_path / ".ssh" / "id")],
            [str(tmp_path), "~/.ssh"],
            fold=False,
        )
        == "~/.ssh"
    )


def test_find_send_match_reports_the_matching_path() -> None:
    match = _neversend.find_send_match(
        [b"/safe/file", b"/home/u/.ssh/id"], ["/home/u/.ssh"], fold=False
    )
    assert match == (b"/home/u/.ssh/id", "/home/u/.ssh")


def test_a_second_hard_link_under_an_entry_is_found(tmp_path: Path) -> None:
    entry = tmp_path / "entry"
    entry.mkdir()
    inside = entry / "id"
    inside.write_text("secret")
    outside = tmp_path / "copy"
    os.link(inside, outside)
    stat = outside.stat()
    found = _neversend.hard_links_under_source(stat.st_dev, stat.st_ino, [str(entry)])
    assert found.entry == str(entry)
    assert found.truncated is False


def test_a_root_entry_that_is_a_file_is_checked(tmp_path: Path) -> None:
    target = tmp_path / "file"
    target.write_text("secret")
    alternate = tmp_path / "link"
    os.link(target, alternate)
    stat = target.stat()
    found = _neversend.hard_links_under_source(
        stat.st_dev, stat.st_ino, [str(alternate)]
    )
    assert found.entry == str(alternate)


def test_the_walk_stays_on_the_source_device(tmp_path: Path) -> None:
    entry = tmp_path / "entry"
    entry.mkdir()
    (entry / "file").write_text("x")
    found = _neversend.hard_links_under_source(999_999, 999_999, [str(entry)])
    assert found.entry is None
    assert found.truncated is False


def test_the_bound_cuts_the_walk_and_logs_once(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    entry = tmp_path / "entry"
    entry.mkdir()
    for index in range(3):
        (entry / f"file{index}").write_text("x")
    with caplog.at_level(logging.WARNING, logger="peers"):
        found = _neversend.hard_links_under_source(
            (entry / "file0").stat().st_dev, 999_999, [str(entry)], limit=2
        )
    assert found.truncated is True
    assert found.entry is None
    records = [r for r in caplog.records if r.name == "peers"]
    assert len(records) == 1
    assert "incomplete" in records[0].getMessage()


def test_a_missing_entry_is_skipped(tmp_path: Path) -> None:
    found = _neversend.hard_links_under_source(
        tmp_path.stat().st_dev,
        2,
        [str(tmp_path / "missing"), str(tmp_path)],
    )
    assert found.entry is None
    assert found.truncated is False
