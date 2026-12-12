"""Tests of the SDK's error base."""

from peers._errors import PeersError


def test_peers_error_is_an_exception() -> None:
    error = PeersError("boom")
    assert isinstance(error, Exception)
    assert str(error) == "boom"
