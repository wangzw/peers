"""Tests of the package version and the logger setup."""

import logging

import peers


def test_version_is_the_tree_placeholder() -> None:
    assert peers.__version__ == "0.0.0.dev0"


def test_package_logger_has_a_null_handler() -> None:
    handlers = logging.getLogger("peers").handlers
    assert any(isinstance(handler, logging.NullHandler) for handler in handlers)
