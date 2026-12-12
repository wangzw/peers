"""Tests of the generated local interface code."""

import importlib
from pathlib import Path

import pytest
from grpclib.const import Status
from grpclib.encoding.proto import ProtoStatusDetailsCodec

from peers._localpb import local_grpc, local_pb2


def test_messages_are_imported_package_relative() -> None:
    assert local_pb2.__name__ == "peers._localpb.local_pb2"
    source_path = local_grpc.__file__
    assert source_path is not None
    source = Path(source_path).read_text(encoding="utf-8")
    assert "from . import local_pb2" in source
    assert "\nimport local_pb2\n" not in source


def test_a_top_level_local_pb2_is_not_importable() -> None:
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("local_pb2")


def test_error_detail_round_trips_through_the_status_details_codec() -> None:
    detail = local_pb2.ErrorDetail(
        code=local_pb2.ERROR_CODE_NOT_FOUND,
        message="no such agent",
        originating_broker_fingerprint=b"\x01\x02",
        relay_reason=local_pb2.RELAY_FAILURE_REASON_UNREACHABLE,
    )
    codec = ProtoStatusDetailsCodec()
    encoded = codec.encode(Status.NOT_FOUND, "not found", [detail])
    decoded = codec.decode(Status.NOT_FOUND, "not found", encoded)
    assert len(decoded) == 1
    assert isinstance(decoded[0], local_pb2.ErrorDetail)
    assert decoded[0] == detail


def test_the_generated_stub_class_is_present() -> None:
    assert local_grpc.LocalStub.__name__ == "LocalStub"
