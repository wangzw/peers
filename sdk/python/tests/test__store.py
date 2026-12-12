"""Tests of the store queue and the topic merge."""

import asyncio

import pytest

from peers._status import Direction
from peers._store import StoreQueue, append_record, merge_topics, save_topics
from peers._types import Record, Topic


def incoming(text: str) -> Record:
    from datetime import UTC, datetime

    return Record(
        dir=Direction.INCOMING,
        at=datetime(2026, 1, 1, tzinfo=UTC),
        id="m",
        peer="p",
        text=text,
        result="",
        err=None,
    )


def test_merge_topics_keeps_loaded_entries_first() -> None:
    loaded = [Topic("a", True, "loaded")]
    requested = [Topic("a", False, "ignored"), Topic("b")]
    merged, added = merge_topics(loaded, requested)
    assert merged == [Topic("a", True, "loaded"), Topic("b")]
    assert added is True
    unchanged, added_again = merge_topics(merged, [Topic("b")])
    assert unchanged == merged
    assert added_again is False


async def test_store_calls_run_in_order() -> None:
    calls: list[str] = []

    class FakeStore:
        async def load_topics(self) -> list[Topic]:
            return []

        async def save_topics(self, topics: list[Topic]) -> None:
            calls.append("save")

        async def append_record(self, record: Record) -> None:
            calls.append(record.text)

    store = FakeStore()
    queue = StoreQueue(store)
    await queue.enqueue(append_record(store, incoming("one")))
    await queue.enqueue(save_topics(store, []))
    await queue.close()
    assert calls == ["one", "save"]


async def test_a_call_runs_to_its_end_when_the_waiter_is_cancelled() -> None:
    ran = asyncio.Event()

    class NullStore:
        async def load_topics(self) -> list[Topic]:
            return []

        async def save_topics(self, topics: list[Topic]) -> None:
            return None

        async def append_record(self, record: Record) -> None:
            return None

    async def slow_call() -> None:
        await asyncio.sleep(0.01)
        ran.set()

    queue = StoreQueue(NullStore())
    waiter = asyncio.ensure_future(queue.enqueue(slow_call))
    await asyncio.sleep(0)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    await asyncio.wait_for(ran.wait(), 2)
    await queue.close()


async def test_a_store_failure_reaches_the_waiter() -> None:
    class FailingStore:
        async def load_topics(self) -> list[Topic]:
            return []

        async def save_topics(self, topics: list[Topic]) -> None:
            raise OSError("disk")

        async def append_record(self, record: Record) -> None:
            return None

    store = FailingStore()
    queue = StoreQueue(store)
    with pytest.raises(OSError):
        await queue.enqueue(save_topics(store, []))
    await queue.close()
