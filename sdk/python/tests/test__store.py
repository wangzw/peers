"""Tests of the store queue and the topic merge."""

import asyncio
import contextlib

import pytest

from peers._status import Direction
from peers._store import (
    StoreQueue,
    _StoreCallCancelled,
    append_record,
    merge_topics,
    save_topics,
)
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


async def test_concurrent_enqueues_never_overlap() -> None:
    events: list[str] = []

    async def first() -> None:
        events.append("first in")
        await asyncio.sleep(0.01)
        events.append("first out")

    async def second() -> None:
        events.append("second in")
        events.append("second out")

    queue = StoreQueue(_NullStore())
    both = asyncio.gather(queue.enqueue(first), queue.enqueue(second))
    await both
    await queue.close()
    assert events == ["first in", "first out", "second in", "second out"]


async def test_a_call_made_while_closing_never_overlaps_the_worker() -> None:
    """A call enqueued after close starts waits for the draining worker."""
    events: list[str] = []
    slow_started = asyncio.Event()
    release_slow = asyncio.Event()

    async def slow() -> None:
        events.append("slow in")
        slow_started.set()
        await release_slow.wait()
        events.append("slow out")

    async def first() -> None:
        events.append("first in")
        await asyncio.sleep(0)
        events.append("first out")

    async def second() -> None:
        events.append("second in")
        await asyncio.sleep(0)
        events.append("second out")

    queue = StoreQueue(_NullStore())
    slow_task = asyncio.ensure_future(queue.enqueue(slow))
    await asyncio.wait_for(slow_started.wait(), 1)
    closing = asyncio.ensure_future(queue.close())
    await asyncio.sleep(0)
    first_task = asyncio.ensure_future(queue.enqueue(first))
    second_task = asyncio.ensure_future(queue.enqueue(second))
    await asyncio.sleep(0)
    release_slow.set()
    await asyncio.wait_for(
        asyncio.gather(slow_task, closing, first_task, second_task), 2
    )
    assert events in (
        ["slow in", "slow out", "first in", "first out", "second in", "second out"],
        ["slow in", "slow out", "second in", "second out", "first in", "first out"],
    )


async def test_a_self_cancelled_store_call_does_not_stop_the_worker() -> None:
    ran: list[str] = []

    async def cancels_itself() -> None:
        raise asyncio.CancelledError()

    async def later() -> None:
        ran.append("later")

    queue = StoreQueue(_NullStore())
    with pytest.raises(_StoreCallCancelled):
        await queue.enqueue(cancels_itself)
    await asyncio.wait_for(queue.enqueue(later), 1)
    await queue.close()
    assert ran == ["later"]


async def test_a_store_call_raising_a_base_exception_does_not_stop_the_worker() -> None:
    class Stop(BaseException):
        pass

    async def raises() -> None:
        raise Stop()

    async def later() -> None:
        return None

    queue = StoreQueue(_NullStore())
    with pytest.raises(Stop):
        await queue.enqueue(raises)
    await asyncio.wait_for(queue.enqueue(later), 1)
    await queue.close()


async def test_enqueue_after_close_runs_the_call_inline() -> None:
    ran: list[str] = []

    async def call() -> None:
        ran.append("call")

    queue = StoreQueue(_NullStore())
    await queue.close()
    await asyncio.wait_for(queue.enqueue(call), 1)
    assert ran == ["call"]


async def test_an_inline_call_runs_to_its_end_when_the_caller_is_cancelled() -> None:
    """A call made after close still runs after its caller is cancelled."""
    records: list[str] = []
    done = asyncio.Event()
    slow_started = asyncio.Event()
    release_slow = asyncio.Event()

    class RecordingStore:
        async def load_topics(self) -> list[Topic]:
            return []

        async def save_topics(self, topics: list[Topic]) -> None:
            return None

        async def append_record(self, record: Record) -> None:
            records.append(record.text)
            done.set()

    async def slow() -> None:
        slow_started.set()
        await release_slow.wait()

    store = RecordingStore()
    queue = StoreQueue(store)
    slow_task = asyncio.ensure_future(queue.enqueue(slow))
    await asyncio.wait_for(slow_started.wait(), 1)
    closing = asyncio.ensure_future(queue.close())
    await asyncio.sleep(0)
    caller = asyncio.ensure_future(queue.enqueue(append_record(store, incoming("x"))))
    await asyncio.sleep(0)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    release_slow.set()
    await asyncio.wait_for(asyncio.gather(slow_task, closing), 2)
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(done.wait(), 1)
    assert records == ["x"]


class _NullStore:
    async def load_topics(self) -> list[Topic]:
        return []

    async def save_topics(self, topics: list[Topic]) -> None:
        return None

    async def append_record(self, record: Record) -> None:
        return None
