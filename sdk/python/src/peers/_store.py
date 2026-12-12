"""The store queue and the topic merge of one registration."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from ._types import Record, Store, Topic


class _StoreCallCancelled(Exception):
    """A store call that cancelled itself, which is not the worker stopping."""


def merge_topics(
    loaded: list[Topic], requested: list[Topic] | tuple[Topic, ...]
) -> tuple[list[Topic], bool]:
    """The loaded topics followed by each requested one whose name is new."""
    merged = list(loaded)
    added = False
    for topic in requested:
        if not any(existing.name == topic.name for existing in merged):
            merged.append(topic)
            added = True
    return merged, added


class StoreQueue:
    """One agent's store calls, run one at a time from a queue.

    A call runs to its end even when the task awaiting it is cancelled.
    """

    def __init__(self, store: Store) -> None:
        self._store = store
        self._queue: asyncio.Queue[
            tuple[Callable[[], Awaitable[None]], asyncio.Future[None]] | None
        ] = asyncio.Queue()
        self._closed = False
        self._lock = asyncio.Lock()
        self._task = asyncio.get_running_loop().create_task(self._run())

    async def enqueue(self, call: Callable[[], Awaitable[None]]) -> None:
        """Queue *call* and wait until the store task has run it."""
        if self._closed:
            # A closed queue's worker may already have returned, so the call
            # runs in a task of its own; the lock is the worker's, so it waits
            # for the drain, and the shield keeps the caller's cancellation
            # from reaching the task.
            await asyncio.shield(self._run_locked(call))
            return
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._queue.put_nowait((call, future))
        await future

    async def _run_locked(self, call: Callable[[], Awaitable[None]]) -> None:
        async with self._lock:
            await call()

    async def _run(self) -> None:
        while True:
            item = await self._queue.get()
            if item is None:
                return
            call, future = item
            try:
                async with self._lock:
                    await call()
            except asyncio.CancelledError:
                task = asyncio.current_task()
                if task is not None and task.cancelling():
                    raise
                # The store call cancelled itself; report it and keep serving.
                if not future.done():
                    future.set_exception(_StoreCallCancelled())
            except BaseException as exc:
                if not future.done():
                    future.set_exception(exc)
            else:
                if not future.done():
                    future.set_result(None)

    async def close(self) -> None:
        """Let every queued call run, then stop."""
        self._closed = True
        self._queue.put_nowait(None)
        await self._task


def save_topics(store: Store, topics: list[Topic]) -> Callable[[], Awaitable[None]]:
    """A store call that replaces the saved membership."""

    async def call() -> None:
        await store.save_topics(list(topics))

    return call


def append_record(store: Store, record: Record) -> Callable[[], Awaitable[None]]:
    """A store call that appends one record."""

    async def call() -> None:
        await store.append_record(record)

    return call
