"""Dispatching one registration's deliveries to its handler."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, cast

from ._errors import (
    REPORT_CLOSING_TEXT,
    REPORT_PANICKED_TEXT,
    REPORT_TIME_LIMIT_TEXT,
    REPORT_WAITED_TEXT,
)
from ._localpb import local_pb2
from ._status import Outcome, outcome_to_proto
from ._types import Message

Handler = Callable[[Message], "Outcome | Awaitable[Outcome]"]
Report = Callable[[int, int, str], None]
Accepted = Callable[[Message], Awaitable[None]]
FileDispatch = Callable[[local_pb2.Delivery], Awaitable[Callable[[], Awaitable[None]]]]


@dataclass
class _Queued:
    delivery: local_pb2.Delivery
    deadline: float


class Dispatcher:
    """Hands one registration's deliveries to the handler one at a time."""

    def __init__(
        self,
        handler: Handler,
        accepted: Accepted,
        report: Report,
        logger: logging.Logger,
        file_dispatch: FileDispatch | None = None,
    ) -> None:
        self._handler = handler
        self._accepted = accepted
        self._report = report
        self._logger = logger
        self._file_dispatch = file_dispatch
        self._loop = asyncio.get_running_loop()
        self._queue: deque[_Queued] = deque()
        self._wake = asyncio.Event()
        self._closing = False
        self._report_lock = asyncio.Lock()
        self._answers: set[asyncio.Task[Any]] = set()
        self._worker = self._loop.create_task(self._run())

    def dispatch(self, delivery: local_pb2.Delivery) -> None:
        """Queue one delivery, or report it closing once the dispatcher closes."""
        deadline = self._loop.time() + delivery.time_limit_ms / 1000.0
        if self._closing:
            self._settle_now(
                delivery.delivery_id, Outcome.NOT_ACCEPTED, REPORT_CLOSING_TEXT
            )
            return
        self._queue.append(_Queued(delivery=delivery, deadline=deadline))
        self._wake.set()

    async def _run(self) -> None:
        while True:
            if not self._queue:
                if self._closing:
                    return
                self._wake.clear()
                await self._wake.wait()
                continue
            queued = self._queue.popleft()
            if self._closing:
                await self._settle(
                    queued.delivery.delivery_id,
                    Outcome.NOT_ACCEPTED,
                    REPORT_CLOSING_TEXT,
                )
            elif self._loop.time() >= queued.deadline:
                await self._settle(
                    queued.delivery.delivery_id,
                    Outcome.NOT_ACCEPTED,
                    REPORT_WAITED_TEXT,
                )
            else:
                await self._hand_off(queued)

    async def _hand_off(self, queued: _Queued) -> None:
        if queued.delivery.HasField("file") and self._file_dispatch is not None:
            await self._hand_off_file(queued)
            return
        delivery = queued.delivery
        message = Message(
            id=delivery.message_id,
            sender=delivery.sender,
            text=delivery.text,
            deadline=queued.deadline,
        )
        task = self._loop.create_task(self._call_handler(message))
        task.add_done_callback(_discard_outcome)
        remaining = max(0.0, queued.deadline - self._loop.time())
        try:
            done, _ = await asyncio.wait({task}, timeout=remaining)
        except asyncio.CancelledError:
            task.cancel()
            raise
        if task not in done:
            task.cancel()
            await self._settle(
                delivery.delivery_id, Outcome.UNCERTAIN, REPORT_TIME_LIMIT_TEXT
            )
            return
        try:
            result = task.result()
        except asyncio.CancelledError:
            # The handler cancelled itself; the delivery is still owed a
            # report, as for any handler that raised.
            self._logger.error("delivery handler cancelled itself")
            await self._settle(
                delivery.delivery_id, Outcome.UNCERTAIN, REPORT_PANICKED_TEXT
            )
            return
        except Exception:
            self._logger.exception("delivery handler raised")
            await self._settle(
                delivery.delivery_id, Outcome.UNCERTAIN, REPORT_PANICKED_TEXT
            )
            return
        try:
            outcome = Outcome(cast("str", result))
        except (TypeError, ValueError):
            outcome = Outcome.UNCERTAIN
        if outcome is Outcome.ACCEPTED:
            await self._accepted(message)
        await self._settle(delivery.delivery_id, outcome, "")

    async def _hand_off_file(self, queued: _Queued) -> None:
        """Hand a file delivery to the engine, report it, then send its answer."""
        dispatch = self._file_dispatch
        assert dispatch is not None
        delivery = queued.delivery

        async def run() -> Callable[[], Awaitable[None]]:
            return await dispatch(delivery)

        task: asyncio.Task[Callable[[], Awaitable[None]]] = self._loop.create_task(
            run()
        )
        task.add_done_callback(_discard_outcome)
        remaining = max(0.0, queued.deadline - self._loop.time())
        try:
            done, _ = await asyncio.wait({task}, timeout=remaining)
        except asyncio.CancelledError:
            task.cancel()
            raise
        if task not in done:
            task.cancel()
            await self._settle(
                delivery.delivery_id, Outcome.UNCERTAIN, REPORT_TIME_LIMIT_TEXT
            )
            return
        try:
            answer = task.result()
        except asyncio.CancelledError:
            self._logger.error("file delivery handler cancelled itself")
            await self._settle(
                delivery.delivery_id, Outcome.UNCERTAIN, REPORT_PANICKED_TEXT
            )
            return
        except Exception:
            self._logger.exception("file delivery handler raised")
            await self._settle(
                delivery.delivery_id, Outcome.UNCERTAIN, REPORT_PANICKED_TEXT
            )
            return
        await self._settle(delivery.delivery_id, Outcome.ACCEPTED, "")
        # Send the answer on its own task so a slow Send never holds the
        # dispatcher; the report already went out, as the contract orders.
        answer_task: asyncio.Task[None] = self._loop.create_task(
            self._send_answer(answer)
        )
        self._answers.add(answer_task)
        answer_task.add_done_callback(self._answers.discard)

    async def _send_answer(self, answer: Callable[[], Awaitable[None]]) -> None:
        try:
            await answer()
        except asyncio.CancelledError:
            raise
        except Exception:
            self._logger.exception("file answer could not be sent")

    async def _call_handler(self, message: Message) -> object:
        result = self._handler(message)
        if inspect.isawaitable(result):
            return await result
        return result

    async def _settle(self, delivery_id: int, outcome: Outcome, detail: str) -> None:
        async with self._report_lock:
            self._report(delivery_id, outcome_to_proto(outcome), detail)

    def _settle_now(self, delivery_id: int, outcome: Outcome, detail: str) -> None:
        self._report(delivery_id, outcome_to_proto(outcome), detail)

    def mark_closing(self) -> None:
        """Report every later and queued delivery not accepted; keep the running one."""
        self._closing = True
        self._wake.set()

    async def close(self) -> None:
        """Mark closing and wait until the running delivery has settled."""
        self.mark_closing()
        await self._worker
        answers = list(self._answers)
        for task in answers:
            task.cancel()
        if answers:
            await asyncio.gather(*answers, return_exceptions=True)


def _discard_outcome(task: asyncio.Task[Any]) -> None:
    """Retrieve a cancelled handler's outcome so it is not reported as unhandled."""
    if not task.cancelled():
        task.exception()
