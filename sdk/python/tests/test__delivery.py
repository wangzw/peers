"""Tests of the delivery dispatcher."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import cast

from peers._delivery import Dispatcher
from peers._errors import REPORT_PANICKED_TEXT, REPORT_TIME_LIMIT_TEXT
from peers._localpb import local_pb2
from peers._status import Outcome
from peers._types import Message

ACCEPTED = local_pb2.DELIVERY_OUTCOME_ACCEPTED
NOT_ACCEPTED = local_pb2.DELIVERY_OUTCOME_NOT_ACCEPTED
UNCERTAIN = local_pb2.DELIVERY_OUTCOME_UNCERTAIN

LOGGER = logging.getLogger("peers.tests.delivery")


def delivery(
    delivery_id: int, text: str = "hi", limit_ms: int = 4000
) -> local_pb2.Delivery:
    return local_pb2.Delivery(
        delivery_id=delivery_id,
        message_id=f"m-{delivery_id}",
        sender="sender@host",
        text=text,
        time_limit_ms=limit_ms,
    )


async def noop(_: object) -> None:
    return None


async def handle(_: Message) -> Outcome:
    return Outcome.ACCEPTED


async def wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    for _ in range(int(timeout * 100)):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition did not hold")


async def test_deliveries_reach_the_handler_one_at_a_time() -> None:
    order: list[str] = []

    async def handler(message: Message) -> Outcome:
        order.append(message.text)
        await asyncio.sleep(0)
        return Outcome.ACCEPTED

    reports: list[tuple[int, int, str]] = []
    dispatcher = Dispatcher(
        handler, noop, lambda i, o, d: reports.append((i, o, d)), LOGGER
    )
    dispatcher.dispatch(delivery(1, "a"))
    dispatcher.dispatch(delivery(2, "b"))
    await wait_until(lambda: len(reports) == 2)
    await dispatcher.close()
    assert order == ["a", "b"]
    assert [report[0] for report in reports] == [1, 2]
    assert all(report[1] == ACCEPTED for report in reports)


async def test_an_accepted_message_is_recorded_before_its_report() -> None:
    order: list[str] = []

    async def handler(message: Message) -> Outcome:
        return Outcome.ACCEPTED

    async def accepted(message: Message) -> None:
        order.append("accepted")

    dispatcher = Dispatcher(
        handler,
        accepted,
        lambda i, o, d: order.append("report"),
        LOGGER,
    )
    dispatcher.dispatch(delivery(1))
    await wait_until(lambda: len(order) == 2)
    await dispatcher.close()
    assert order == ["accepted", "report"]


async def test_a_plain_handler_and_its_outcomes() -> None:
    reports: list[tuple[int, int, str]] = []
    dispatcher = Dispatcher(
        lambda message: Outcome.NOT_ACCEPTED,
        noop,
        lambda i, o, d: reports.append((i, o, d)),
        LOGGER,
    )
    dispatcher.dispatch(delivery(1))
    await wait_until(lambda: len(reports) == 1)
    await dispatcher.close()
    assert reports == [(1, NOT_ACCEPTED, "")]


async def test_a_raising_handler_is_uncertain() -> None:
    reports: list[tuple[int, int, str]] = []

    def handler(message: Message) -> Outcome:
        raise RuntimeError("boom")

    dispatcher = Dispatcher(
        handler, noop, lambda i, o, d: reports.append((i, o, d)), LOGGER
    )
    dispatcher.dispatch(delivery(1))
    await wait_until(lambda: len(reports) == 1)
    await dispatcher.close()
    assert reports == [(1, UNCERTAIN, "handler panicked")]


async def test_an_unknown_handler_result_is_uncertain() -> None:
    def unknown(message: Message) -> Outcome:
        return cast("Outcome", "nonsense")

    reports: list[tuple[int, int, str]] = []
    dispatcher = Dispatcher(
        unknown,
        noop,
        lambda i, o, d: reports.append((i, o, d)),
        LOGGER,
    )
    dispatcher.dispatch(delivery(1))
    await wait_until(lambda: len(reports) == 1)
    await dispatcher.close()
    assert reports == [(1, UNCERTAIN, "")]


async def test_a_late_handler_is_uncertain_and_cancelled() -> None:
    reports: list[tuple[int, int, str]] = []
    cancelled = asyncio.Event()
    second_reported = asyncio.Event()

    async def handler(message: Message) -> Outcome:
        if message.text == "late":
            try:
                await asyncio.sleep(1)
            except asyncio.CancelledError:
                cancelled.set()
                raise
            return Outcome.ACCEPTED
        second_reported.set()
        return Outcome.ACCEPTED

    dispatcher = Dispatcher(
        handler,
        noop,
        lambda i, o, d: reports.append((i, o, d)),
        LOGGER,
    )
    dispatcher.dispatch(delivery(1, "late", limit_ms=20))
    dispatcher.dispatch(delivery(2, "next"))
    await wait_until(lambda: len(reports) == 2)
    await asyncio.wait_for(cancelled.wait(), 1)
    await dispatcher.close()
    assert reports == [
        (1, UNCERTAIN, "time limit reached"),
        (2, ACCEPTED, ""),
    ]
    assert second_reported.is_set()


async def test_a_handler_cancelling_itself_is_reported() -> None:
    reports: list[tuple[int, int, str]] = []

    async def handler(message: Message) -> Outcome:
        if message.text == "cancel":
            raise asyncio.CancelledError()
        return Outcome.ACCEPTED

    dispatcher = Dispatcher(
        handler, noop, lambda i, o, d: reports.append((i, o, d)), LOGGER
    )
    dispatcher.dispatch(delivery(1, "cancel"))
    dispatcher.dispatch(delivery(2, "ok"))
    await wait_until(lambda: len(reports) == 2)
    await asyncio.wait_for(dispatcher.close(), 1)
    assert reports == [(1, UNCERTAIN, "handler panicked"), (2, ACCEPTED, "")]


async def test_a_delivery_queued_past_its_deadline_is_not_accepted() -> None:
    reports: list[tuple[int, int, str]] = []
    dispatcher = Dispatcher(
        lambda message: Outcome.ACCEPTED,
        noop,
        lambda i, o, d: reports.append((i, o, d)),
        LOGGER,
    )
    dispatcher.dispatch(delivery(1, limit_ms=0))
    await wait_until(lambda: len(reports) == 1)
    await dispatcher.close()
    assert reports == [(1, NOT_ACCEPTED, "waited past its time limit")]


async def test_a_closed_dispatcher_reports_closing() -> None:
    reports: list[tuple[int, int, str]] = []
    called: list[bool] = []

    def handler(message: Message) -> Outcome:
        called.append(True)
        return Outcome.ACCEPTED

    dispatcher = Dispatcher(
        handler, noop, lambda i, o, d: reports.append((i, o, d)), LOGGER
    )
    dispatcher.mark_closing()
    dispatcher.dispatch(delivery(1))
    await dispatcher.close()
    assert called == []
    assert reports == [(1, NOT_ACCEPTED, "closing")]


def file_delivery(delivery_id: int = 1, limit_ms: int = 4000) -> local_pb2.Delivery:
    return local_pb2.Delivery(
        delivery_id=delivery_id,
        message_id=f"m-{delivery_id}",
        file=local_pb2.FileMessage(offer_id="7c1e5f2a-0000-4000-8000-000000000000"),
        time_limit_ms=limit_ms,
    )


async def test_a_file_answer_is_sent_after_the_accepted_report() -> None:
    order: list[str] = []

    async def file_dispatch(
        delivery: local_pb2.Delivery,
    ) -> Callable[[], Awaitable[None]]:
        async def answer() -> None:
            order.append("answer")

        return answer

    def report(delivery_id: int, outcome: int, detail: str) -> None:
        order.append("report")

    dispatcher = Dispatcher(handle, noop, report, LOGGER, file_dispatch=file_dispatch)
    dispatcher.dispatch(file_delivery())
    await wait_until(lambda: "answer" in order)
    await dispatcher.close()
    assert order == ["report", "answer"]


async def test_a_file_dispatch_past_its_deadline_is_uncertain() -> None:
    async def file_dispatch(
        delivery: local_pb2.Delivery,
    ) -> Callable[[], Awaitable[None]]:
        await asyncio.sleep(1)

        async def answer() -> None:
            return None

        return answer

    reports: list[tuple[int, int, str]] = []
    dispatcher = Dispatcher(
        handle,
        noop,
        lambda delivery_id, outcome, detail: reports.append(
            (delivery_id, outcome, detail)
        ),
        LOGGER,
        file_dispatch=file_dispatch,
    )
    dispatcher.dispatch(file_delivery(limit_ms=20))
    await wait_until(lambda: bool(reports))
    await dispatcher.close()
    assert reports == [(1, UNCERTAIN, REPORT_TIME_LIMIT_TEXT)]


async def test_a_raising_file_dispatch_is_panicked() -> None:
    async def file_dispatch(
        delivery: local_pb2.Delivery,
    ) -> Callable[[], Awaitable[None]]:
        raise RuntimeError("boom")

    reports: list[tuple[int, int, str]] = []
    dispatcher = Dispatcher(
        handle,
        noop,
        lambda delivery_id, outcome, detail: reports.append(
            (delivery_id, outcome, detail)
        ),
        LOGGER,
        file_dispatch=file_dispatch,
    )
    dispatcher.dispatch(file_delivery())
    await wait_until(lambda: bool(reports))
    await dispatcher.close()
    assert reports == [(1, UNCERTAIN, REPORT_PANICKED_TEXT)]
