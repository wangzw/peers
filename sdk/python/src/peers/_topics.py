"""Remembering one registration's topics and restoring them."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import replace
from typing import TYPE_CHECKING

from ._errors import map_broker_error
from ._localpb import local_pb2
from ._types import Topic

if TYPE_CHECKING:
    from ._agent import Agent, Completion

RESTORE_TIMEOUT = 10.0
RESTORE_BACKOFF_INITIAL = 0.25
RESTORE_BACKOFF_MAX = 30.0
RESTORE_WARN_AFTER = 3

_QUOTA = local_pb2.ERROR_CODE_QUOTA_EXCEEDED
_NOT_REGISTERED = local_pb2.ERROR_CODE_NOT_REGISTERED


class _RestoreOutcome:
    FINISHED = "finished"
    QUOTA = "quota"
    STOP = "stop"


def _error_detail(exc: BaseException) -> local_pb2.ErrorDetail | None:
    from ._localclient._connection import error_detail

    return error_detail(exc)


class TopicMemory:
    """The topic membership one agent remembers between registrations."""

    def __init__(self, core: Agent, initial: list[Topic]) -> None:
        self._core = core
        self._topics = list(initial)
        self._restore_task: asyncio.Task[None] | None = None

    def snapshot(self) -> list[Topic]:
        """A copy of the remembered topics in insertion order."""
        return list(self._topics)

    def get(self, name: str) -> Topic | None:
        for topic in self._topics:
            if topic.name == name:
                return topic
        return None

    def _remember(self, topic: Topic) -> None:
        for index, existing in enumerate(self._topics):
            if existing.name == topic.name:
                self._topics[index] = topic
                return
        self._topics.append(topic)

    def _forget(self, name: str) -> bool:
        for index, existing in enumerate(self._topics):
            if existing.name == name:
                del self._topics[index]
                return True
        return False

    async def join(self, topic: Topic, *, timeout: float | None = None) -> list[str]:
        _, topics = await self.join_if(topic, None, timeout=timeout)
        return topics

    async def join_if(
        self,
        topic: Topic,
        cond: Callable[[], bool] | None,
        *,
        timeout: float | None = None,
    ) -> tuple[bool, list[str]]:
        async with self._core.topic_lock:
            if cond is not None and not cond():
                return False, []
            stub = self._core.stub()
            response = await stub.JoinTopic(
                local_pb2.JoinTopicRequest(
                    agent_id=self._core.agent_id(),
                    name=topic.name,
                    is_public=topic.public,
                    description=topic.description,
                ),
                timeout=timeout,
            )
            self._remember(topic)
            await self._core.membership_changed(list(self._topics))
            return True, list(response.topics)

    async def leave(self, name: str, *, timeout: float | None = None) -> list[str]:
        async with self._core.topic_lock:
            stub = self._core.stub()
            response = await stub.LeaveTopic(
                local_pb2.LeaveTopicRequest(agent_id=self._core.agent_id(), name=name),
                timeout=timeout,
            )
            self._forget(name)
            await self._core.membership_changed(list(self._topics))
            return list(response.topics)

    async def leave_joined(
        self, names: list[str], *, timeout: float | None = None
    ) -> list[str]:
        async with self._core.topic_lock:
            stub = self._core.stub()
            topics: list[str] = []
            left = False
            for name in names:
                if self.get(name) is None:
                    continue
                response = await stub.LeaveTopic(
                    local_pb2.LeaveTopicRequest(
                        agent_id=self._core.agent_id(), name=name
                    ),
                    timeout=timeout,
                )
                self._forget(name)
                await self._core.membership_changed(list(self._topics))
                topics = list(response.topics)
                left = True
            if not left:
                return sorted(topic.name for topic in self._topics)
            return topics

    def on_registration_complete(self, completion: Completion) -> None:
        """Start one restoring round over the topics the completion finds."""
        pending = [topic.name for topic in self._topics]
        self._restore_task = asyncio.get_running_loop().create_task(
            self._restore(completion, pending)
        )
        completion.attach(self._restore_task)

    def on_registration_lost(self) -> None:
        """Stop the restoring round when the registration is lost."""
        if self._restore_task is not None and not self._restore_task.done():
            self._restore_task.cancel()

    async def _restore(self, completion: Completion, pending: list[str]) -> None:
        backoff = RESTORE_BACKOFF_INITIAL
        refusals: dict[str, int] = {}
        warned: set[str] = set()
        while pending and not completion.ended.is_set():
            deferred: list[str] = []
            for name in pending:
                if completion.ended.is_set():
                    return
                outcome, _ = await self._restore_once(completion, name)
                if outcome == _RestoreOutcome.STOP:
                    return
                if outcome == _RestoreOutcome.QUOTA:
                    deferred.append(name)
                    refusals[name] = refusals.get(name, 0) + 1
                    if refusals[name] == RESTORE_WARN_AFTER and name not in warned:
                        warned.add(name)
                        self._core.logger.warning(
                            "a topic is still refused by quota; retrying it with "
                            "backoff while the connection stays up: %s",
                            name,
                        )
            if not deferred:
                return
            pending = deferred
            if not await self._core.sleep(
                self._jitter(backoff), cancel=completion.ended
            ):
                return
            backoff = min(backoff * 2, RESTORE_BACKOFF_MAX)

    def _jitter(self, backoff: float) -> float:
        jittered = backoff * (0.5 + self._core.random())
        return min(RESTORE_BACKOFF_MAX, max(RESTORE_BACKOFF_INITIAL, jittered))

    async def _restore_once(
        self, completion: Completion, name: str
    ) -> tuple[str, BaseException | None]:
        async with self._core.topic_lock:
            topic = self.get(name)
            if topic is None:
                return _RestoreOutcome.FINISHED, None
            return await self._attempt(topic)

    async def _attempt(self, topic: Topic) -> tuple[str, BaseException | None]:
        error = await self._join_once(topic)
        if error is None:
            return _RestoreOutcome.FINISHED, None
        detail = _error_detail(error)
        if detail is None:
            return _RestoreOutcome.STOP, error
        code = int(detail.code)
        if code == _QUOTA:
            return _RestoreOutcome.QUOTA, error
        if code == _NOT_REGISTERED:
            return _RestoreOutcome.STOP, error
        if not topic.public:
            await self._drop(topic, error)
            return _RestoreOutcome.FINISHED, error
        retried = replace(topic, public=False)
        error = await self._join_once(retried)
        if error is None:
            self._remember(retried)
            await self._core.membership_changed(list(self._topics))
            return _RestoreOutcome.FINISHED, None
        detail = _error_detail(error)
        if detail is None:
            return _RestoreOutcome.STOP, error
        code = int(detail.code)
        if code == _QUOTA:
            self._remember(retried)
            await self._core.membership_changed(list(self._topics))
            return _RestoreOutcome.QUOTA, error
        if code == _NOT_REGISTERED:
            return _RestoreOutcome.STOP, error
        await self._drop(retried, error)
        return _RestoreOutcome.FINISHED, error

    async def _drop(self, topic: Topic, error: BaseException) -> None:
        refusal = map_broker_error(error)
        self._core.dropped(topic.name, refusal)
        self._forget(topic.name)
        await self._core.membership_changed(list(self._topics))
        self._core.logger.warning(
            "dropping a topic that could not be restored: %s", topic.name
        )

    async def _join_once(self, topic: Topic) -> BaseException | None:
        try:
            await self._core.stub().JoinTopic(
                local_pb2.JoinTopicRequest(
                    agent_id=self._core.agent_id(),
                    name=topic.name,
                    is_public=topic.public,
                    description=topic.description,
                ),
                timeout=RESTORE_TIMEOUT,
            )
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            return exc
        return None
