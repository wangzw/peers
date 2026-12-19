"""The client that holds one program's registrations with one Broker."""

from __future__ import annotations

import asyncio
import logging
import sys
from collections.abc import Sequence

from ._agent import (
    Agent,
    Handler,
    OnDropped,
    OnMembership,
    OnRegistered,
    OnSessionValue,
    OnState,
    SessionCallback,
    _Stopped,
)
from ._errors import (
    PeersError,
    client_closed_error,
    loading_topics_error,
    memory_without_session_error,
    session_with_topics_error,
    stable_id_error,
)
from ._localclient import BrokerUnavailableError, Conn, Connector
from ._names import check_name, stable_id_valid
from ._session import check_memory, check_memory_types, copy_value
from ._status import Status
from ._store import merge_topics
from ._types import FileHandler, SessionValue, Store, Topic

MAX_STREAMS_PER_CONNECTION = 64


class _PooledConn:
    def __init__(self, conn: Conn) -> None:
        self.conn = conn
        self.streams = 0
        self.dead = False


class _Lease:
    """One stream's hold on a pooled connection."""

    def __init__(self, pool: _Pool, pooled: _PooledConn) -> None:
        self._pool = pool
        self._pooled = pooled

    @property
    def conn(self) -> Conn:
        return self._pooled.conn

    def release(self, *, dead: bool) -> None:
        self._pool._release(self._pooled, dead)


class _Pool:
    """The client's connections, each carrying at most 64 streams."""

    def __init__(self, connector: Connector) -> None:
        self._connector = connector
        self._conns: list[_PooledConn] = []
        self._gate = asyncio.Lock()

    async def acquire(self, stop: asyncio.Event) -> _Lease:
        """A connection with room for one more stream."""
        pooled = self._pick()
        if pooled is not None:
            return _Lease(self, pooled)
        async with self._gate:
            if stop.is_set():
                raise _Stopped
            pooled = self._pick()
            if pooled is not None:
                return _Lease(self, pooled)
            loop = asyncio.get_running_loop()
            connect = loop.create_task(self._connector.connect())
            stopper = loop.create_task(stop.wait())
            try:
                _done, _ = await asyncio.wait(
                    {connect, stopper}, return_when=asyncio.FIRST_COMPLETED
                )
            except asyncio.CancelledError:
                connect.cancel()
                stopper.cancel()
                raise
            if stop.is_set():
                connect.cancel()
                stopper.cancel()
                conn: Conn | None = None
                try:
                    conn = await connect
                except asyncio.CancelledError:
                    task = asyncio.current_task()
                    if task is not None and task.cancelling():
                        raise
                except Exception:
                    pass
                if conn is not None:
                    conn.close()
                raise _Stopped
            stopper.cancel()
            conn = connect.result()
            pooled = _PooledConn(conn)
            pooled.streams = 1
            self._conns.append(pooled)
            return _Lease(self, pooled)

    def _pick(self) -> _PooledConn | None:
        for pooled in self._conns:
            if not pooled.dead and pooled.streams < MAX_STREAMS_PER_CONNECTION:
                pooled.streams += 1
                return pooled
        return None

    def _release(self, pooled: _PooledConn, dead: bool) -> None:
        if dead:
            pooled.dead = True
        pooled.streams -= 1
        if pooled.streams > 0:
            return
        if pooled in self._conns:
            self._conns.remove(pooled)
        pooled.conn.close()

    def close(self) -> None:
        """Close every pooled connection; used when the event loop shuts down."""
        conns = [pooled.conn for pooled in self._conns]
        for pooled in self._conns:
            pooled.dead = True
        self._conns.clear()
        for conn in conns:
            conn.close()


class Client:
    """Every registration one program keeps with one Broker."""

    def __init__(
        self,
        *,
        program: str = "",
        socket_path: str | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self._program = program or "this program"
        self._logger = logger or logging.getLogger("peers")
        self._connector = Connector(socket_path=socket_path, caller=self._program)
        self._pool = _Pool(self._connector)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed = False
        self._close_lock = asyncio.Lock()
        self._agents: set[Agent] = set()

    async def register(
        self,
        *,
        name: str,
        stable_id: str,
        handler: Handler,
        status: Status = Status.UNSET,
        topics: Sequence[Topic] = (),
        store: Store | None = None,
        on_state: OnState | None = None,
        on_registered: OnRegistered | None = None,
        on_membership: OnMembership | None = None,
        on_dropped: OnDropped | None = None,
        session: SessionCallback | None = None,
        session_memory: SessionValue | None = None,
        on_session_value: OnSessionValue | None = None,
        file_handler: FileHandler | None = None,
    ) -> Agent:
        """Start one agent and return it without waiting for the Broker.

        A ``session`` callback must not close its own agent: ``close`` cancels
        the task running the callback and waits for it to end, so a callback
        that awaits ``close`` on its own agent receives ``CancelledError``
        while the close completes.
        """
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError("the client is bound to another event loop")
        if not (sys.platform.startswith("linux") or sys.platform == "darwin"):
            raise PeersError(
                f"the peers SDK runs only on Linux and macOS, not on {sys.platform}"
            )
        check_name(name)
        if not stable_id_valid(stable_id):
            raise stable_id_error()
        session_bound = session is not None
        topic_list = list(topics)
        if session_bound and topic_list:
            raise session_with_topics_error()
        if not session_bound and session_memory is not None:
            raise memory_without_session_error()
        if session_memory is not None:
            check_memory_types(session_memory)
            check_memory(session_memory)
        if self._closed:
            raise client_closed_error()

        if not session_bound and store is not None:
            try:
                loaded = await store.load_topics()
            except asyncio.CancelledError:
                raise
            except BaseException as exc:
                raise loading_topics_error(exc) from exc
            merged, added = merge_topics(loaded, topic_list)
            topic_list = merged
            if added:
                try:
                    await store.save_topics(list(merged))
                except Exception:
                    self._logger.warning("saving the agent's topics failed")
        if self._closed:
            raise client_closed_error()

        memory = copy_value(session_memory) if session_memory is not None else None
        agent = Agent(
            self,
            name=name,
            stable_id=stable_id,
            handler=handler,
            status=status,
            topics=topic_list,
            store=store,
            on_state=on_state,
            on_registered=on_registered,
            on_membership=on_membership,
            on_dropped=on_dropped,
            file_handler=file_handler,
            session=session,
            session_memory=memory,
            on_session_value=on_session_value,
        )
        self._agents.add(agent)
        agent.start()
        return agent

    async def close(self) -> None:
        """Close every agent and make a later register fail."""
        async with self._close_lock:
            if self._closed:
                return
            self._closed = True
        agents = list(self._agents)
        for agent in agents:
            await agent.close()

    async def __aenter__(self) -> Client:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    def _forget_agent(self, agent: Agent) -> None:
        self._agents.discard(agent)

    async def _acquire(self, stop: asyncio.Event) -> _Lease:
        return await self._pool.acquire(stop)

    async def _lost(self) -> BrokerUnavailableError:
        return await self._connector.lost()

    async def _wait_mismatch_end(self, stop: asyncio.Event) -> None:
        await self._connector.wait_mismatch_end(cancel=stop)

    def _shutdown_pool(self) -> None:
        """Close the connections a cancelled registration loop no longer owns."""
        self._pool.close()
