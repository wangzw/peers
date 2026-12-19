"""The conformance suite's Python driver.

Commands arrive as one JSON object per line on standard input, events go out as
one JSON object per line on standard output, and standard error is free text.
The driver is built on the peers SDK as a program outside this repository would
use it, and imports only the standard library and ``peers``.

See docs/design/modules/sdk/design-sdk-conformance.md "The Line Protocol".
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import tempfile
from datetime import UTC, datetime, timedelta
from typing import Any, BinaryIO

import peers

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_ONE_MS = timedelta(milliseconds=1)
_MAX_FORWARD_SOCKET_PATH = 103


class Emitter:
    """Writes events, one JSON object per line."""

    def __init__(self, stream: BinaryIO) -> None:
        self._stream = stream

    def write(self, event: dict[str, Any]) -> None:
        # Python paths may carry lone surrogates for undecodable bytes; replace
        # each with one U+FFFD as Go's json encoder does for invalid UTF-8.
        text = json.dumps(event, ensure_ascii=False)
        text = "".join("�" if 0xD800 <= ord(char) <= 0xDFFF else char for char in text)
        data = text.encode("utf-8")
        self._stream.write(data + b"\n")
        self._stream.flush()


def field(command: dict[str, Any], name: str) -> str:
    """A string member of a command, empty when absent."""
    value = command.get(name)
    return value if isinstance(value, str) else ""


def string_list(command: dict[str, Any], name: str) -> list[str]:
    """A list-of-strings member of a command, empty when absent."""
    value = command.get(name)
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]


def int_member(obj: dict[str, Any], name: str) -> int:
    """An integer member of a JSON object, zero when absent or not an integer."""
    value = obj.get(name)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return 0


def string_member(obj: dict[str, Any], name: str) -> str:
    """A string member of a JSON object, empty when absent or not a string."""
    value = obj.get(name)
    return value if isinstance(value, str) else ""


def time_from_milliseconds(milliseconds: int) -> datetime:
    """The UTC time for Unix *milliseconds*."""
    return _EPOCH + timedelta(milliseconds=milliseconds)


def milliseconds_of(at: datetime) -> int:
    """The Unix milliseconds of an aware datetime, a naive one read as UTC."""
    if at.tzinfo is None or at.utcoffset() is None:
        at = at.replace(tzinfo=UTC)
    return (at - _EPOCH) // _ONE_MS


def session_report_of(value: dict[str, Any]) -> peers.SessionReport:
    """The SDK session report a line protocol session object gives."""
    return peers.SessionReport(
        pid=int_member(value, "pid"),
        started_at=time_from_milliseconds(int_member(value, "started_at_ms")),
        session_id=string_member(value, "session_id"),
        continued_from=string_member(value, "continued_from"),
    )


def session_value_of(value: dict[str, Any]) -> peers.SessionValue:
    """The SDK session value a line protocol session value object gives."""
    topics: list[peers.Topic] = []
    raw_topics = value.get("topics")
    if isinstance(raw_topics, list):
        for entry in raw_topics:
            if not isinstance(entry, dict):
                continue
            public = entry.get("public")
            topics.append(
                peers.Topic(
                    name=string_member(entry, "name"),
                    public=public if isinstance(public, bool) else False,
                    description=string_member(entry, "description"),
                )
            )
    return peers.SessionValue(
        session_id=string_member(value, "session_id"),
        name=string_member(value, "name"),
        topics=topics,
        updated_at=time_from_milliseconds(int_member(value, "updated_at_ms")),
    )


def session_value_json(value: peers.SessionValue) -> dict[str, Any]:
    """A session value as the line protocol writes it, every member included."""
    return {
        "session_id": value.session_id,
        "name": value.name,
        "topics": [
            {
                "name": topic.name,
                "public": topic.public,
                "description": topic.description,
            }
            for topic in value.topics
        ],
        "updated_at_ms": milliseconds_of(value.updated_at),
    }


def session_value_event(key: str, value: peers.SessionValue) -> dict[str, Any]:
    """The session_value event one agent's callback writes."""
    event: dict[str, Any] = {"event": "session_value", "agent": key}
    event.update(session_value_json(value))
    return event


def forward_socket_path() -> str:
    """The forwarder's socket path: fwd.sock directly in the directory TMPDIR names."""
    return os.path.join(os.environ.get("TMPDIR") or tempfile.gettempdir(), "fwd.sock")


async def close_writer(writer: asyncio.StreamWriter) -> None:
    """Close *writer* and wait for its transport, ignoring a broken peer."""
    writer.close()
    try:
        await writer.wait_closed()
    except (ConnectionError, OSError):
        pass


def timeout_of(command: dict[str, Any]) -> float | None:
    """The command's timeout in seconds, or None for no deadline."""
    value = command.get("timeout_ms")
    if isinstance(value, int) and value > 0:
        return value / 1000.0
    return None


_STATUSES: dict[str, peers.Status] = {
    "unknown": peers.Status.UNKNOWN,
    "idle": peers.Status.IDLE,
    "busy": peers.Status.BUSY,
    "waiting": peers.Status.WAITING,
    "shell": peers.Status.SHELL,
}


def status_of(name: str) -> peers.Status:
    """The status the protocol's lowercase name means, UNSET when unknown."""
    return _STATUSES.get(name, peers.Status.UNSET)


def code_name(code: peers.Code | int) -> str:
    """A Broker error code's name, lowercase, or its decimal number."""
    if isinstance(code, peers.Code):
        return code.name.lower()
    return str(code)


def sentinel_of(err: BaseException | None) -> tuple[str, str]:
    """The protocol's sentinel for an error and, when it has one, its phase."""
    if err is None:
        return "", ""
    if isinstance(err, peers.InvalidNameError):
        return "invalid_name", ""
    if isinstance(err, peers.VersionMismatchError) and err.unavailable is not None:
        return "broker_unavailable", err.unavailable.phase.value
    if isinstance(err, peers.BrokerUnavailableError):
        return "broker_unavailable", err.phase.value
    if isinstance(err, peers.DeliveryUnknownError) and not err.broker_answered:
        # The SDK produced this one itself; only a Broker answer has a code.
        return "", ""
    if isinstance(err, peers.BrokerError):
        return code_name(err.code), ""
    if isinstance(err, TimeoutError):
        return "timeout", ""
    return "", ""


def error_text(err: BaseException | None) -> str:
    """The error as the SDK renders it, empty for no error."""
    return "" if err is None else str(err)


def state_event(key: str, state: peers.State) -> dict[str, Any]:
    """The state event one agent's callback writes."""
    sentinel, unavailable = sentinel_of(state.err)
    return {
        "event": "state",
        "agent": key,
        "phase": state.phase.value,
        "sentinel": sentinel,
        "error": error_text(state.err),
        "unavailable_phase": unavailable,
        "agent_id": state.agent_id,
        "address": state.address,
        "unique_address": state.unique_address,
        "sender_field": state.sender_field,
        "auto_join": state.auto_join,
        "session_scan_interval_ms": round(state.session_scan_interval * 1000),
    }


def rfc3339(at: datetime) -> str:
    """An aware datetime in UTC as RFC 3339, the form the Go driver gives."""
    return at.astimezone(UTC).isoformat().replace("+00:00", "Z")


def transfer_fields(transfer: peers.Transfer) -> dict[str, Any]:
    """One transfer's fields as the line protocol gives them."""
    return {
        "offer_id": transfer.offer_id,
        "peer": transfer.peer,
        "name": transfer.name,
        "sha256": transfer.sha256,
        "size": transfer.size,
        "bytes": transfer.bytes,
        "state": transfer.state.value,
        "reason": transfer.reason,
        "local_path": transfer.local_path,
        "security_warning": transfer.security_warning,
    }


def read_document(path: str) -> dict[str, Any]:
    """The store's JSON document, an empty one when the file is missing."""
    try:
        with open(path, encoding="utf-8") as file:
            data = json.load(file)
    except FileNotFoundError:
        return {"topics": [], "records": []}
    if not isinstance(data, dict):
        return {"topics": [], "records": []}
    return data


def read_topics(path: str) -> list[peers.Topic]:
    """The topics a store document holds."""
    document = read_document(path)
    topics = document.get("topics")
    if not isinstance(topics, list):
        return []
    out: list[peers.Topic] = []
    for entry in topics:
        if not isinstance(entry, dict):
            continue
        name = entry.get("name")
        if not isinstance(name, str) or name == "":
            continue
        out.append(
            peers.Topic(
                name=name,
                public=bool(entry.get("public", False)),
                description=str(entry.get("description", "")),
            )
        )
    return out


def write_document(path: str, document: dict[str, Any]) -> None:
    with open(path, "w", encoding="utf-8") as file:
        json.dump(document, file, ensure_ascii=False)


def record_document(record: peers.Record) -> dict[str, Any]:
    """One record as the store document gives it."""
    return {
        "dir": record.dir.value,
        "at": rfc3339(record.at),
        "id": record.id,
        "peer": record.peer,
        "text": record.text,
        "result": record.result,
        "error": error_text(record.err),
    }


class FileStore:
    """One JSON document at a path, rewritten whole after every call."""

    def __init__(self, path: str) -> None:
        self._path = path

    async def load_topics(self) -> list[peers.Topic]:
        return await asyncio.to_thread(read_topics, self._path)

    async def save_topics(self, topics: list[peers.Topic]) -> None:
        await asyncio.to_thread(self._save_topics, topics)

    def _save_topics(self, topics: list[peers.Topic]) -> None:
        document = read_document(self._path)
        document["topics"] = [
            {
                "name": topic.name,
                "public": topic.public,
                "description": topic.description,
            }
            for topic in topics
        ]
        write_document(self._path, document)

    async def append_record(self, record: peers.Record) -> None:
        await asyncio.to_thread(self._append_record, record)

    def _append_record(self, record: peers.Record) -> None:
        document = read_document(self._path)
        records = document.get("records")
        if not isinstance(records, list):
            records = []
        records.append(record_document(record))
        document["records"] = records
        write_document(self._path, document)


class FailingStore:
    """Loads its topics from a document and fails every other call."""

    def __init__(self, path: str) -> None:
        self._path = path

    async def load_topics(self) -> list[peers.Topic]:
        return await asyncio.to_thread(read_topics, self._path)

    async def save_topics(self, topics: list[peers.Topic]) -> None:
        raise RuntimeError("conformance: the failing store refuses save_topics")

    async def append_record(self, record: peers.Record) -> None:
        raise RuntimeError("conformance: the failing store refuses append_record")


class LoadFailingStore:
    """Fails its topic calls, counts them and writes records to the file store."""

    def __init__(self, path: str) -> None:
        self._path = path
        self._topic_calls = 0

    async def write_initial(self) -> None:
        await asyncio.to_thread(self._write_topic_calls)

    async def load_topics(self) -> list[peers.Topic]:
        self._topic_calls += 1
        await asyncio.to_thread(self._write_topic_calls)
        raise RuntimeError("conformance: the load_failing store refuses load_topics")

    async def save_topics(self, topics: list[peers.Topic]) -> None:
        self._topic_calls += 1
        await asyncio.to_thread(self._write_topic_calls)
        raise RuntimeError("conformance: the load_failing store refuses save_topics")

    async def append_record(self, record: peers.Record) -> None:
        await asyncio.to_thread(self._append_record, record)

    def _write_topic_calls(self) -> None:
        document = read_document(self._path)
        document["topic_calls"] = self._topic_calls
        write_document(self._path, document)

    def _append_record(self, record: peers.Record) -> None:
        document = read_document(self._path)
        records = document.get("records")
        if not isinstance(records, list):
            records = []
        records.append(record_document(record))
        document["records"] = records
        document["topic_calls"] = self._topic_calls
        write_document(self._path, document)


class Driver:
    """One driver process's client and its agents by key."""

    def __init__(self, socket: str | None, forward: str | None = None) -> None:
        self._emit = Emitter(sys.stdout.buffer)
        self._forward_target = forward
        self._forward_socket: str | None = None
        if forward is not None:
            self._forward_socket = forward_socket_path()
            self._client = peers.Client(socket_path=self._forward_socket)
        else:
            self._client = peers.Client(socket_path=socket)
        self._forward_server: asyncio.AbstractServer | None = None
        self._forward_writers: set[asyncio.StreamWriter] = set()
        self._forward_tasks: set[asyncio.Task[Any]] = set()
        self._agents: dict[str, peers.Agent] = {}
        self._sessions: dict[str, dict[str, Any]] = {}
        self._accept_tasks: set[asyncio.Task[None]] = set()

    def agent_key(self, command: dict[str, Any]) -> str:
        key = command.get("agent")
        return key if isinstance(key, str) and key != "" else "a"

    def result(
        self,
        command: dict[str, Any],
        error: BaseException | None,
        fill: dict[str, Any] | None = None,
    ) -> None:
        event: dict[str, Any] = {
            "event": "result",
            "id": field(command, "id"),
            "ok": error is None,
        }
        if error is not None:
            sentinel, unavailable = sentinel_of(error)
            event["sentinel"] = sentinel
            event["unavailable_phase"] = unavailable
            event["error"] = str(error)
        if fill is not None:
            event.update(fill)
        self._emit.write(event)

    def handler(self, key: str, mode: str, handler_ms: int) -> peers.Handler:
        async def handle(message: peers.Message) -> peers.Outcome:
            self._emit.write(
                {
                    "event": "message",
                    "agent": key,
                    "message_id": message.id,
                    "from": message.sender,
                    "text": message.text,
                    "handler": mode,
                }
            )
            if mode == "refuse":
                return peers.Outcome.NOT_ACCEPTED
            if mode == "uncertain":
                return peers.Outcome.UNCERTAIN
            if mode == "raise":
                raise RuntimeError("conformance: the raise handler raises")
            if mode == "slow":
                await asyncio.sleep(handler_ms / 1000.0)
                return peers.Outcome.ACCEPTED
            if mode == "late":
                remaining = message.deadline - asyncio.get_running_loop().time()
                # Answer only after the delivery's time limit, so the SDK
                # reports the message uncertain rather than accepted.
                await asyncio.sleep(max(0.0, remaining) + 0.05)
                return peers.Outcome.ACCEPTED
            return peers.Outcome.ACCEPTED

        return handle

    def file_handler(self, key: str, accept: bool) -> peers.FileHandler:
        def handle(event: peers.FileEvent) -> None:
            self._emit.write(
                {
                    "event": "file",
                    "agent": key,
                    "kind": event.kind.value,
                    **transfer_fields(event.transfer),
                    "notice": event.notice,
                }
            )
            if accept and event.kind is peers.FileEventKind.OFFERED:
                self._start_accept(key, event.transfer.offer_id)

        return handle

    def _start_accept(self, key: str, offer_id: str) -> None:
        task = asyncio.get_running_loop().create_task(self._accept_offer(key, offer_id))
        self._accept_tasks.add(task)
        task.add_done_callback(self._accept_tasks.discard)

    async def _accept_offer(self, key: str, offer_id: str) -> None:
        agent = self._agents.get(key)
        if agent is None:
            print(f"cannot accept offer {offer_id}: no agent {key}", file=sys.stderr)
            return
        try:
            await agent.accept_file(offer_id)
        except Exception as exc:
            print(f"accepting offer {offer_id}: {exc}", file=sys.stderr)

    def agent(self, key: str) -> peers.Agent | None:
        return self._agents.get(key)

    async def _start_forwarder(self) -> bool:
        if self._forward_target is None:
            return True
        socket = self._forward_socket
        assert socket is not None
        if len(os.fsencode(socket)) > _MAX_FORWARD_SOCKET_PATH:
            self._emit.write(
                {
                    "event": "fatal",
                    "error": (
                        f"the forward socket path is longer than "
                        f"{_MAX_FORWARD_SOCKET_PATH} bytes: {socket}"
                    ),
                }
            )
            return False
        try:
            self._forward_server = await asyncio.start_unix_server(
                self._relay, path=socket
            )
        except OSError as exc:
            self._emit.write(
                {"event": "fatal", "error": "starting the forwarder: " + str(exc)}
            )
            return False
        return True

    async def _close_forwarder(self) -> None:
        server = self._forward_server
        self._forward_server = None
        if server is not None:
            server.close()
            await server.wait_closed()
        await self._cut_forward_connections()
        tasks = list(self._forward_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _cut_forward_connections(self) -> None:
        writers = list(self._forward_writers)
        self._forward_writers.clear()
        await asyncio.gather(*(close_writer(writer) for writer in writers))

    async def _relay(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
    ) -> None:
        target = self._forward_target
        if target is None:
            await close_writer(client_writer)
            return
        task = asyncio.current_task()
        if task is not None:
            self._forward_tasks.add(task)
        self._forward_writers.add(client_writer)
        upstream_writer: asyncio.StreamWriter | None = None
        try:
            try:
                upstream_reader, upstream_writer = await asyncio.open_unix_connection(
                    target
                )
            except OSError as exc:
                print(f"forwarding to {target}: {exc}", file=sys.stderr)
                return
            self._forward_writers.add(upstream_writer)
            pumps = [
                asyncio.create_task(self._pump(client_reader, upstream_writer)),
                asyncio.create_task(self._pump(upstream_reader, client_writer)),
            ]
            try:
                await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for pump in pumps:
                    pump.cancel()
                await asyncio.gather(*pumps, return_exceptions=True)
        finally:
            writers: list[asyncio.StreamWriter] = [client_writer]
            if upstream_writer is not None:
                writers.append(upstream_writer)
            for writer in writers:
                self._forward_writers.discard(writer)
            await asyncio.gather(*(close_writer(writer) for writer in writers))
            if task is not None:
                self._forward_tasks.discard(task)

    async def _pump(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    return
                writer.write(data)
                await writer.drain()
        except (ConnectionError, OSError, EOFError):
            return

    async def run(self) -> int:
        if not await self._start_forwarder():
            await self._client.close()
            return 2
        try:
            while True:
                line = await asyncio.to_thread(sys.stdin.buffer.readline)
                if not line:
                    break
                try:
                    command = json.loads(line.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    self._emit.write(
                        {"event": "fatal", "error": "decoding a command: " + str(exc)}
                    )
                    await self._client.close()
                    return 2
                if not isinstance(command, dict):
                    self._emit.write(
                        {
                            "event": "fatal",
                            "error": "decoding a command: not one JSON object",
                        }
                    )
                    await self._client.close()
                    return 2
                if not await self.handle(command):
                    await self._client.close()
                    return 0
            await self._client.close()
            return 0
        finally:
            await self._close_forwarder()

    async def handle(self, command: dict[str, Any]) -> bool:
        name = field(command, "cmd")
        key = self.agent_key(command)
        if name == "exit":
            self.result(command, None)
            return False
        if name == "register":
            await self.register(command, key)
        elif name == "wait_registered":
            await self.wait_registered(command, key)
        elif name == "state":
            self.state(command, key)
        elif name == "send":
            await self.send(command, key)
        elif name == "send_topic":
            await self.send_topic(command, key)
        elif name == "join":
            await self.join(command, key)
        elif name == "join_if":
            await self.join_if(command, key)
        elif name == "leave":
            await self.leave(command, key)
        elif name == "leave_joined":
            await self.leave_joined(command, key)
        elif name == "list_agents":
            await self.list_agents(command, key)
        elif name == "list_topics":
            await self.list_topics(command, key)
        elif name == "set_status":
            self.set_status(command, key)
        elif name == "rename":
            self.rename(command, key)
        elif name == "report_session":
            self.report_session(command, key)
        elif name == "session_memory":
            self.session_memory(command, key)
        elif name == "cut_stream":
            await self.cut_stream(command, key)
        elif name == "close":
            await self.close_agent(command, key)
        elif name == "client_close":
            await self.client_close(command)
        elif name == "check_name":
            self.check_name(command)
        elif name == "send_file":
            await self.send_file(command, key)
        elif name == "accept_file":
            await self.accept_file(command, key)
        elif name == "decline_file":
            await self.decline_file(command, key)
        elif name == "cancel_transfer":
            await self.cancel_transfer(command, key)
        elif name == "transfers":
            self.transfers(command, key)
        elif name == "raw_transfer":
            self.result(
                command, ValueError("raw_transfer is accepted by the Go driver only")
            )
        else:
            self.result(command, ValueError(f'unknown command "{name}"'))
        return True

    async def register(self, command: dict[str, Any], key: str) -> None:
        mode = field(command, "handler") or "accept"
        handler_ms = command.get("handler_ms")
        store_kind = field(command, "store")
        store: peers.Store | None
        load_failing: LoadFailingStore | None = None
        if store_kind == "":
            store = None
        elif store_kind == "file":
            store = FileStore(field(command, "store_path"))
        elif store_kind == "failing":
            store = FailingStore(field(command, "store_path"))
        elif store_kind == "load_failing":
            load_failing = LoadFailingStore(field(command, "store_path"))
            store = load_failing
        else:
            self.result(command, ValueError(f'unknown store "{store_kind}"'))
            return
        file_handler_mode = field(command, "file_handler")
        if file_handler_mode not in ("", "none", "record", "accept"):
            self.result(
                command, ValueError(f'unknown file handler "{file_handler_mode}"')
            )
            return
        if load_failing is not None:
            try:
                await load_failing.write_initial()
            except OSError as exc:
                self.result(command, exc)
                return
        raw_memory = command.get("session_memory")
        session_memory: peers.SessionValue | None = None
        if isinstance(raw_memory, dict):
            try:
                session_memory = session_value_of(raw_memory)
            except BaseException as exc:
                self.result(command, exc)
                return
        raw_session = command.get("session")
        previous_session = self._sessions.get(key)
        if isinstance(raw_session, dict):
            self._sessions[key] = dict(raw_session)
            session_bound = True
        else:
            self._sessions.pop(key, None)
            session_bound = False

        def session_report() -> peers.SessionReport:
            latest = self._sessions.get(key)
            return session_report_of(latest if latest is not None else {})

        session = session_report if session_bound else None
        file_handler = (
            self.file_handler(key, file_handler_mode == "accept")
            if file_handler_mode in ("record", "accept")
            else None
        )
        topics = [peers.Topic(name=name) for name in string_list(command, "topics")]
        try:
            agent = await self._client.register(
                name=field(command, "name"),
                stable_id=field(command, "stable_id"),
                handler=self.handler(
                    key, mode, handler_ms if isinstance(handler_ms, int) else 0
                ),
                status=status_of(field(command, "status")),
                topics=topics,
                store=store,
                file_handler=file_handler,
                on_state=lambda state: self._emit.write(state_event(key, state)),
                on_registered=lambda _agent, first, auto_join: self._emit.write(
                    {
                        "event": "registered",
                        "agent": key,
                        "first": first,
                        "auto_join": auto_join,
                    }
                ),
                on_membership=lambda items: self._emit.write(
                    {
                        "event": "membership",
                        "agent": key,
                        "topics": [topic.name for topic in items],
                    }
                ),
                on_dropped=lambda topic, err: self._emit.write(
                    {
                        "event": "dropped",
                        "agent": key,
                        "topic": topic,
                        "sentinel": sentinel_of(err)[0],
                        "error": error_text(err),
                    }
                ),
                session=session,
                session_memory=session_memory,
                on_session_value=lambda value: self._emit.write(
                    session_value_event(key, value)
                ),
            )
        except BaseException as exc:
            if previous_session is None:
                self._sessions.pop(key, None)
            else:
                self._sessions[key] = previous_session
            self.result(command, exc)
            return
        old = self._agents.get(key)
        if old is not None:
            await old.close()
        self._agents[key] = agent
        self.result(command, None)

    async def wait_registered(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            await agent.wait_registered(timeout=timeout_of(command))
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None)

    def state(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        state = agent.state
        sentinel, unavailable = sentinel_of(state.err)
        self.result(
            command,
            None,
            {
                "agent": key,
                "phase": state.phase.value,
                "sentinel": sentinel,
                "error": error_text(state.err),
                "unavailable_phase": unavailable,
                "agent_id": state.agent_id,
                "address": state.address,
                "unique_address": state.unique_address,
                "sender_field": state.sender_field,
                "auto_join": state.auto_join,
                "session_scan_interval_ms": round(state.session_scan_interval * 1000),
            },
        )

    async def send(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            await agent.send(
                field(command, "to"),
                field(command, "text"),
                timeout=timeout_of(command),
            )
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None)

    async def send_topic(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            results = await agent.send_topic(
                field(command, "topic"),
                field(command, "text"),
                timeout=timeout_of(command),
            )
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(
            command,
            None,
            {
                "results": [
                    {
                        "to": result.to,
                        "ok": result.err is None,
                        "sentinel": sentinel_of(result.err)[0],
                        "error": error_text(result.err),
                    }
                    for result in results
                ]
            },
        )

    async def join(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            joined = await agent.join(topic_of(command), timeout=timeout_of(command))
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None, {"joined": joined})

    async def join_if(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            joined = await agent.join_if(
                topic_of(command), lambda: field(command, "cond") != "false"
            )
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None, {"done": joined})

    async def leave(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            joined = await agent.leave(
                field(command, "topic"), timeout=timeout_of(command)
            )
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None, {"joined": joined})

    async def leave_joined(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            joined = await agent.leave_joined(
                string_list(command, "topics"), timeout=timeout_of(command)
            )
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None, {"joined": joined})

    async def list_agents(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            listing = await agent.list_agents(
                topic=field(command, "topic"),
                broker=field(command, "broker"),
                name=field(command, "filter_name"),
                timeout=timeout_of(command),
            )
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(
            command,
            None,
            {
                "self": listing.self_address,
                "self_unique": listing.self_unique,
                "self_sender": listing.self_sender,
                "agents": [
                    {
                        "address": info.address,
                        "unique_address": info.unique_address,
                        "previous_name": info.previous_name,
                        "account": info.account,
                        "shared_topics": info.shared_topics,
                        "status": info.status.value,
                    }
                    for info in listing.agents
                ],
            },
        )

    async def list_topics(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            listing = await agent.list_topics(timeout=timeout_of(command))
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(
            command,
            None,
            {
                "joined": listing.joined,
                "public": [
                    {
                        "name": info.name,
                        "description": info.description,
                        "publisher_fingerprint": info.publisher_fingerprint,
                        "publisher_alias": info.publisher_alias,
                        "declarers": info.declarers,
                    }
                    for info in listing.public
                ],
            },
        )

    def set_status(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        agent.set_status(status_of(field(command, "status")))
        self.result(command, None)

    def rename(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            agent.rename(field(command, "name"))
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None)

    def report_session(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        raw = command.get("session")
        value: dict[str, Any] = raw if isinstance(raw, dict) else {}
        try:
            agent.report_session(session_report_of(value))
        except BaseException as exc:
            self.result(command, exc)
            return
        if key in self._sessions:
            self._sessions[key] = dict(value)
        self.result(command, None)

    def session_memory(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        memory = agent.session_memory
        self.result(
            command,
            None,
            {"memory": session_value_json(memory) if memory is not None else None},
        )

    async def cut_stream(self, command: dict[str, Any], key: str) -> None:
        if self._forward_target is None:
            self.result(
                command,
                ValueError(
                    "cut_stream is accepted only by a driver started with --forward"
                ),
            )
            return
        if self.agent(key) is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        raw = command.get("session")
        if isinstance(raw, dict) and key in self._sessions:
            self._sessions[key] = dict(raw)
        await self._cut_forward_connections()
        self.result(command, None)

    async def close_agent(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            await agent.close()
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None)

    async def client_close(self, command: dict[str, Any]) -> None:
        try:
            await self._client.close()
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None)

    def check_name(self, command: dict[str, Any]) -> None:
        try:
            peers.check_name(field(command, "name"))
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None)

    async def send_file(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            offer = await agent.send_file(
                field(command, "to"),
                field(command, "path"),
                note=field(command, "note"),
                timeout=timeout_of(command),
            )
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(
            command,
            None,
            {
                "offer_id": offer.offer_id,
                "delivery": offer.delivery,
                "size": offer.size,
                "state": offer.state.value,
            },
        )

    async def accept_file(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            directory = await agent.accept_file(
                field(command, "offer_id"), timeout=timeout_of(command)
            )
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None, {"directory": directory})

    async def decline_file(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            await agent.decline_file(
                field(command, "offer_id"),
                note=field(command, "note"),
                timeout=timeout_of(command),
            )
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None)

    async def cancel_transfer(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        try:
            await agent.cancel_transfer(
                field(command, "offer_id"), timeout=timeout_of(command)
            )
        except BaseException as exc:
            self.result(command, exc)
            return
        self.result(command, None)

    def transfers(self, command: dict[str, Any], key: str) -> None:
        agent = self.agent(key)
        if agent is None:
            self.result(command, ValueError(f'no agent "{key}"'))
            return
        listing = agent.transfers()
        self.result(
            command,
            None,
            {
                "incoming": [transfer_fields(t) for t in listing.incoming],
                "outgoing": [transfer_fields(t) for t in listing.outgoing],
            },
        )


def topic_of(command: dict[str, Any]) -> peers.Topic:
    public = command.get("public")
    return peers.Topic(
        name=field(command, "topic"),
        public=public if isinstance(public, bool) else False,
        description=field(command, "description"),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="driver.py")
    parser.add_argument("--socket", default=None)
    parser.add_argument("--forward", default=None)
    args = parser.parse_args(argv)
    socket: str | None = args.socket
    forward: str | None = args.forward
    if socket is not None and forward is not None:
        Emitter(sys.stdout.buffer).write(
            {"event": "fatal", "error": "--socket and --forward cannot be combined"}
        )
        return 2
    return asyncio.run(Driver(socket, forward).run())


if __name__ == "__main__":
    sys.exit(main())
