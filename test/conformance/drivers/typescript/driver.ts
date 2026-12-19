/**
 * The conformance suite's TypeScript driver: one JSON command per line on
 * standard input and one JSON event per line on standard output, built on the
 * `@wangzw85/peers` SDK as an ordinary program uses it.
 */

import {
  BrokerError,
  BrokerUnavailableError,
  Client,
  Code,
  DeliveryUnknownError,
  InvalidNameError,
  VersionMismatchError,
  checkName,
} from "@wangzw85/peers";
import type {
  Agent,
  AgentFilter,
  AgentOptions,
  CallOptions,
  ClientOptions,
  Handler,
  Record as StoredRecord,
  SendResult,
  SessionReport,
  SessionValue,
  State,
  Status,
  Store,
  Topic,
  Transfer,
} from "@wangzw85/peers";
import { readFileSync, writeFileSync } from "node:fs";
import { createConnection, createServer, type Server, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";

type Command = Record<string, unknown>;

type WireEvent = Record<string, unknown>;

const MAX_FORWARD_SOCKET_PATH = 103;

const STATUSES: Record<string, Status> = {
  unknown: "unknown",
  idle: "idle",
  busy: "busy",
  waiting: "waiting",
  shell: "shell",
};

function field(command: Command, name: string): string {
  const value = command[name];
  return typeof value === "string" ? value : "";
}

function stringList(command: Command, name: string): string[] {
  const value = command[name];
  if (!Array.isArray(value)) {
    return [];
  }
  return value.filter((item): item is string => typeof item === "string");
}

function integerField(command: Command, name: string): number | undefined {
  const value = command[name];
  return typeof value === "number" && Number.isInteger(value) ? value : undefined;
}

function timeoutOf(command: Command): number | undefined {
  const value = integerField(command, "timeout_ms");
  return value !== undefined && value > 0 ? value : undefined;
}

function callOptions(command: Command): CallOptions {
  const timeoutMs = timeoutOf(command);
  if (timeoutMs === undefined) {
    return {};
  }
  return { timeoutMs, signal: AbortSignal.timeout(timeoutMs) };
}

function agentKey(command: Command): string {
  const key = command["agent"];
  return typeof key === "string" && key !== "" ? key : "a";
}

function topicOf(command: Command): Topic {
  return {
    name: field(command, "topic"),
    public: command["public"] === true,
    description: field(command, "description"),
  };
}

function statusFromName(name: string): Status {
  return STATUSES[name] ?? "unset";
}

function wireTransfer(transfer: Transfer): WireEvent {
  return {
    offer_id: transfer.offerId,
    peer: transfer.peer,
    name: transfer.name,
    sha256: transfer.sha256,
    size: transfer.size,
    bytes: transfer.bytes,
    state: transfer.state,
    reason: transfer.reason,
    local_path: transfer.localPath,
    security_warning: transfer.securityWarning,
  };
}

function errorText(err: unknown): string {
  if (err === undefined || err === null) {
    return "";
  }
  if (typeof err === "object") {
    const message = (err as { message?: unknown }).message;
    if (typeof message === "string") {
      return message;
    }
  }
  return String(err);
}

function namedTimeout(value: unknown): boolean {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as { name?: unknown }).name === "TimeoutError"
  );
}

function timedOut(err: unknown): boolean {
  if (namedTimeout(err)) {
    return true;
  }
  if (typeof err === "object" && err !== null) {
    return namedTimeout((err as { cause?: unknown }).cause);
  }
  return false;
}

function sentinelOf(err: unknown): [string, string] {
  if (err === undefined || err === null) {
    return ["", ""];
  }
  if (err instanceof InvalidNameError) {
    return ["invalid_name", ""];
  }
  if (err instanceof VersionMismatchError && err.unavailable !== undefined) {
    return ["broker_unavailable", err.unavailable.phase];
  }
  if (err instanceof BrokerUnavailableError) {
    return ["broker_unavailable", err.phase];
  }
  if (err instanceof DeliveryUnknownError && !err.brokerAnswered) {
    return ["", ""];
  }
  if (err instanceof BrokerError) {
    return [codeName(err.code), ""];
  }
  if (timedOut(err)) {
    return ["timeout", ""];
  }
  return ["", ""];
}

function codeName(code: number): string {
  for (const [name, value] of Object.entries(Code)) {
    if (value === code) {
      return name.replace(/([a-z0-9])([A-Z])/g, "$1_$2").toLowerCase();
    }
  }
  return String(code);
}

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, milliseconds);
  });
}

function emitEvent(event: WireEvent): void {
  process.stdout.write(JSON.stringify(event) + "\n");
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function numberField(object: Record<string, unknown>, name: string): number {
  const value = object[name];
  return typeof value === "number" ? value : 0;
}

function optionalPresent(command: Command, name: string): boolean {
  const value = command[name];
  return value !== undefined && value !== null;
}

function sessionReportOf(value: unknown): SessionReport {
  const object = isObject(value) ? value : {};
  return {
    pid: numberField(object, "pid"),
    startedAt: new Date(numberField(object, "started_at_ms")),
    sessionId: field(object, "session_id"),
    continuedFrom: field(object, "continued_from"),
  };
}

function cloneSessionReport(report: SessionReport): SessionReport {
  return {
    pid: report.pid,
    startedAt: new Date(report.startedAt.getTime()),
    sessionId: report.sessionId,
    continuedFrom: report.continuedFrom ?? "",
  };
}

function sessionTopicOf(value: unknown): Topic {
  const object = isObject(value) ? value : {};
  return {
    name: field(object, "name"),
    public: object["public"] === true,
    description: field(object, "description"),
  };
}

function sessionTopicsOf(value: unknown): Topic[] {
  if (!Array.isArray(value)) {
    return [];
  }
  return value.map((entry) => sessionTopicOf(entry));
}

function sessionValueOf(value: unknown): SessionValue {
  const object = isObject(value) ? value : {};
  return {
    sessionId: field(object, "session_id"),
    name: field(object, "name"),
    topics: sessionTopicsOf(object["topics"]),
    updatedAt: new Date(numberField(object, "updated_at_ms")),
  };
}

function wireSessionTopics(topics: Topic[]): Record<string, unknown>[] {
  return topics.map((topic) => ({
    name: topic.name,
    public: topic.public === true,
    description: topic.description ?? "",
  }));
}

function millisecondsOf(date: Date): number {
  const milliseconds = date.getTime();
  return Number.isFinite(milliseconds) ? Math.trunc(milliseconds) : 0;
}

function wireSessionValue(value: SessionValue): WireEvent {
  return {
    session_id: value.sessionId,
    name: value.name,
    topics: wireSessionTopics(value.topics),
    updated_at_ms: millisecondsOf(value.updatedAt),
  };
}

function sessionScanIntervalMs(value: number): number {
  return Number.isFinite(value) ? Math.trunc(value) : 0;
}

class ForwardConnection {
  readonly client: Socket;
  readonly upstream: Socket;
  onClose: (() => void) | undefined;

  constructor(client: Socket, upstream: Socket) {
    this.client = client;
    this.upstream = upstream;
    const finish = () => {
      client.destroy();
      upstream.destroy();
      this.onClose?.();
    };
    client.on("error", finish);
    upstream.on("error", finish);
    client.on("close", finish);
    upstream.on("close", finish);
    client.pipe(upstream);
    upstream.pipe(client);
  }

  cut(): void {
    this.client.destroy();
    this.upstream.destroy();
  }
}

class Forwarder {
  readonly #server: Server;
  readonly #target: string;
  readonly #connections = new Set<ForwardConnection>();

  private constructor(server: Server, target: string) {
    this.#server = server;
    this.#target = target;
    server.on("connection", (client) => this.#join(client));
  }

  static listen(socketPath: string, target: string): Promise<Forwarder> {
    return new Promise((resolve, reject) => {
      const server = createServer();
      const forwarder = new Forwarder(server, target);
      const onListenError = (err: Error) => {
        reject(err);
      };
      server.once("error", onListenError);
      server.listen(socketPath, () => {
        server.off("error", onListenError);
        server.on("error", (err) => {
          console.error(`conformance driver forwarder: ${errorText(err)}`);
        });
        resolve(forwarder);
      });
    });
  }

  #join(client: Socket): void {
    const upstream = createConnection({ path: this.#target });
    const connection = new ForwardConnection(client, upstream);
    connection.onClose = () => {
      this.#connections.delete(connection);
    };
    this.#connections.add(connection);
  }

  cut(): void {
    for (const connection of [...this.#connections]) {
      connection.cut();
    }
  }

  async close(): Promise<void> {
    this.cut();
    await new Promise<void>((resolve) => {
      this.#server.close(() => resolve());
    });
  }
}

function forwardSocketPath(): string {
  const directory = process.env["TMPDIR"];
  const base = directory !== undefined && directory !== "" ? directory : tmpdir();
  return join(base, "fwd.sock");
}

function whenAborted(signal: AbortSignal): Promise<void> {
  if (signal.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    signal.addEventListener("abort", () => resolve(), { once: true });
  });
}

interface StoreTopic {
  name: string;
  public: boolean;
  description: string;
}

interface StoreRecord {
  dir: string;
  at: string;
  id: string;
  peer: string;
  text: string;
  result: string;
  error: string;
}

interface StoreDocument {
  topics: StoreTopic[];
  records: StoreRecord[];
  topic_calls?: number;
}

function isMissing(err: unknown): boolean {
  return (
    typeof err === "object" &&
    err !== null &&
    (err as { code?: unknown }).code === "ENOENT"
  );
}

function readTopics(document: StoreDocument): Topic[] {
  return document.topics.map((topic) => ({
    name: topic.name,
    public: topic.public,
    description: topic.description,
  }));
}

function readDocument(path: string): StoreDocument {
  let text: string;
  try {
    text = readFileSync(path, "utf8");
  } catch (err) {
    if (isMissing(err)) {
      return { topics: [], records: [] };
    }
    throw err;
  }
  const parsed: unknown = JSON.parse(text);
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return { topics: [], records: [] };
  }
  const document = parsed as { topics?: unknown; records?: unknown; topic_calls?: unknown };
  const result: StoreDocument = {
    topics: readStoredTopics(document.topics),
    records: readStoredRecords(document.records),
  };
  if (typeof document.topic_calls === "number") {
    result.topic_calls = document.topic_calls;
  }
  return result;
}

function readStoredTopics(value: unknown): StoreTopic[] {
  if (!Array.isArray(value)) {
    return [];
  }
  const topics: StoreTopic[] = [];
  for (const entry of value) {
    if (typeof entry !== "object" || entry === null) {
      continue;
    }
    const topic = entry as { name?: unknown; public?: unknown; description?: unknown };
    if (typeof topic.name !== "string" || topic.name === "") {
      continue;
    }
    topics.push({
      name: topic.name,
      public: topic.public === true,
      description: typeof topic.description === "string" ? topic.description : "",
    });
  }
  return topics;
}

function readStoredRecords(value: unknown): StoreRecord[] {
  if (!Array.isArray(value)) {
    return [];
  }
  return value.filter(
    (entry): entry is StoreRecord => typeof entry === "object" && entry !== null,
  );
}

function writeDocument(path: string, document: StoreDocument): void {
  writeFileSync(path, JSON.stringify(document), { encoding: "utf8", mode: 0o600 });
}

class FileStore implements Store {
  readonly #path: string;

  constructor(path: string) {
    this.#path = path;
  }

  async loadTopics(): Promise<Topic[]> {
    return readTopics(readDocument(this.#path));
  }

  async saveTopics(topics: Topic[]): Promise<void> {
    const document = readDocument(this.#path);
    document.topics = topics.map((topic) => ({
      name: topic.name,
      public: topic.public === true,
      description: topic.description ?? "",
    }));
    writeDocument(this.#path, document);
  }

  async appendRecord(record: StoredRecord): Promise<void> {
    const document = readDocument(this.#path);
    document.records.push({
      dir: record.dir,
      at: record.at.toISOString(),
      id: record.id,
      peer: record.peer,
      text: record.text,
      result: record.result,
      error: errorText(record.err),
    });
    writeDocument(this.#path, document);
  }
}

class FailingStore implements Store {
  readonly #path: string;

  constructor(path: string) {
    this.#path = path;
  }

  async loadTopics(): Promise<Topic[]> {
    return readTopics(readDocument(this.#path));
  }

  async saveTopics(_topics: Topic[]): Promise<void> {
    throw new Error("conformance: the failing store refuses saveTopics");
  }

  async appendRecord(_record: StoredRecord): Promise<void> {
    throw new Error("conformance: the failing store refuses appendRecord");
  }
}

class LoadFailingStore implements Store {
  readonly #path: string;
  #topicCalls = 0;

  constructor(path: string) {
    this.#path = path;
  }

  /** Writes the store document with its count once, when the driver registers the agent. */
  writeRegistration(): void {
    this.#writeCount();
  }

  async loadTopics(): Promise<Topic[]> {
    this.#topicCalls += 1;
    this.#writeCount();
    throw new Error("conformance: the load_failing store refuses loadTopics");
  }

  async saveTopics(_topics: Topic[]): Promise<void> {
    this.#topicCalls += 1;
    this.#writeCount();
    throw new Error("conformance: the load_failing store refuses saveTopics");
  }

  async appendRecord(record: StoredRecord): Promise<void> {
    const document = readDocument(this.#path);
    document.records.push({
      dir: record.dir,
      at: record.at.toISOString(),
      id: record.id,
      peer: record.peer,
      text: record.text,
      result: record.result,
      error: errorText(record.err),
    });
    document.topic_calls = this.#topicCalls;
    writeDocument(this.#path, document);
  }

  #writeCount(): void {
    const document = readDocument(this.#path);
    document.topic_calls = this.#topicCalls;
    writeDocument(this.#path, document);
  }
}

class Driver {
  readonly #client: Client;
  readonly #agents = new Map<string, Agent>();
  readonly #sessions = new Map<string, SessionReport>();
  readonly #forwarder: Forwarder | undefined;
  #exitCode = 0;

  constructor(socket: string | undefined, forwarder?: Forwarder) {
    const options: ClientOptions = {};
    if (socket !== undefined && socket !== "") {
      options.socketPath = socket;
    }
    this.#client = new Client(options);
    this.#forwarder = forwarder;
  }

  async run(): Promise<number> {
    const lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
    try {
      for await (const line of lines) {
        if (!(await this.handleLine(line))) {
          break;
        }
      }
    } finally {
      lines.close();
      await this.closeClient();
      if (this.#forwarder !== undefined) {
        await this.#forwarder.close();
      }
    }
    return this.#exitCode;
  }

  emit(event: WireEvent): void {
    emitEvent(event);
  }

  async closeClient(): Promise<void> {
    try {
      await this.#client.close();
    } catch {
      // A failed close must not change the driver's exit code.
    }
  }

  async handleLine(line: string): Promise<boolean> {
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch (err) {
      this.fatal("decoding a command: " + errorText(err));
      return false;
    }
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
      this.fatal("decoding a command: not one JSON object");
      return false;
    }
    return this.handle(parsed as Command);
  }

  fatal(message: string): void {
    this.emit({ event: "fatal", error: message });
    this.#exitCode = 2;
  }

  succeed(command: Command, fill: WireEvent = {}): void {
    this.emit({ event: "result", id: field(command, "id"), ok: true, ...fill });
  }

  fail(command: Command, err: unknown): void {
    const [sentinel, unavailablePhase] = sentinelOf(err);
    this.emit({
      event: "result",
      id: field(command, "id"),
      ok: false,
      sentinel,
      unavailable_phase: unavailablePhase,
      error: errorText(err),
    });
  }

  stateEvent(key: string, state: State): WireEvent {
    const [sentinel, unavailablePhase] = sentinelOf(state.err);
    return {
      event: "state",
      agent: key,
      phase: state.phase,
      sentinel,
      error: errorText(state.err),
      unavailable_phase: unavailablePhase,
      agent_id: state.agentId,
      address: state.address,
      unique_address: state.uniqueAddress,
      sender_field: state.senderField,
      auto_join: state.autoJoin,
      session_scan_interval_ms: sessionScanIntervalMs(state.sessionScanInterval),
    };
  }

  async handle(command: Command): Promise<boolean> {
    const name = field(command, "cmd");
    const key = agentKey(command);
    switch (name) {
      case "exit":
        this.succeed(command);
        return false;
      case "register":
        await this.register(command, key);
        break;
      case "wait_registered":
        await this.waitRegistered(command, key);
        break;
      case "state":
        this.state(command, key);
        break;
      case "send":
        await this.send(command, key);
        break;
      case "send_topic":
        await this.sendTopic(command, key);
        break;
      case "join":
        await this.join(command, key);
        break;
      case "join_if":
        await this.joinIf(command, key);
        break;
      case "leave":
        await this.leave(command, key);
        break;
      case "leave_joined":
        await this.leaveJoined(command, key);
        break;
      case "list_agents":
        await this.listAgents(command, key);
        break;
      case "list_topics":
        await this.listTopics(command, key);
        break;
      case "set_status":
        this.setStatus(command, key);
        break;
      case "rename":
        this.rename(command, key);
        break;
      case "report_session":
        this.reportSession(command, key);
        break;
      case "session_memory":
        this.sessionMemory(command, key);
        break;
      case "cut_stream":
        this.cutStream(command, key);
        break;
      case "close":
        await this.closeAgent(command, key);
        break;
      case "client_close":
        await this.clientClose(command);
        break;
      case "check_name":
        this.checkName(command);
        break;
      case "send_file":
        await this.sendFile(command, key);
        break;
      case "accept_file":
        await this.acceptFile(command, key);
        break;
      case "decline_file":
        await this.declineFile(command, key);
        break;
      case "cancel_transfer":
        await this.cancelTransfer(command, key);
        break;
      case "transfers":
        this.transfers(command, key);
        break;
      case "raw_transfer":
        this.fail(command, new Error("raw_transfer is accepted by the Go driver only"));
        break;
      default:
        this.fail(command, new Error(`unknown command "${name}"`));
        break;
    }
    return true;
  }

  agent(key: string): Agent | undefined {
    return this.#agents.get(key);
  }

  missingAgent(command: Command, key: string): void {
    this.fail(command, new Error(`no agent "${key}"`));
  }

  handler(key: string, mode: string, handlerMs: number): Handler {
    return async (message, signal) => {
      this.emit({
        event: "message",
        agent: key,
        message_id: message.id,
        from: message.from,
        text: message.text,
        handler: mode,
      });
      switch (mode) {
        case "refuse":
          return "not_accepted";
        case "uncertain":
          return "uncertain";
        case "slow":
          await sleep(handlerMs);
          return "accepted";
        case "late":
          await whenAborted(signal);
          return "accepted";
        case "raise":
          throw new Error("conformance: the raise handler raises");
        default:
          return "accepted";
      }
    };
  }

  async register(command: Command, key: string): Promise<void> {
    const mode = field(command, "handler") || "accept";
    const handlerMs = integerField(command, "handler_ms") ?? 0;
    const storeKind = field(command, "store");
    let store: Store | undefined;
    let loadFailing: LoadFailingStore | undefined;
    if (storeKind === "") {
      store = undefined;
    } else if (storeKind === "file") {
      store = new FileStore(field(command, "store_path"));
    } else if (storeKind === "failing") {
      store = new FailingStore(field(command, "store_path"));
    } else if (storeKind === "load_failing") {
      loadFailing = new LoadFailingStore(field(command, "store_path"));
      store = loadFailing;
    } else {
      this.fail(command, new Error(`unknown store "${storeKind}"`));
      return;
    }
    const fileHandlerMode = field(command, "file_handler");
    if (
      fileHandlerMode !== "" &&
      fileHandlerMode !== "none" &&
      fileHandlerMode !== "record" &&
      fileHandlerMode !== "accept"
    ) {
      this.fail(command, new Error(`unknown file handler "${fileHandlerMode}"`));
      return;
    }

    const hasSession = optionalPresent(command, "session");
    const previousSession = this.#sessions.get(key);
    if (hasSession) {
      this.#sessions.set(key, sessionReportOf(command["session"]));
    } else {
      this.#sessions.delete(key);
    }

    const options: AgentOptions = {
      name: field(command, "name"),
      stableId: field(command, "stable_id"),
      status: statusFromName(field(command, "status")),
      topics: stringList(command, "topics").map((name) => ({ name })),
      onState: (state) => this.emit(this.stateEvent(key, state)),
      onRegistered: (_agent, first, autoJoin) =>
        this.emit({ event: "registered", agent: key, first, auto_join: autoJoin }),
      onMembership: (topics) =>
        this.emit({ event: "membership", agent: key, topics: topics.map((topic) => topic.name) }),
      onDropped: (topic, err) =>
        this.emit({
          event: "dropped",
          agent: key,
          topic,
          sentinel: sentinelOf(err)[0],
          error: errorText(err),
        }),
    };
    if (hasSession) {
      options.session = () => {
        const latest = this.#sessions.get(key);
        if (latest === undefined) {
          throw new Error("conformance: the driver holds no session report");
        }
        return cloneSessionReport(latest);
      };
    }
    if (optionalPresent(command, "session_memory")) {
      options.sessionMemory = sessionValueOf(command["session_memory"]);
    }
    options.onSessionValue = (value) =>
      this.emit({
        event: "session_value",
        agent: key,
        ...wireSessionValue(value),
      });
    if (store !== undefined) {
      options.store = store;
    }
    if (fileHandlerMode === "record" || fileHandlerMode === "accept") {
      options.fileHandler = (event) => {
        this.emit({
          event: "file",
          agent: key,
          kind: event.kind,
          ...wireTransfer(event.transfer),
          notice: event.notice,
        });
        if (fileHandlerMode === "accept" && event.kind === "offered") {
          const agent = this.agent(key);
          if (agent !== undefined) {
            void agent.acceptFile(event.transfer.offerId).catch((err) => {
              console.error(`accepting offer ${event.transfer.offerId}: ${errorText(err)}`);
            });
          }
        }
      };
    }

    const handler = this.handler(key, mode, handlerMs);
    let agent: Agent;
    try {
      if (loadFailing !== undefined) {
        loadFailing.writeRegistration();
      }
      agent = await this.#client.register(options, handler);
    } catch (err) {
      if (previousSession === undefined) {
        this.#sessions.delete(key);
      } else {
        this.#sessions.set(key, previousSession);
      }
      this.fail(command, err);
      return;
    }
    const old = this.#agents.get(key);
    if (old !== undefined) {
      await old.close();
    }
    this.#agents.set(key, agent);
    this.succeed(command);
  }

  reportSession(command: Command, key: string): void {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    const report = sessionReportOf(command["session"]);
    try {
      agent.reportSession(report);
    } catch (err) {
      this.fail(command, err);
      return;
    }
    this.#sessions.set(key, report);
    this.succeed(command);
  }

  sessionMemory(command: Command, key: string): void {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    const memory = agent.sessionMemory;
    this.succeed(command, {
      memory: memory === undefined ? null : wireSessionValue(memory),
    });
  }

  cutStream(command: Command, key: string): void {
    if (this.#forwarder === undefined) {
      this.fail(
        command,
        new Error("cut_stream requires the driver to be started with --forward"),
      );
      return;
    }
    if (this.agent(key) === undefined) {
      this.missingAgent(command, key);
      return;
    }
    if (optionalPresent(command, "session")) {
      this.#sessions.set(key, sessionReportOf(command["session"]));
    }
    this.#forwarder.cut();
    this.succeed(command);
  }

  async waitRegistered(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      await agent.waitRegistered(callOptions(command));
    } catch (err) {
      this.fail(command, err);
      return;
    }
    this.succeed(command);
  }

  state(command: Command, key: string): void {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    const state = agent.state;
    const [sentinel, unavailablePhase] = sentinelOf(state.err);
    this.succeed(command, {
      agent: key,
      phase: state.phase,
      sentinel,
      error: errorText(state.err),
      unavailable_phase: unavailablePhase,
      agent_id: state.agentId,
      address: state.address,
      unique_address: state.uniqueAddress,
      sender_field: state.senderField,
      auto_join: state.autoJoin,
      session_scan_interval_ms: sessionScanIntervalMs(state.sessionScanInterval),
    });
  }

  async send(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      await agent.send(field(command, "to"), field(command, "text"), callOptions(command));
    } catch (err) {
      this.fail(command, err);
      return;
    }
    this.succeed(command);
  }

  async sendTopic(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    let results: SendResult[];
    try {
      results = await agent.sendTopic(
        field(command, "topic"),
        field(command, "text"),
        callOptions(command),
      );
    } catch (err) {
      this.fail(command, err);
      return;
    }
    this.succeed(command, {
      results: results.map((result) => ({
        to: result.to,
        ok: result.err === undefined,
        sentinel: sentinelOf(result.err)[0],
        error: errorText(result.err),
      })),
    });
  }

  async join(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      const joined = await agent.join(topicOf(command), callOptions(command));
      this.succeed(command, { joined });
    } catch (err) {
      this.fail(command, err);
    }
  }

  async joinIf(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      const done = await agent.joinIf(topicOf(command), () => field(command, "cond") !== "false");
      this.succeed(command, { done });
    } catch (err) {
      this.fail(command, err);
    }
  }

  async leave(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      const joined = await agent.leave(field(command, "topic"), callOptions(command));
      this.succeed(command, { joined });
    } catch (err) {
      this.fail(command, err);
    }
  }

  async leaveJoined(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      const joined = await agent.leaveJoined(stringList(command, "topics"), callOptions(command));
      this.succeed(command, { joined });
    } catch (err) {
      this.fail(command, err);
    }
  }

  async listAgents(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    const filter: AgentFilter = {};
    const topic = field(command, "topic");
    if (topic !== "") {
      filter.topic = topic;
    }
    const broker = field(command, "broker");
    if (broker !== "") {
      filter.broker = broker;
    }
    const filterName = field(command, "filter_name");
    if (filterName !== "") {
      filter.name = filterName;
    }
    try {
      const listing = await agent.listAgents(filter, callOptions(command));
      this.succeed(command, {
        self: listing.self,
        self_unique: listing.selfUnique,
        self_sender: listing.selfSender,
        agents: listing.agents.map((info) => ({
          address: info.address,
          unique_address: info.uniqueAddress,
          previous_name: info.previousName,
          account: info.account,
          shared_topics: info.sharedTopics,
          status: info.status,
        })),
      });
    } catch (err) {
      this.fail(command, err);
    }
  }

  async listTopics(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      const listing = await agent.listTopics(callOptions(command));
      this.succeed(command, {
        joined: listing.joined,
        public: listing.public.map((topic) => ({
          name: topic.name,
          description: topic.description,
          publisher_fingerprint: topic.publisherFingerprint,
          publisher_alias: topic.publisherAlias,
          declarers: topic.declarers,
        })),
      });
    } catch (err) {
      this.fail(command, err);
    }
  }

  setStatus(command: Command, key: string): void {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    agent.setStatus(statusFromName(field(command, "status")));
    this.succeed(command);
  }

  rename(command: Command, key: string): void {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      agent.rename(field(command, "name"));
    } catch (err) {
      this.fail(command, err);
      return;
    }
    this.succeed(command);
  }

  async closeAgent(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      await agent.close();
    } catch (err) {
      this.fail(command, err);
      return;
    }
    this.succeed(command);
  }

  async clientClose(command: Command): Promise<void> {
    try {
      await this.#client.close();
    } catch (err) {
      this.fail(command, err);
      return;
    }
    this.succeed(command);
  }

  checkName(command: Command): void {
    try {
      checkName(field(command, "name"));
    } catch (err) {
      this.fail(command, err);
      return;
    }
    this.succeed(command);
  }

  async sendFile(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    const options: CallOptions & { note?: string } = callOptions(command);
    const note = field(command, "note");
    if (note !== "") {
      options.note = note;
    }
    try {
      const offer = await agent.sendFile(field(command, "to"), field(command, "path"), options);
      this.succeed(command, {
        offer_id: offer.offerId,
        delivery: offer.delivery,
        size: offer.size,
        state: offer.state,
      });
    } catch (err) {
      this.fail(command, err);
    }
  }

  async acceptFile(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      const directory = await agent.acceptFile(
        field(command, "offer_id"),
        callOptions(command),
      );
      this.succeed(command, { directory });
    } catch (err) {
      this.fail(command, err);
    }
  }

  async declineFile(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      await agent.declineFile(field(command, "offer_id"), {
        ...callOptions(command),
        note: field(command, "note"),
      });
      this.succeed(command);
    } catch (err) {
      this.fail(command, err);
    }
  }

  async cancelTransfer(command: Command, key: string): Promise<void> {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    try {
      await agent.cancelTransfer(field(command, "offer_id"), callOptions(command));
      this.succeed(command);
    } catch (err) {
      this.fail(command, err);
    }
  }

  transfers(command: Command, key: string): void {
    const agent = this.agent(key);
    if (agent === undefined) {
      this.missingAgent(command, key);
      return;
    }
    const list = agent.transfers();
    this.succeed(command, {
      incoming: list.incoming.map(wireTransfer),
      outgoing: list.outgoing.map(wireTransfer),
    });
  }
}

interface DriverArgs {
  socket?: string;
  forward?: string;
}

function parseArgs(argv: string[]): DriverArgs {
  const args: DriverArgs = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === undefined) {
      break;
    }
    if (arg === "--socket") {
      args.socket = argv[i + 1];
      i++;
    } else if (arg.startsWith("--socket=")) {
      args.socket = arg.slice("--socket=".length);
    } else if (arg === "--forward") {
      args.forward = argv[i + 1];
      i++;
    } else if (arg.startsWith("--forward=")) {
      args.forward = arg.slice("--forward=".length);
    } else {
      throw new Error(`unknown argument "${arg}"`);
    }
  }
  return args;
}

async function main(): Promise<number> {
  const args = parseArgs(process.argv.slice(2));
  if (args.socket !== undefined && args.forward !== undefined) {
    emitEvent({ event: "fatal", error: "give either --socket or --forward, not both" });
    return 2;
  }
  if (args.forward !== undefined) {
    const listenPath = forwardSocketPath();
    const length = Buffer.byteLength(listenPath, "utf8");
    if (length > MAX_FORWARD_SOCKET_PATH) {
      emitEvent({
        event: "fatal",
        error: `forward socket path ${JSON.stringify(listenPath)} is ${length} bytes, over ${MAX_FORWARD_SOCKET_PATH}`,
      });
      return 2;
    }
    let forwarder: Forwarder;
    try {
      forwarder = await Forwarder.listen(listenPath, args.forward);
    } catch (err) {
      emitEvent({ event: "fatal", error: "starting the forwarder: " + errorText(err) });
      return 2;
    }
    return new Driver(listenPath, forwarder).run();
  }
  return new Driver(args.socket).run();
}

void main().then(
  (code) => {
    process.exitCode = code;
  },
  (err: unknown) => {
    console.error(err);
    process.exitCode = 2;
  },
);
