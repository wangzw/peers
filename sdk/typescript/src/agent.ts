/**
 * One agent's registration: it keeps the agent registered with the Broker over
 * a stream, reopens the stream with backoff after a loss, dispatches deliveries,
 * restores the topic memory and performs the typed operations.
 */

import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { Code as ConnectCode, ConnectError } from "@connectrpc/connect";
import { performance } from "node:perf_hooks";

import { Dispatcher, type Handler, type Message } from "./delivery.js";
import {
  BrokerDegradedError,
  BrokerError,
  BrokerUnavailableError,
  CLIENT_CLOSED_TEXT,
  DeliveryUnknownError,
  EMPTY_TOPIC_NAME_TEXT,
  InvalidArgumentError,
  LISTING_NOT_MADE_TEXT,
  NO_DEFAULT_TOPIC_TEXT,
  NotRegisteredError,
  OLDER_BROKER_TEXT,
  PeersError,
  REPORT_SESSION_PLAIN_TEXT,
  SEND_NOT_MADE_TEXT,
  SESSION_FAILED_TEXT,
  VersionMismatchError,
  brokerErrorFrom,
  deliveryUnknown,
  notRegistered,
} from "./errors.js";
import {
  AgentStatus,
  AgentUpSchema,
  AuditEventKind,
  JoinTopicRequestSchema,
  LeaveTopicRequestSchema,
  NotRegisteredReason,
  type AgentChangedEvent,
  type AgentDown,
  type JoinTopicRequest,
  type JoinTopicResponse,
  type LeaveTopicRequest,
  type LeaveTopicResponse,
  type RegistrationComplete,
  type RegistrationProblem,
  type SessionValue as SessionValueMessage,
} from "./gen/pkg/peers/localpb/local_pb.js";
import type { Connection, LocalClient } from "./localclient/connector.js";
import { unavailable } from "./localclient/texts.js";
import { checkName, wireText } from "./names.js";
import {
  checkSessionReport,
  copySessionValue,
  sameSessionReportIds,
  sessionProcessOf,
  sessionReportMessage,
  sessionScanIntervalMs,
  sessionValueFromMessage,
  type SessionProcess,
  type SessionReport,
  type SessionValue,
} from "./session.js";
import {
  Code,
  reasonName,
  registrationStatus,
  reportStatus,
  statusFromProto,
  type Phase,
  type Status,
} from "./status.js";
import type { Record as StoredRecord, Store } from "./store.js";
import { StoreQueue } from "./store.js";
import { rpcTimeoutMs } from "./timeout.js";
import { Engine } from "./transfer/engine.js";
import {
  type CallOptions,
  type Logger,
  type Topic,
  TopicMemory,
} from "./topics.js";

/** The wait before the first registration attempt after a loss, in milliseconds. */
export const REGISTRATION_BACKOFF_INITIAL_MS = 250;

/** The longest wait before a registration attempt, in milliseconds. */
export const REGISTRATION_BACKOFF_MAX_MS = 5000;

/** The bound on reporting a file security event to the Broker, in milliseconds. */
export const FILE_EVENT_REPORT_BOUND_MS = 30_000;

/** Waits before a registration attempt, giving up when the agent stops. */
export type RegistrationWait = (
  milliseconds: number,
  signal: AbortSignal,
) => Promise<void>;

/** The agent's observable state. */
export interface State {
  /** The agent's phase. */
  phase: Phase;
  /** Why the phase has the reason it has, when it has one. */
  err?: PeersError;
  /** The agent ID from registration_complete while registered. */
  agentId: string;
  /** The agent address from registration_complete, replaced by each agent_changed. */
  address: string;
  /** The agent's unique address, replaced by each agent_changed that carries one. */
  uniqueAddress: string;
  /** The sender field recipients see as this agent's sender, from registration_complete and each agent_changed that carries one. */
  senderField: string;
  /** The Broker's automatic-join setting from registration_complete. */
  autoJoin: boolean;
  /** The Broker's session scan interval from registration_complete, in milliseconds; 0 before the first completion. */
  sessionScanInterval: number;
}

/** One agent's registration options. */
export interface AgentOptions {
  /** The agent's name; the envelope rule must accept it. */
  name: string;
  /** The stable identifier string; the Broker derives the identity from it. */
  stableId: string;
  /** The status stated at registration; `"unset"` states none. */
  status?: Status;
  /** The topics to restore on every registration. */
  topics?: Topic[];
  /** Persists the agent's topics and message records; absent persists nothing. */
  store?: Store;
  /** Receives every state change except the closed phase. */
  onState?: (state: State) => void;
  /** Runs after each completion, once its restoring round has started. */
  onRegistered?: (
    agent: Agent,
    first: boolean,
    autoJoin: boolean,
    signal: AbortSignal,
  ) => void | Promise<void>;
  /** Receives a copy of the topic memory after every change. */
  onMembership?: (topics: Topic[]) => void;
  /** Receives a topic a restoring round dropped, with the Broker's refusal. */
  onDropped?: (topic: string, err: BrokerError) => void;
  /** Receives each file event; absent declines every offer that passes the policy. */
  fileHandler?: FileHandler;
  /**
   * Produces the session report before every registration; present makes the
   * agent session-bound and requires empty `topics`. Each call receives its
   * own signal, aborted when the agent closes while the call is pending and
   * released when the call settles. Must not close its own agent, because
   * `close` waits for a pending `session` call to settle.
   */
  session?: (signal: AbortSignal) => SessionReport | Promise<SessionReport>;
  /** The session value the program remembers for the agent's session key; only with `session`. */
  sessionMemory?: SessionValue;
  /** Receives each session value the Broker sends, in arrival order. */
  onSessionValue?: (value: SessionValue) => void;
}

/** One recipient's result of {@link Agent.sendTopic}. */
export interface SendResult {
  /** The recipient's unique address. */
  to: string;
  /** The failure of this recipient's send, when it failed. */
  err?: PeersError;
}

/** Receives each file event, one at a time, with a signal that aborts on close. */
export type FileHandler = (event: FileEvent, signal: AbortSignal) => void | Promise<void>;

/** What changed in a file transfer. */
export type FileEventKind =
  | "offered"
  | "offer_sent"
  | "accepted"
  | "declined"
  | "received"
  | "completed"
  | "failed"
  | "cancelled"
  | "expired";

/** The lifecycle state of a file transfer. */
export type TransferState =
  | "hashing"
  | "offered"
  | "accepted"
  | "transferring"
  | "completed"
  | "failed"
  | "declined"
  | "cancelled"
  | "expired";

/** A file the SDK accepted to send, as {@link Agent.sendFile} returns it. */
export interface FileOffer {
  /** The transfer's offer id. */
  offerId: string;
  /** How the file travels, from its size alone. */
  delivery: "inline" | "channel";
  /** The file's size in bytes. */
  size: number;
  /** `hashing` when the call returns. */
  state: TransferState;
}

/** One file transfer as the program sees it. */
export interface Transfer {
  /** The transfer's offer id. */
  offerId: string;
  /** The other agent's unique address. */
  peer: string;
  /** The sender's unverified claim of the file's name. */
  name: string;
  /** The offered file's SHA-256. */
  sha256: string;
  /** Whether the transfer is incoming. */
  incoming: boolean;
  /** The delivery chosen for the offer: inline or channel. */
  delivery: "inline" | "channel";
  /** The file's size in bytes. */
  size: number;
  /** The bytes transferred so far. */
  bytes: number;
  /** The transfer's state. */
  state: TransferState;
  /** Why the transfer ended as it did; empty before it ends. */
  reason: string;
  /** The published path of a completed incoming transfer. */
  localPath: string;
  /** Whether the transfer failed for a security reason. */
  securityWarning: boolean;
  /** When the transfer ended; absent while it is active. */
  ended?: Date;
}

/** An agent's active and finished transfers. */
export interface TransferList {
  /** The incoming transfers, newest first. */
  incoming: Transfer[];
  /** The outgoing transfers, newest first. */
  outgoing: Transfer[];
}

/** One change in a file transfer, with the notice the SDK composed for it. */
export interface FileEvent {
  /** What changed. */
  kind: FileEventKind;
  /** The transfer after the change. */
  transfer: Transfer;
  /** The notice body for the program, safe to show as is. */
  notice: string;
}

/** Narrows a listing; an empty field places no condition on it. */
export interface AgentFilter {
  topic?: string;
  broker?: string;
  name?: string;
}

/** One agent in a listing. */
export interface AgentInfo {
  address: string;
  uniqueAddress: string;
  previousName: string;
  account: string;
  sharedTopics: string[];
  status: Status;
}

/** The answer to {@link Agent.listAgents}. */
export interface AgentList {
  self: string;
  selfUnique: string;
  /** The sender field recipients see as this agent's sender. */
  selfSender: string;
  agents: AgentInfo[];
}

/** One public topic in a listing. */
export interface PublicTopic {
  name: string;
  description: string;
  publisherFingerprint: string;
  publisherAlias: string;
  declarers: number;
}

/** The answer to {@link Agent.listTopics}. */
export interface TopicList {
  joined: string[];
  public: PublicTopic[];
}

/** What an agent needs from its client. */
export interface AgentPeer {
  /** Reserves a checked connection with one registration stream. */
  acquire(signal: AbortSignal): Promise<Connection>;
  /** Drops a closed agent from the client's set. */
  forgetAgent(agent: Agent): void;
  /** The client's logger. */
  readonly logger: Logger;
}

interface Registration {
  readonly client: LocalClient;
  readonly name: string;
  readonly status: AgentStatus | undefined;
  readonly writer: FrameWriter;
  readonly dispatcher: Dispatcher;
  agentId: string;
  registered: boolean;
  active: boolean;
  sessionReport: SessionReport | undefined;
}

type AgentUpInit = MessageInitShape<typeof AgentUpSchema>;

type StreamOutcome =
  | { kind: "closed"; completed: boolean }
  | { kind: "refused"; err: BrokerError; completed: boolean }
  | { kind: "connecting-refusal"; err: PeersError; completed: boolean }
  | { kind: "lost"; err: BrokerUnavailableError; completed: boolean }
  | { kind: "session-failed"; err: InvalidArgumentError; completed: boolean };

type StopResult = { kind: "stop" };
type ReadResult =
  | { kind: "read"; result: IteratorResult<AgentDown> }
  | { kind: "read-error"; error: unknown }
  | { kind: "stop" };
type CloseResult =
  | { kind: "read"; result: IteratorResult<AgentDown> }
  | { kind: "read-error"; error: unknown }
  | { kind: "done" };

/**
 * One agent's registration and everything the program does through it. The
 * client creates it; the program holds the returned value.
 */
export class Agent {
  private readonly peer: AgentPeer;
  private readonly opts: AgentOptions;
  private readonly handler: Handler;
  private readonly logger: Logger;
  private readonly store: Store | undefined;
  private readonly storeQueue = new StoreQueue();
  private readonly memory: TopicMemory;
  private readonly engine: Engine;
  private readonly stop = new AbortController();
  private readonly fileEvents: FileEvent[] = [];
  private fileEventRunning = false;

  private name: string;
  private stableId: string;
  private status: AgentStatus | undefined;
  private refusedName = "";
  private completions = 0;
  private sessionMemoryValue: SessionValue | undefined;
  private sessionProcess: SessionProcess | undefined;

  private hasState = false;
  private currentState: State = emptyState("connecting");
  private stateWaiters: (() => void)[] = [];
  private renameWaiters: (() => void)[] = [];

  private registration: Registration | undefined;
  private completion: AbortController | undefined;
  private onRegisteredTask: Promise<void> | undefined;
  private runTask: Promise<void> | undefined;
  private retires: Promise<void>[] = [];
  private work = new Set<Promise<void>>();
  private readonly active = new Set<Dispatcher>();
  private closed = false;
  private closePromise: Promise<void> | undefined;

  /**
   * The wait before a registration attempt. Tests replace it to observe the
   * backoff without sleeping.
   *
   * @internal
   */
  registrationWait: RegistrationWait = sleepUnlessAborted;

  /** @internal */
  constructor(peer: AgentPeer, opts: AgentOptions, handler: Handler, topics: Topic[]) {
    this.peer = peer;
    this.opts = opts;
    this.handler = handler;
    this.logger = peer.logger;
    this.store = opts.store;
    this.name = wireText(opts.name);
    this.stableId = wireText(opts.stableId);
    this.status = registrationStatus(opts.status ?? "unset");
    this.sessionMemoryValue =
      opts.session !== undefined && opts.sessionMemory !== undefined
        ? copySessionValue(opts.sessionMemory)
        : undefined;
    const sessionBound = opts.session !== undefined;
    this.memory = new TopicMemory({
      initial: topics,
      calls: {
        joinTopic: (request, options) => this.joinTopicCall(request, options),
        leaveTopic: (request, options) => this.leaveTopicCall(request, options),
      },
      ...(sessionBound
        ? {}
        : {
            store: opts.store,
            storeQueue: this.storeQueue,
            onMembership:
              opts.onMembership === undefined
                ? undefined
                : (next: Topic[]) =>
                    this.safeCallback("onMembership", () => opts.onMembership!(next)),
            onDropped:
              opts.onDropped === undefined
                ? undefined
                : (topic: string, err: BrokerError) =>
                    this.safeCallback("onDropped", () => opts.onDropped!(topic, err)),
          }),
      logger: peer.logger,
    });
    this.engine = new Engine(
      {
        local: () => this.currentRegistration()?.client,
        agentId: () => this.currentRegistration()?.agentId ?? "",
        logger: peer.logger,
        workDir: process.cwd(),
        signal: this.stop.signal,
        fileEvent: (kind, transfer, notice) => this.queueFileEvent(kind, transfer, notice),
        securityEvent: (kind, detail, offerId) => this.reportSecurity(kind, detail, offerId),
      },
      { hasFileHandler: opts.fileHandler !== undefined },
    );
  }

  /** The agent's latest state. */
  get state(): State {
    return this.currentState;
  }

  /**
   * A copy of the session value the agent holds, or undefined while it holds
   * none; it still answers after close.
   */
  get sessionMemory(): SessionValue | undefined {
    return this.sessionMemoryValue === undefined
      ? undefined
      : copySessionValue(this.sessionMemoryValue);
  }

  /**
   * Replaces the session report while the agent is registered, sending a
   * `session_report` only when its session id or earlier session id changes.
   * It throws InvalidArgumentError before sending on a plain agent or for a
   * report that fails the local checks. While the agent is not registered
   * (before the first Registration frame, after that frame was sent but before
   * it completed, after `not_registered`, or after the stream ended) it sends
   * nothing and keeps nothing; report the change again with `reportSession`
   * after the next completion.
   */
  reportSession(report: SessionReport): void {
    if (this.opts.session === undefined) {
      throw invalidArgument(REPORT_SESSION_PLAIN_TEXT);
    }
    checkSessionReport(report, {
      ...(this.sessionMemoryValue === undefined ? {} : { memory: this.sessionMemoryValue }),
      ...(this.sessionProcess === undefined ? {} : { process: this.sessionProcess }),
    });
    const registration = this.currentRegistration();
    if (registration === undefined) {
      return;
    }
    const previous = registration.sessionReport;
    if (previous !== undefined && sameSessionReportIds(report, previous)) {
      return;
    }
    registration.writer.push({
      event: {
        case: "sessionReport",
        value: sessionReportMessage(report, this.sessionMemoryValue),
      },
    });
    registration.sessionReport = snapshotSessionReport(report);
  }

  /** @internal Starts the registration loop; the client calls this once. */
  start(): void {
    this.runTask = this.run().catch((error: unknown) => {
      if (!this.closed) {
        this.logger.error("the registration loop failed", { error });
      }
    });
  }

  /**
   * Waits until the agent is registered. It rejects with the reason carried in
   * the refused state, the version mismatch, `not_registered` after close, the
   * signal's reason when the signal aborts, or the call's own timeout, an error
   * named `TimeoutError`.
   */
  async waitRegistered(options: CallOptions = {}): Promise<void> {
    const signal = options.signal;
    const deadline =
      options.timeoutMs === undefined ? undefined : performance.now() + options.timeoutMs;
    for (;;) {
      const state = this.currentState;
      switch (state.phase) {
        case "registered":
          return;
        case "refused":
          throw state.err ?? notRegistered();
        case "closed":
          throw notRegistered();
        default:
          break;
      }
      if (state.err instanceof VersionMismatchError) {
        throw state.err;
      }
      if (signal?.aborted) {
        throw signal.reason;
      }
      if (deadline !== undefined && performance.now() >= deadline) {
        throw waitTimeout();
      }
      await this.waitForStateChange(signal, deadline);
    }
  }

  /**
   * Sends text to one agent address. It records an outgoing message for every
   * call, whatever the result.
   */
  async send(to: string, text: string, options: CallOptions = {}): Promise<void> {
    const at = new Date();
    const body = wireText(text);
    const registration = this.currentRegistration();
    if (registration === undefined) {
      const err = notRegistered();
      await this.recordOutgoing(at, to, body, err);
      throw err;
    }
    const notMade = this.sendNotMade(options);
    if (notMade !== undefined) {
      await this.recordOutgoing(at, to, body, notMade);
      throw notMade;
    }
    try {
      await registration.client.send(
        { agentId: registration.agentId, toAddress: to, message: body },
        { signal: options.signal, timeoutMs: rpcTimeoutMs(options.timeoutMs) },
      );
    } catch (error) {
      const mapped = this.sendFailure(error, options);
      await this.recordOutgoing(at, to, body, mapped);
      throw mapped;
    }
    await this.recordOutgoing(at, to, body, undefined);
  }

  /**
   * Sends text to every agent visible to the sender in a topic, one send per
   * recipient in listing order. It returns an error, and sends nothing, when
   * the agent is not registered, for an empty topic name, when the call's
   * signal has already aborted, or when the listing fails.
   */
  async sendTopic(
    topic: string,
    text: string,
    options: CallOptions = {},
  ): Promise<SendResult[]> {
    const registration = this.requireRegistered();
    const name = wireText(topic);
    if (name === "") {
      throw new InvalidArgumentError({
        code: Code.InvalidArgument,
        text: EMPTY_TOPIC_NAME_TEXT,
      });
    }
    const notMade = this.listingNotMade(options);
    if (notMade !== undefined) {
      throw notMade;
    }
    const deadline =
      options.timeoutMs === undefined ? undefined : performance.now() + options.timeoutMs;
    let response;
    try {
      response = await registration.client.listAgents(
        { agentId: registration.agentId, topic: name },
        { signal: options.signal, timeoutMs: remaining(deadline) },
      );
    } catch (error) {
      throw brokerErrorFrom(error);
    }
    const results: SendResult[] = [];
    for (const entry of response.agents) {
      const to = entry.uniqueAddress;
      try {
        const sendOptions: CallOptions = { signal: options.signal };
        const left = remaining(deadline);
        if (left !== undefined) {
          sendOptions.timeoutMs = left;
        }
        await this.send(to, text, sendOptions);
        results.push({ to });
      } catch (error) {
        results.push({ to, err: asPeersError(error) });
      }
    }
    return results;
  }

  /** Joins one topic and remembers it once the Broker accepts the join. */
  async join(topic: Topic, options: CallOptions = {}): Promise<string[]> {
    if (topic.name === "") {
      throw noDefaultTopic();
    }
    this.requireRegistered();
    return this.memory.join(topic, options);
  }

  /**
   * Joins one topic like {@link join}, but first consults `cond` while the
   * topic queue is held. `cond` must not block or call back into the SDK.
   */
  async joinIf(
    topic: Topic,
    cond: () => boolean,
    options: CallOptions = {},
  ): Promise<boolean> {
    if (topic.name === "") {
      throw noDefaultTopic();
    }
    this.requireRegistered();
    return this.memory.joinIf(topic, cond, options);
  }

  /** Leaves one topic and forgets it once the Broker accepts the leave. */
  async leave(name: string, options: CallOptions = {}): Promise<string[]> {
    if (name === "") {
      throw noDefaultTopic();
    }
    this.requireRegistered();
    return this.memory.leave(name, options);
  }

  /**
   * Leaves each of `names` the memory holds, one call at a time, and returns
   * the Broker's topic list after the last leave.
   */
  async leaveJoined(names: string[], options: CallOptions = {}): Promise<string[]> {
    this.requireRegistered();
    return this.memory.leaveJoined(names, options);
  }

  /** Lists the agents visible to this one, narrowed by `filter`. */
  async listAgents(
    filter: AgentFilter = {},
    options: CallOptions = {},
  ): Promise<AgentList> {
    const registration = this.requireRegistered();
    const notMade = this.listingNotMade(options);
    if (notMade !== undefined) {
      throw notMade;
    }
    let response;
    try {
      response = await registration.client.listAgents(
        {
          agentId: registration.agentId,
          topic: wireText(filter.topic ?? ""),
          broker: filter.broker ?? "",
          name: filter.name ?? "",
        },
        { signal: options.signal, timeoutMs: rpcTimeoutMs(options.timeoutMs) },
      );
    } catch (error) {
      throw brokerErrorFrom(error);
    }
    return {
      self: response.selfAddress,
      selfUnique: response.selfUniqueAddress,
      selfSender: response.selfSenderField,
      agents: response.agents.map((entry) => ({
        address: entry.address,
        uniqueAddress: entry.uniqueAddress,
        previousName: entry.previousName,
        account: entry.account,
        sharedTopics: entry.sharedTopics.slice(),
        status: statusFromProto(entry.status),
      })),
    };
  }

  /** Lists the topics this agent is in and the public topics it can see. */
  async listTopics(options: CallOptions = {}): Promise<TopicList> {
    const registration = this.requireRegistered();
    const notMade = this.listingNotMade(options);
    if (notMade !== undefined) {
      throw notMade;
    }
    let response;
    try {
      response = await registration.client.listTopics(
        { agentId: registration.agentId },
        { signal: options.signal, timeoutMs: rpcTimeoutMs(options.timeoutMs) },
      );
    } catch (error) {
      throw brokerErrorFrom(error);
    }
    return {
      joined: response.joinedTopics.slice(),
      public: response.publicTopics.map((topic) => ({
        name: topic.name,
        description: topic.description,
        publisherFingerprint: topic.publisherFingerprint,
        publisherAlias: topic.publisherAlias,
        declarers: topic.declarers,
      })),
    };
  }

  /**
   * Makes `name` the agent's name for every later registration. A name the
   * envelope rule refuses throws before anything is sent.
   */
  rename(name: string): void {
    checkName(name);
    const wire = wireText(name);
    if (this.closed) {
      return;
    }
    this.name = wire;
    const registration = this.registration;
    if (this.currentState.phase === "registered" && registration?.active === true) {
      registration.writer.push({ event: { case: "nameReport", value: { name: wire } } });
    } else if (this.currentState.phase === "refused" && wire !== this.refusedName) {
      this.notifyRename();
    }
  }

  /**
   * Makes `status` the agent's status for every later registration and reports
   * it while registered. `"unset"` reports the unspecified status.
   */
  setStatus(status: Status): void {
    if (this.closed) {
      return;
    }
    const value = reportStatus(status);
    this.status = value;
    const registration = this.registration;
    if (this.currentState.phase === "registered" && registration?.active === true) {
      registration.writer.push({
        event: { case: "statusReport", value: { status: value } },
      });
    }
  }

  /**
   * Offers one file to an agent address. It returns once the policy and path
   * checks pass, with the transfer in `hashing`; hashing and the offer
   * continue in the background.
   */
  async sendFile(
    to: string,
    path: string,
    options: CallOptions & { note?: string } = {},
  ): Promise<FileOffer> {
    this.requireRegistered();
    return this.engine.sendFile(to, path, options);
  }

  /**
   * Accepts an offered transfer and returns the receiving directory, once the
   * first accept has been sent. It rejects with `invalid_argument`,
   * `not_found` or `quota_exceeded`.
   */
  async acceptFile(offerId: string, options: CallOptions = {}): Promise<string> {
    this.requireRegistered();
    return this.engine.acceptFile(offerId, options);
  }

  /** Declines an offered transfer with `declined` and an optional note. */
  async declineFile(
    offerId: string,
    options: CallOptions & { note?: string } = {},
  ): Promise<void> {
    this.requireRegistered();
    return this.engine.declineFile(offerId, options);
  }

  /** Cancels an active transfer, telling the other side once. */
  async cancelTransfer(offerId: string, options: CallOptions = {}): Promise<void> {
    this.requireRegistered();
    return this.engine.cancelTransfer(offerId, options);
  }

  /** The agent's active transfers and its finished ones of the last hour. */
  transfers(): TransferList {
    return this.engine.transfers();
  }

  /** The generated client on the agent's current connection, or undefined. */
  local(): LocalClient | undefined {
    const registration = this.registration;
    return registration !== undefined && registration.active
      ? registration.client
      : undefined;
  }

  /**
   * Ends the registration: it aborts the `session` signal, stops new handler
   * calls, settles the deliveries already dispatched and ends the stream. It
   * resolves once the agent's work has ended, including a pending `session`
   * call; the handler in progress is given at most its deadline.
   */
  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise;
    }
    this.closePromise = this.finishClose();
    return this.closePromise;
  }

  private async finishClose(): Promise<void> {
    // The engine tells the other side before the registration ends, so it runs
    // while the agent is still registered.
    await this.engine.close();
    this.closed = true;
    for (const dispatcher of this.active) {
      dispatcher.markClosing();
    }
    this.markClosed();
    this.endCompletion();
    this.stop.abort(new Error(CLIENT_CLOSED_TEXT));
    this.notifyRename();
    await this.runTask?.catch(() => undefined);
    await Promise.all(this.retires);
    await this.onRegisteredTask?.catch(() => undefined);
    await Promise.all([...this.work]);
    this.peer.forgetAgent(this);
  }

  private async run(): Promise<void> {
    this.setState(emptyState("connecting"));
    let backoff = 0;
    let skipWait = true;
    while (!this.stop.signal.aborted) {
      if (!skipWait) {
        const delay = nextBackoff(backoff);
        try {
          await this.registrationWait(delay, this.stop.signal);
        } catch {
          return;
        }
        backoff = delay;
      }
      skipWait = false;
      if (this.currentState.phase === "refused") {
        this.setState(emptyState("connecting"));
      }

      let connection: Connection;
      try {
        connection = await this.acquireConnection();
      } catch (error) {
        if (this.stop.signal.aborted || isClientClosed(error)) {
          return;
        }
        if (this.reportConnectFailure(error)) {
          // A version mismatch holds until its connection closes, and every
          // acquire meanwhile fails at once. Waiting here rather than through
          // the backoff keeps the first wait after the close at the initial
          // value.
          try {
            await sleepUnlessAborted(REGISTRATION_BACKOFF_INITIAL_MS, this.stop.signal);
          } catch {
            return;
          }
          skipWait = true;
        }
        continue;
      }

      let result: StreamOutcome;
      try {
        result = await this.serve(connection);
      } finally {
        connection.release();
      }
      if (result.completed) {
        backoff = 0;
      }
      switch (result.kind) {
        case "closed":
          return;
        case "refused":
          if (this.sessionBound() && result.err.code === Code.InvalidArgument) {
            if (!this.closed) {
              this.setState({ ...emptyState("refused"), err: result.err });
            }
            break;
          }
          if (this.refusedOrRenamed(result.err)) {
            this.setState(emptyState("connecting"));
            skipWait = true;
            continue;
          }
          if (!(await this.waitForRename())) {
            return;
          }
          this.setState(emptyState("connecting"));
          skipWait = true;
          continue;
        case "connecting-refusal":
        case "lost":
        case "session-failed":
          this.setState({ ...emptyState("connecting"), err: result.err });
          break;
      }
    }
  }

  /**
   * Reserves a connection while the agent has not stopped. A stop that settles
   * the wait first releases whatever connection arrives later, so a queued
   * agent ends without opening a registration stream.
   */
  private async acquireConnection(): Promise<Connection> {
    const acquiring = this.peer.acquire(this.stop.signal);
    const stop = stopSignal(this.stop.signal);
    try {
      const settled = await Promise.race([
        acquiring.then(
          (connection) => ({ kind: "connection" as const, connection }),
          (error: unknown) => ({ kind: "error" as const, error }),
        ),
        stop.promise,
      ]);
      if (settled.kind === "stop") {
        void acquiring.then(
          (connection) => connection.release(),
          () => undefined,
        );
        throw this.stop.signal.reason;
      }
      if (settled.kind === "error") {
        throw settled.error;
      }
      if (this.stop.signal.aborted) {
        settled.connection.release();
        throw this.stop.signal.reason;
      }
      return settled.connection;
    } finally {
      stop.cancel();
    }
  }

  private reportConnectFailure(error: unknown): boolean {
    const mapped = brokerErrorFrom(error);
    if (mapped instanceof VersionMismatchError) {
      this.setState({ ...emptyState("connecting"), err: mapped });
      return true;
    }
    if (mapped instanceof BrokerUnavailableError || mapped instanceof BrokerError) {
      this.setState({ ...emptyState("connecting"), err: mapped });
      return false;
    }
    const cause = causeText(error);
    this.setState({
      ...emptyState("connecting"),
      err: new BrokerUnavailableError("unavailable", unavailable(cause)),
    });
    return false;
  }

  private async prepareSessionReport(
    session: (signal: AbortSignal) => SessionReport | Promise<SessionReport>,
  ): Promise<
    | { kind: "ok"; report: SessionReport }
    | { kind: "failed"; err: InvalidArgumentError }
    | { kind: "closed" }
  > {
    const call = sessionCallSignal(this.stop.signal);
    let result: unknown;
    try {
      result = await session(call.signal);
    } catch (error) {
      if (this.stop.signal.aborted) {
        return { kind: "closed" };
      }
      return { kind: "failed", err: sessionFailedError(error) };
    } finally {
      call.release();
    }
    if (this.stop.signal.aborted) {
      return { kind: "closed" };
    }
    if (!isSessionReport(result)) {
      return { kind: "failed", err: sessionFailedError(result) };
    }
    try {
      checkSessionReport(result, {
        ...(this.sessionMemoryValue === undefined ? {} : { memory: this.sessionMemoryValue }),
        ...(this.sessionProcess === undefined ? {} : { process: this.sessionProcess }),
      });
    } catch (error) {
      if (error instanceof InvalidArgumentError) {
        return { kind: "failed", err: error };
      }
      return { kind: "failed", err: sessionFailedError(error) };
    }
    return { kind: "ok", report: result };
  }

  private async serve(connection: Connection): Promise<StreamOutcome> {
    let sessionReport: SessionReport | undefined;
    if (this.opts.session !== undefined) {
      const prepared = await this.prepareSessionReport(this.opts.session);
      if (prepared.kind === "closed") {
        return { kind: "closed", completed: false };
      }
      if (prepared.kind === "failed") {
        return { kind: "session-failed", err: prepared.err, completed: false };
      }
      sessionReport = prepared.report;
    }
    const writer = new FrameWriter();
    const name = this.name;
    const status = this.status;
    const reportMessage =
      sessionReport === undefined
        ? undefined
        : sessionReportMessage(sessionReport, this.sessionMemoryValue);
    if (sessionReport !== undefined && this.sessionProcess === undefined) {
      this.sessionProcess = sessionProcessOf(sessionReport);
    }
    writer.push({
      event: {
        case: "registration",
        value: {
          name,
          stableId: this.stableId,
          inboxSocketPath: "",
          status,
          ...(reportMessage === undefined ? {} : { session: reportMessage }),
        },
      },
    });

    const call = new AbortController();
    const incoming = connection.client.registerAgent(writer.frames, {
      signal: call.signal,
    });
    const iterator = incoming[Symbol.asyncIterator]();
    const dispatcher = new Dispatcher(
      this.handler,
      (message) => this.recordIncoming(message),
      (report) =>
        writer.push({ event: { case: "deliveryReport", value: report } }),
      this.logger,
      (delivery, signal) => this.engine.deliverFile(delivery, signal),
    );
    this.active.add(dispatcher);
    const registration: Registration = {
      client: connection.client,
      name,
      status,
      writer,
      dispatcher,
      agentId: "",
      registered: false,
      active: true,
      sessionReport:
        sessionReport === undefined ? undefined : snapshotSessionReport(sessionReport),
    };
    this.registration = registration;

    let completed = false;
    let endError: unknown;
    let closing = false;
    let pending: Promise<IteratorResult<AgentDown>> | undefined;

    try {
      for (;;) {
        if (this.stop.signal.aborted) {
          closing = true;
          break;
        }
        const reading = pending ?? iterator.next();
        pending = undefined;
        const winner = await raceRead(reading, this.stop.signal);
        if (winner.kind === "stop") {
          closing = true;
          pending = reading;
          break;
        }
        if (winner.kind === "read-error") {
          endError = winner.error;
          break;
        }
        if (winner.result.done) {
          break;
        }
        if (this.handleEvent(winner.result.value, registration)) {
          completed = true;
        }
        pending = iterator.next();
      }
    } catch (error) {
      endError = error;
    }

    this.endCompletion();
    let pendingRead = pending;
    if (closing) {
      dispatcher.markClosing();
      const dispatcherDone = dispatcher.close();
      let finished = false;
      void dispatcherDone.then(() => {
        finished = true;
      });
      while (!finished) {
        if (pendingRead === undefined) {
          pendingRead = iterator.next();
        }
        const winner = await raceClose(pendingRead, dispatcherDone);
        if (winner.kind === "done") {
          break;
        }
        pendingRead = undefined;
        if (winner.kind === "read-error") {
          break;
        }
        if (winner.result.done) {
          break;
        }
        const down = winner.result.value;
        if (down.event.case === "delivery") {
          dispatcher.dispatch(down.event.value);
        }
      }
      await dispatcherDone;
      writer.end();
      await settleWrites(writer);
      call.abort();
      if (pendingRead !== undefined) {
        await pendingRead.catch(() => undefined);
      }
    } else {
      dispatcher.markClosing();
      this.retire(dispatcher);
      call.abort();
      if (pendingRead !== undefined) {
        await pendingRead.catch(() => undefined);
      }
    }

    registration.active = false;
    this.active.delete(dispatcher);
    if (this.registration === registration) {
      this.registration = undefined;
    }

    if (closing) {
      return { kind: "closed", completed };
    }
    return this.classify(endError, name, completed, connection);
  }

  private async classify(
    endError: unknown,
    streamName: string,
    completed: boolean,
    connection: Connection,
  ): Promise<StreamOutcome> {
    const mapped = brokerErrorFrom(endError);
    if (mapped instanceof BrokerError) {
      if (mapped.code === Code.InvalidArgument || mapped.code === Code.PermissionDenied) {
        this.refusedName = streamName;
        return { kind: "refused", err: mapped, completed };
      }
      return { kind: "connecting-refusal", err: mapped, completed };
    }
    if (endError instanceof ConnectError && endError.code === ConnectCode.Unimplemented) {
      return {
        kind: "connecting-refusal",
        err: new VersionMismatchError({
          code: Code.VersionMismatch,
          text: OLDER_BROKER_TEXT,
        }),
        completed,
      };
    }
    let err: BrokerUnavailableError;
    try {
      err = await connection.classifyLost(this.stop.signal);
    } catch (error) {
      if (this.stop.signal.aborted) {
        return { kind: "closed", completed };
      }
      throw error;
    }
    if (this.stop.signal.aborted) {
      return { kind: "closed", completed };
    }
    connection.markLost();
    return { kind: "lost", err, completed };
  }

  private handleEvent(down: AgentDown, registration: Registration): boolean {
    switch (down.event.case) {
      case "registrationComplete":
        this.handleComplete(down.event.value, registration);
        return true;
      case "notRegistered":
        this.handleNotRegistered(down.event.value);
        return false;
      case "agentChanged":
        this.handleChanged(down.event.value);
        return false;
      case "delivery":
        registration.dispatcher.dispatch(down.event.value);
        return false;
      case "sessionValue":
        if (this.sessionBound()) {
          this.handleSessionValue(down.event.value);
        }
        return false;
      default:
        return false;
    }
  }

  private handleSessionValue(message: SessionValueMessage): void {
    if (this.closed) {
      return;
    }
    const value = sessionValueFromMessage(message);
    this.sessionMemoryValue = copySessionValue(value);
    const topics = value.topics.map((topic) => ({ ...topic }));
    this.memory.applySessionValue(
      value.topics,
      () => {
        this.safeCallback("onSessionValue", () => this.opts.onSessionValue?.(value));
        this.safeCallback("onMembership", () => this.opts.onMembership?.(topics));
      },
      this.stop.signal,
    );
  }

  private handleComplete(event: RegistrationComplete, registration: Registration): void {
    this.endCompletion();
    const completion = new AbortController();
    this.completion = completion;
    this.completions += 1;
    const first = this.completions === 1;

    registration.agentId = event.agentId;
    registration.registered = true;
    this.setState({
      phase: "registered",
      agentId: event.agentId,
      address: event.agentAddress,
      uniqueAddress: event.agentUniqueAddress,
      senderField: event.agentSenderField,
      autoJoin: event.autoJoin,
      sessionScanInterval: sessionScanIntervalMs(event.sessionScanInterval),
    });

    if (!this.sessionBound()) {
      this.track(this.memory.restore(completion.signal).catch(() => undefined));
    }
    this.startOnRegistered(completion, first, event.autoJoin);

    if (this.name !== registration.name) {
      registration.writer.push({ event: { case: "nameReport", value: { name: this.name } } });
    }
    if (this.status !== registration.status && this.status !== undefined) {
      registration.writer.push({
        event: { case: "statusReport", value: { status: this.status } },
      });
    }
  }

  private handleNotRegistered(problem: RegistrationProblem): void {
    this.endCompletion();
    const degraded = problem.reason === NotRegisteredReason.BROKER_DEGRADED;
    const code = degraded ? Code.BrokerDegraded : Code.NotRegistered;
    const reason = reasonName(problem.reason);
    const err = degraded
      ? new BrokerDegradedError({ code, reason, text: problem.detail })
      : new NotRegisteredError({ code, reason, text: problem.detail });
    this.setState({ ...emptyState("waiting"), err });
  }

  private handleChanged(event: AgentChangedEvent): void {
    if (this.currentState.phase !== "registered") {
      return;
    }
    const unique = event.agentUniqueAddress;
    this.setState({
      ...this.currentState,
      address: event.agentAddress,
      uniqueAddress: unique === "" ? this.currentState.uniqueAddress : unique,
      senderField:
        event.agentSenderField === "" ? this.currentState.senderField : event.agentSenderField,
    });
  }

  private startOnRegistered(
    completion: AbortController,
    first: boolean,
    autoJoin: boolean,
  ): void {
    const previous = this.onRegisteredTask;
    const task = (async () => {
      if (previous !== undefined) {
        await previous.catch(() => undefined);
      }
      if (completion.signal.aborted || this.closed) {
        return;
      }
      const callback = this.opts.onRegistered;
      if (callback === undefined) {
        return;
      }
      try {
        await callback(this, first, autoJoin, completion.signal);
      } catch (error) {
        this.logger.error("onRegistered threw", { error });
      }
    })();
    this.onRegisteredTask = task;
    this.track(task);
  }

  private endCompletion(): void {
    const completion = this.completion;
    this.completion = undefined;
    if (completion !== undefined && !completion.signal.aborted) {
      completion.abort();
    }
  }

  private track(task: Promise<void>): void {
    this.work.add(task);
    void task.finally(() => this.work.delete(task));
  }

  private retire(dispatcher: Dispatcher): void {
    const task = dispatcher.close();
    this.retires.push(task);
    void task.finally(() => {
      const index = this.retires.indexOf(task);
      if (index !== -1) {
        this.retires.splice(index, 1);
      }
    });
  }

  private setState(next: State): void {
    if (this.closed && next.phase !== "closed") {
      return;
    }
    if (this.hasState && stateEqual(this.currentState, next)) {
      return;
    }
    this.currentState = next;
    this.hasState = true;
    this.notifyStateWaiters();
    if (next.phase !== "closed" && this.opts.onState !== undefined) {
      this.safeCallback("onState", () => this.opts.onState!(next));
    }
  }

  private markClosed(): void {
    if (this.hasState && this.currentState.phase === "closed") {
      return;
    }
    this.currentState = emptyState("closed");
    this.hasState = true;
    this.notifyStateWaiters();
  }

  private notifyStateWaiters(): void {
    for (const wake of this.stateWaiters.splice(0)) {
      wake();
    }
  }

  private waitForStateChange(
    signal: AbortSignal | undefined,
    deadline: number | undefined,
  ): Promise<void> {
    if (signal?.aborted === true) {
      return Promise.reject(signal.reason);
    }
    return new Promise<void>((resolve, reject) => {
      let timer: NodeJS.Timeout | undefined;
      const cleanup = (): void => {
        if (timer !== undefined) {
          clearTimeout(timer);
        }
        signal?.removeEventListener("abort", onAbort);
        const index = this.stateWaiters.indexOf(wake);
        if (index !== -1) {
          this.stateWaiters.splice(index, 1);
        }
      };
      const wake = (): void => {
        cleanup();
        resolve();
      };
      const onAbort = (): void => {
        cleanup();
        reject(signal?.reason);
      };
      this.stateWaiters.push(wake);
      if (signal !== undefined) {
        signal.addEventListener("abort", onAbort, { once: true });
      }
      if (deadline !== undefined) {
        const left = deadline - performance.now();
        timer = setTimeout(() => {
          cleanup();
          reject(waitTimeout());
        }, Math.max(0, left));
      }
    });
  }

  private notifyRename(): void {
    for (const wake of this.renameWaiters.splice(0)) {
      wake();
    }
  }

  private waitRename(): Promise<void> {
    return new Promise<void>((resolve) => {
      this.renameWaiters.push(resolve);
    });
  }

  private async waitForRename(): Promise<boolean> {
    while (!this.stop.signal.aborted) {
      if (this.name !== this.refusedName) {
        return true;
      }
      const stop = stopSignal(this.stop.signal);
      try {
        await Promise.race([this.waitRename(), stop.promise]);
      } finally {
        stop.cancel();
      }
    }
    return false;
  }

  private refusedOrRenamed(err: PeersError): boolean {
    if (this.closed) {
      return false;
    }
    if (this.name !== this.refusedName) {
      return true;
    }
    this.setState({ ...emptyState("refused"), err });
    return false;
  }

  private sessionBound(): boolean {
    return this.opts.session !== undefined;
  }

  private currentRegistration(): Registration | undefined {
    const registration = this.registration;
    if (
      registration === undefined ||
      !registration.active ||
      !registration.registered ||
      this.currentState.phase !== "registered"
    ) {
      return undefined;
    }
    return registration;
  }

  private requireRegistered(): Registration {
    const registration = this.currentRegistration();
    if (registration === undefined) {
      throw notRegistered();
    }
    return registration;
  }

  private sendNotMade(options: CallOptions): PeersError | undefined {
    if (options.signal?.aborted === true) {
      return sendNotMade(signalCause(options.signal.reason), options.signal.reason);
    }
    if (options.timeoutMs !== undefined && options.timeoutMs <= 0) {
      return sendNotMade("the timeout ended before the request was written");
    }
    return undefined;
  }

  private listingNotMade(options: CallOptions): PeersError | undefined {
    if (options.signal?.aborted === true) {
      return listingNotMade(signalCause(options.signal.reason), options.signal.reason);
    }
    if (options.timeoutMs !== undefined && options.timeoutMs <= 0) {
      return listingNotMade("the timeout ended before the request was written");
    }
    return undefined;
  }

  private sendFailure(error: unknown, options: CallOptions): unknown {
    const mapped = brokerErrorFrom(error);
    if (mapped instanceof PeersError) {
      return mapped;
    }
    if (options.signal?.aborted === true) {
      return deliveryUnknown(signalCause(options.signal.reason));
    }
    if (error instanceof ConnectError) {
      switch (error.code) {
        case ConnectCode.Unavailable:
        case ConnectCode.Unknown:
        case ConnectCode.DeadlineExceeded:
        case ConnectCode.Canceled:
          return deliveryUnknown(connectCause(error));
        default:
          return error;
      }
    }
    return deliveryUnknown(causeText(error));
  }

  private joinTopicCall(
    request: JoinTopicRequest,
    options?: CallOptions,
  ): Promise<JoinTopicResponse> {
    const registration = this.currentRegistration();
    if (registration === undefined) {
      return Promise.reject(notRegistered());
    }
    const withId = create(JoinTopicRequestSchema, {
      agentId: registration.agentId,
      name: request.name,
      isPublic: request.isPublic,
      description: request.description,
    });
    return registration.client.joinTopic(withId, withRpcTimeout(options));
  }

  private leaveTopicCall(
    request: LeaveTopicRequest,
    options?: CallOptions,
  ): Promise<LeaveTopicResponse> {
    const registration = this.currentRegistration();
    if (registration === undefined) {
      return Promise.reject(notRegistered());
    }
    const withId = create(LeaveTopicRequestSchema, {
      agentId: registration.agentId,
      name: request.name,
    });
    return registration.client.leaveTopic(withId, withRpcTimeout(options));
  }

  private async recordIncoming(message: Message): Promise<void> {
    await this.appendRecord({
      dir: "incoming",
      at: new Date(),
      id: message.id,
      peer: message.from,
      text: message.text,
      result: "",
    });
  }

  private async recordOutgoing(
    at: Date,
    to: string,
    text: string,
    error: unknown,
  ): Promise<void> {
    const result: StoredRecord["result"] =
      error === undefined ? "sent" : error instanceof DeliveryUnknownError ? "unknown" : "not_sent";
    await this.appendRecord({
      dir: "outgoing",
      at,
      id: "",
      peer: to,
      text,
      result,
      ...(error === undefined ? {} : { err: error }),
    });
  }

  private async appendRecord(record: StoredRecord): Promise<void> {
    const store = this.store;
    if (store === undefined) {
      return;
    }
    try {
      await this.storeQueue.run(() => store.appendRecord(record));
    } catch (error) {
      this.logger.warn("recording a message failed", { error });
    }
  }

  /** Queues one file event for the program's handler, run one at a time. */
  private queueFileEvent(kind: FileEventKind, transfer: Transfer, notice: string): void {
    const handler = this.opts.fileHandler;
    if (handler === undefined) {
      return;
    }
    this.fileEvents.push({ kind, transfer, notice });
    if (this.fileEventRunning) {
      return;
    }
    this.fileEventRunning = true;
    void this.runFileEvents(handler);
  }

  private async runFileEvents(handler: FileHandler): Promise<void> {
    try {
      while (this.fileEvents.length > 0) {
        const event = this.fileEvents.shift() as FileEvent;
        try {
          await handler(event, this.stop.signal);
        } catch (error) {
          this.logger.error("fileHandler threw", { error });
        }
      }
    } finally {
      this.fileEventRunning = false;
    }
  }

  /**
   * Reports a file security event to the Broker and resolves once it has
   * answered or failed; a failure is logged at warn.
   */
  private reportSecurity(
    kind: AuditEventKind,
    detail: string,
    offerId: string,
  ): Promise<void> {
    const registration = this.currentRegistration();
    if (registration === undefined) {
      return Promise.resolve();
    }
    return registration.client
      .reportFileEvent(
        {
          agentId: registration.agentId,
          kind,
          detail,
          offerId,
        },
        { timeoutMs: rpcTimeoutMs(FILE_EVENT_REPORT_BOUND_MS) },
      )
      .then(
        () => undefined,
        (error: unknown) => {
          this.logger.warn("file event report failed", { error });
        },
      );
  }

  private safeCallback(name: string, callback: () => void): void {
    try {
      callback();
    } catch (error) {
      this.logger.error(`${name} threw`, { error });
    }
  }
}

class FrameWriter {
  private readonly queue: AgentUpInit[] = [];
  private readonly waiters: ((result: IteratorResult<AgentUpInit>) => void)[] = [];
  private stopped = false;
  private drainedResolve: (() => void) | undefined;
  readonly drained: Promise<void>;
  readonly frames: AsyncIterable<AgentUpInit>;

  constructor() {
    this.drained = new Promise<void>((resolve) => {
      this.drainedResolve = resolve;
    });
    this.frames = {
      [Symbol.asyncIterator]: () => ({
        next: () => this.next(),
        return: () => {
          this.end();
          return Promise.resolve({ value: undefined, done: true });
        },
        throw: (error: unknown) => {
          this.end();
          return Promise.reject(error);
        },
      }),
    };
  }

  push(frame: AgentUpInit): void {
    if (this.stopped) {
      return;
    }
    const waiter = this.waiters.shift();
    if (waiter !== undefined) {
      waiter({ value: frame, done: false });
      return;
    }
    this.queue.push(frame);
  }

  end(): void {
    if (this.stopped) {
      return;
    }
    this.stopped = true;
    for (const waiter of this.waiters.splice(0)) {
      waiter({ value: undefined, done: true });
    }
    this.resolveDrained();
  }

  private next(): Promise<IteratorResult<AgentUpInit>> {
    const frame = this.queue.shift();
    if (frame !== undefined) {
      return Promise.resolve({ value: frame, done: false });
    }
    if (this.stopped) {
      this.resolveDrained();
      return Promise.resolve({ value: undefined, done: true });
    }
    return new Promise((resolve) => this.waiters.push(resolve));
  }

  private resolveDrained(): void {
    if (this.queue.length === 0) {
      this.drainedResolve?.();
    }
  }
}

function emptyState(phase: Phase): State {
  return {
    phase,
    agentId: "",
    address: "",
    uniqueAddress: "",
    senderField: "",
    autoJoin: false,
    sessionScanInterval: 0,
  };
}

function stateEqual(left: State, right: State): boolean {
  return (
    left.phase === right.phase &&
    left.agentId === right.agentId &&
    left.address === right.address &&
    left.uniqueAddress === right.uniqueAddress &&
    left.senderField === right.senderField &&
    left.autoJoin === right.autoJoin &&
    left.sessionScanInterval === right.sessionScanInterval &&
    errorEqual(left.err, right.err)
  );
}

function errorEqual(left: PeersError | undefined, right: PeersError | undefined): boolean {
  if (left === undefined || right === undefined) {
    return left === right;
  }
  if (left instanceof BrokerUnavailableError) {
    return (
      right instanceof BrokerUnavailableError &&
      left.phase === right.phase &&
      left.detail === right.detail &&
      left.remedy === right.remedy
    );
  }
  if (left instanceof VersionMismatchError) {
    return (
      right instanceof VersionMismatchError &&
      left.code === right.code &&
      left.text === right.text &&
      errorEqual(left.unavailable, right.unavailable)
    );
  }
  if (left instanceof BrokerError) {
    return (
      right instanceof BrokerError &&
      left.constructor === right.constructor &&
      left.code === right.code &&
      left.reason === right.reason &&
      left.text === right.text &&
      left.broker === right.broker &&
      left.relayReason === right.relayReason
    );
  }
  return left.constructor === right.constructor && left.message === right.message;
}

function nextBackoff(previous: number): number {
  if (previous <= 0) {
    return REGISTRATION_BACKOFF_INITIAL_MS;
  }
  return Math.min(previous * 2, REGISTRATION_BACKOFF_MAX_MS);
}

/** The error of a `waitRegistered` call whose own deadline ended. */
function waitTimeout(): DOMException {
  return new DOMException("the agent is not registered yet", "TimeoutError");
}

function noDefaultTopic(): InvalidArgumentError {
  return new InvalidArgumentError({
    code: Code.InvalidArgument,
    text: NO_DEFAULT_TOPIC_TEXT,
  });
}

function invalidArgument(text: string): InvalidArgumentError {
  return new InvalidArgumentError({ code: Code.InvalidArgument, text });
}

function sessionFailedError(cause: unknown): InvalidArgumentError {
  const text = SESSION_FAILED_TEXT.replace("{cause}", () => causeText(cause));
  const error = new InvalidArgumentError({ code: Code.InvalidArgument, text });
  (error as Error & { cause?: unknown }).cause = cause;
  return error;
}

function isSessionReport(value: unknown): value is SessionReport {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    "pid" in value &&
    "startedAt" in value &&
    "sessionId" in value
  );
}

function snapshotSessionReport(report: SessionReport): SessionReport {
  return {
    pid: report.pid,
    startedAt: report.startedAt,
    sessionId: report.sessionId,
    ...(report.continuedFrom === undefined
      ? {}
      : { continuedFrom: report.continuedFrom }),
  };
}

function sendNotMade(cause: string, reason?: unknown): PeersError {
  const text = SEND_NOT_MADE_TEXT.replace("{cause}", () => cause);
  return reason === undefined ? new PeersError(text) : new PeersError(text, { cause: reason });
}

function listingNotMade(cause: string, reason?: unknown): PeersError {
  const text = LISTING_NOT_MADE_TEXT.replace("{cause}", () => cause);
  return reason === undefined ? new PeersError(text) : new PeersError(text, { cause: reason });
}

function asPeersError(error: unknown): PeersError {
  return error instanceof PeersError ? error : new PeersError(causeText(error));
}

function remaining(deadline: number | undefined): number | undefined {
  return deadline === undefined ? undefined : rpcTimeoutMs(deadline - performance.now());
}

function withRpcTimeout(options: CallOptions | undefined): CallOptions | undefined {
  if (options === undefined) {
    return undefined;
  }
  return { ...options, timeoutMs: rpcTimeoutMs(options.timeoutMs) };
}

function causeText(value: unknown): string {
  try {
    if (value instanceof Error) {
      return value.message;
    }
    return String(value);
  } catch {
    return typeof value;
  }
}

function sessionCallSignal(stop: AbortSignal): {
  readonly signal: AbortSignal;
  release(): void;
} {
  const controller = new AbortController();
  const onAbort = (): void => {
    controller.abort(stop.reason);
  };
  if (stop.aborted) {
    controller.abort(stop.reason);
  } else {
    stop.addEventListener("abort", onAbort, { once: true });
  }
  return {
    signal: controller.signal,
    release: () => {
      stop.removeEventListener("abort", onAbort);
    },
  };
}

/** Whether `error` is the client's own close, which ends an agent without a state. */
function isClientClosed(error: unknown): boolean {
  return error instanceof PeersError && error.message === CLIENT_CLOSED_TEXT;
}

function connectCause(error: ConnectError): string {
  return error.rawMessage === "" ? error.message : error.rawMessage;
}

function signalCause(reason: unknown): string {
  if (reason instanceof Error) {
    return reason.message;
  }
  if (reason === undefined) {
    return "the call was aborted";
  }
  return String(reason);
}

function sleepUnlessAborted(milliseconds: number, signal: AbortSignal): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason);
      return;
    }
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, milliseconds);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

function stopSignal(signal: AbortSignal): {
  readonly promise: Promise<StopResult>;
  cancel(): void;
} {
  let listener: (() => void) | undefined;
  const promise = new Promise<StopResult>((resolve) => {
    if (signal.aborted) {
      resolve({ kind: "stop" });
      return;
    }
    listener = () => resolve({ kind: "stop" });
    signal.addEventListener("abort", listener, { once: true });
  });
  return {
    promise,
    cancel: () => {
      if (listener !== undefined) {
        signal.removeEventListener("abort", listener);
      }
    },
  };
}

async function raceRead(
  pending: Promise<IteratorResult<AgentDown>>,
  signal: AbortSignal,
): Promise<ReadResult> {
  const stop = stopSignal(signal);
  try {
    return await Promise.race([
      pending.then(
        (result) => ({ kind: "read" as const, result }),
        (error: unknown) => ({ kind: "read-error" as const, error }),
      ),
      stop.promise,
    ]);
  } finally {
    stop.cancel();
  }
}

async function raceClose(
  pending: Promise<IteratorResult<AgentDown>>,
  finished: Promise<void>,
): Promise<CloseResult> {
  return Promise.race([
    pending.then(
      (result) => ({ kind: "read" as const, result }),
      (error: unknown) => ({ kind: "read-error" as const, error }),
    ),
    finished.then(() => ({ kind: "done" as const })),
  ]);
}

function nextImmediate(): Promise<void> {
  return new Promise<void>((resolve) => setImmediate(resolve));
}

async function settleWrites(writer: FrameWriter): Promise<void> {
  await Promise.race([writer.drained, nextImmediate()]);
  await nextImmediate();
}
