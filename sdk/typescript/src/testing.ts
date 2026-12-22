/**
 * A fake Local server for a program's own tests.
 *
 * A test starts it with {@link FakeBroker.start}, passes its `socketPath` to the
 * client, answers registrations with {@link FakeBroker.nextAgent}, and sets a
 * handler for each unary call it wants answered. The server runs in the test's
 * own process, so the account check accepts it.
 *
 * It is part of the package's unstable API and is not loaded by the package's
 * entry point.
 */

import { createHash, randomUUID } from "node:crypto";
import { chmod, mkdtemp, rm, unlink } from "node:fs/promises";
import {
  createServer,
  type Http2Server,
  type ServerHttp2Session,
} from "node:http2";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

import { create, type DescMessage, type Message, type MessageInitShape } from "@bufbuild/protobuf";
import { DurationSchema, type Duration } from "@bufbuild/protobuf/wkt";
import {
  Code,
  ConnectError,
  type HandlerContext,
  type ServiceImpl,
} from "@connectrpc/connect";
import { connectNodeAdapter } from "@connectrpc/connect-node";

import {
  AddPeerResponseSchema,
  AgentChangedEventSchema,
  AgentDownSchema,
  AuditEventSchema,
  ConnectResponseSchema,
  CreatePairingKeyResponseSchema,
  DeliverySchema,
  DisconnectResponseSchema,
  ErrorCode,
  ErrorDetailSchema,
  ExportCardResponseSchema,
  FileAcceptSchema,
  FileEventResponseSchema,
  FileMessageSchema,
  FilePolicySchema,
  GetConfigResponseSchema,
  HelloResponseSchema,
  JoinTopicResponseSchema,
  LeaveTopicResponseSchema,
  ListAgentsResponseSchema,
  ListBrokersResponseSchema,
  ListTopicsResponseSchema,
  Local,
  RedialResponseSchema,
  ReportFileProgressResponseSchema,
  SendResponseSchema,
  SetConfigResponseSchema,
  StatusResponseSchema,
  TransferDownSchema,
  TransferPath,
  UpdateStatusResponseSchema,
  type AddPeerRequest,
  type AgentUp,
  type AuditRequest,
  type ConnectRequest,
  type CreatePairingKeyRequest,
  type DisconnectRequest,
  type ExportCardRequest,
  type FileEventRequest,
  type FilePolicy,
  type FilePolicyRequest,
  type GetConfigRequest,
  type HelloRequest,
  type JoinTopicRequest,
  type LeaveTopicRequest,
  type ListAgentsRequest,
  type ListBrokersRequest,
  type ListTopicsRequest,
  type NotRegisteredReason,
  type RedialRequest,
  type ReportFileProgressRequest,
  type SendRequest,
  type SessionReport as SessionReportMessage,
  type SessionValueSchema,
  type SetConfigRequest,
  type StatusRequest,
  type TransferUp,
  type UpdateStatusRequest,
} from "./gen/pkg/peers/localpb/local_pb.js";

/** The local interface protocol version, localpb.ProtocolVersion. */
const PROTOCOL_VERSION = 1;

/** The longest Unix socket path, in bytes, that binds on both Linux and macOS. */
const MAX_SOCKET_PATH = 103;

/** The longest file name a caller may join to a socket directory. */
const MAX_SOCKET_NAME = 24;

/** The longest directory path that leaves room for a separator and the name. */
const MAX_SOCKET_DIR_LEN = MAX_SOCKET_PATH - 1 - MAX_SOCKET_NAME;

/** The socket file name inside the directory the fake serves from. */
const SOCKET_NAME = "broker.sock";

/**
 * Creates a private directory (mode 0700) whose path leaves room for a
 * 24-byte socket name within a Unix socket path. It is created under `base`,
 * or under `/tmp` when that directory does not fit or cannot be created, and
 * the caller removes it.
 */
export async function socketDir(base: string = tmpdir()): Promise<string> {
  try {
    return await createSocketDir(base);
  } catch (first) {
    try {
      return await createSocketDir("/tmp");
    } catch (second) {
      throw new Error(
        `peerstest: no temporary directory fits a Unix socket path: ${base}: ${String(first)}; /tmp: ${String(second)}`,
        { cause: second },
      );
    }
  }
}

async function createSocketDir(base: string): Promise<string> {
  const directory = resolve(await mkdtemp(join(base, "peerstest-")));
  if (directory.length > MAX_SOCKET_DIR_LEN) {
    await rm(directory, { recursive: true, force: true });
    throw new Error(
      `temporary directory ${directory} is ${directory.length} bytes, over the ${MAX_SOCKET_DIR_LEN}-byte limit`,
    );
  }
  await chmod(directory, 0o700);
  return directory;
}

/** One recorded request, in arrival order. */
export interface Call {
  /** The RPC name. */
  readonly method: string;
  /** The request message as received, or the first frame of a RegisterAgent stream. */
  readonly request: Message;
  /** The request's remaining deadline in milliseconds; absent when it carried none. */
  readonly timeoutMs?: number;
}

type Handler<Request, ResponseSchema extends DescMessage> = (
  request: Request,
) => MessageInitShape<ResponseSchema> | Promise<MessageInitShape<ResponseSchema>>;

/**
 * Serves one Transfer stream: the frames the caller sends and the frames to
 * answer with. {@link transferSplice} returns one that relays two agents'
 * streams to each other.
 */
export type TransferHandler = (
  requests: AsyncIterable<TransferUp>,
  context: HandlerContext,
) => AsyncIterable<MessageInitShape<typeof TransferDownSchema>>;

/**
 * Optional per-RPC behaviour. An unset method answers Unimplemented, except
 * `hello`, which answers the SDK's protocol version.
 */
export interface Handlers {
  /** Answers Hello. */
  hello?: Handler<HelloRequest, typeof HelloResponseSchema>;
  /** Answers ListAgents. */
  listAgents?: Handler<ListAgentsRequest, typeof ListAgentsResponseSchema>;
  /** Answers Send. */
  send?: Handler<SendRequest, typeof SendResponseSchema>;
  /** Answers JoinTopic. */
  joinTopic?: Handler<JoinTopicRequest, typeof JoinTopicResponseSchema>;
  /** Answers LeaveTopic. */
  leaveTopic?: Handler<LeaveTopicRequest, typeof LeaveTopicResponseSchema>;
  /** Answers ListTopics. */
  listTopics?: Handler<ListTopicsRequest, typeof ListTopicsResponseSchema>;
  /** Answers ListBrokers. */
  listBrokers?: Handler<ListBrokersRequest, typeof ListBrokersResponseSchema>;
  /** Answers Connect. */
  connect?: Handler<ConnectRequest, typeof ConnectResponseSchema>;
  /** Answers Redial. */
  redial?: Handler<RedialRequest, typeof RedialResponseSchema>;
  /** Answers Disconnect. */
  disconnect?: Handler<DisconnectRequest, typeof DisconnectResponseSchema>;
  /** Answers CreatePairingKey. */
  createPairingKey?: Handler<
    CreatePairingKeyRequest,
    typeof CreatePairingKeyResponseSchema
  >;
  /** Answers ExportCard. */
  exportCard?: Handler<ExportCardRequest, typeof ExportCardResponseSchema>;
  /** Answers AddPeer. */
  addPeer?: Handler<AddPeerRequest, typeof AddPeerResponseSchema>;
  /** Answers GetConfig. */
  getConfig?: Handler<GetConfigRequest, typeof GetConfigResponseSchema>;
  /** Answers SetConfig. */
  setConfig?: Handler<SetConfigRequest, typeof SetConfigResponseSchema>;
  /** Answers Status. */
  status?: Handler<StatusRequest, typeof StatusResponseSchema>;
  /** Answers UpdateStatus. */
  updateStatus?: Handler<UpdateStatusRequest, typeof UpdateStatusResponseSchema>;
  /** Answers GetFilePolicy. */
  getFilePolicy?: Handler<FilePolicyRequest, typeof FilePolicySchema>;
  /** Answers ReportFileEvent. */
  reportFileEvent?: Handler<FileEventRequest, typeof FileEventResponseSchema>;
  /** Answers ReportFileProgress. */
  reportFileProgress?: Handler<ReportFileProgressRequest, typeof ReportFileProgressResponseSchema>;
  /**
   * Serves Audit, writing the events the test wants. The server ends the stream
   * when the iterable ends.
   */
  audit?: (
    request: AuditRequest,
    context: HandlerContext,
  ) => AsyncIterable<MessageInitShape<typeof AuditEventSchema>>;
  /**
   * Serves Transfer. The server ends the stream when the iterable ends or it
   * throws. {@link transferSplice} returns a handler that relays two agents'
   * streams to each other.
   */
  transfer?: TransferHandler;
}

interface AgentWaiter {
  resolve(conn: FakeAgentConn): void;
  reject(reason: unknown): void;
}

const ABORTED = Symbol("aborted");

function abortPromise(signal: AbortSignal): Promise<typeof ABORTED> {
  return new Promise((resolveAbort) => {
    if (signal.aborted) {
      resolveAbort(ABORTED);
      return;
    }
    signal.addEventListener("abort", () => resolveAbort(ABORTED), { once: true });
  });
}

type DownItem =
  | { readonly kind: "frame"; readonly frame: MessageInitShape<typeof AgentDownSchema> }
  | { readonly kind: "error"; readonly error: ConnectError };

/** A fake Broker serving the local interface on a Unix socket. */
export class FakeBroker {
  private directory: string | undefined;
  private server: Http2Server | undefined;
  private stopping = false;
  private readonly sessions = new Set<ServerHttp2Session>();
  private readonly recorded: Call[] = [];
  private readonly agents = new Set<FakeAgentConn>();
  private readonly ready: FakeAgentConn[] = [];
  private readonly waiters: AgentWaiter[] = [];
  private openAgentStreams = 0;
  private deliverySeq = 0;
  private readonly handledFileMessages = new Set<string>();
  private readonly relayedOffers = new Map<
    string,
    { from: string; to: string; state: "offered" | "accepted" | "declined" }
  >();

  /** The handlers this server answers with; a test may replace one after start. */
  readonly handlers: Handlers;

  private constructor(handlers: Handlers) {
    this.handlers = handlers;
  }

  /** Starts a server that answers with `handlers` and listens on a fresh socket. */
  static async start(handlers: Handlers = {}): Promise<FakeBroker> {
    const broker = new FakeBroker(handlers);
    broker.directory = await socketDir();
    try {
      await broker.serve();
    } catch (error) {
      const directory = broker.directory;
      broker.directory = undefined;
      await rm(directory, { recursive: true, force: true });
      throw error;
    }
    return broker;
  }

  /** The socket path the server listens on; throws before the server starts. */
  get socketPath(): string {
    if (this.directory === undefined) {
      throw new Error("the fake Broker is not started");
    }
    return join(this.directory, SOCKET_NAME);
  }

  /** Every request received so far, in arrival order. */
  get calls(): readonly Call[] {
    return [...this.recorded];
  }

  /**
   * The number of RegisterAgent streams currently open, including one whose
   * first frame has not arrived.
   */
  get agentStreams(): number {
    return this.openAgentStreams;
  }

  /**
   * The next RegisterAgent stream whose first frame has arrived, in arrival
   * order. Rejects with Unavailable once the server stops.
   */
  nextAgent(): Promise<FakeAgentConn> {
    const ready = this.ready.shift();
    if (ready !== undefined) {
      return Promise.resolve(ready);
    }
    if (this.server === undefined) {
      return Promise.reject(
        new ConnectError("peerstest: server stopped", Code.Unavailable),
      );
    }
    return new Promise((resolveAgent, reject) => {
      this.waiters.push({ resolve: resolveAgent, reject });
    });
  }

  /**
   * Ends every open RegisterAgent stream, stops listening and removes the
   * socket file; the directory stays, so restart() can serve on the same path.
   */
  async stop(): Promise<void> {
    const server = this.server;
    if (server === undefined) {
      return;
    }
    this.server = undefined;
    this.stopping = true;
    const stopped = new ConnectError("peerstest: server stopped", Code.Unavailable);
    for (const waiter of this.waiters.splice(0)) {
      waiter.reject(stopped);
    }
    this.ready.length = 0;
    const closed = new Promise<void>((resolveClosed) => {
      server.close(() => resolveClosed());
    });
    for (const conn of [...this.agents]) {
      conn.end();
    }
    for (const session of [...this.sessions]) {
      session.destroy();
    }
    await closed;
    this.stopping = false;
    await unlink(this.socketPath).catch(ignoreMissing);
  }

  /** Stops like stop() and serves again on the same path with the same handlers. */
  async restart(): Promise<void> {
    await this.stop();
    await this.serve();
  }

  /** Stops the server and removes its socket directory. */
  async close(): Promise<void> {
    await this.stop();
    const directory = this.directory;
    if (directory === undefined) {
      return;
    }
    this.directory = undefined;
    await rm(directory, { recursive: true, force: true });
  }

  /**
   * Installs a `send` handler that delivers a file message to the attached
   * agent whose address the request names, with the sender's unique address
   * and `sender_allowed` set, and answers `not_found` when no agent has it.
   * A text send is answered by the previous handler, or with success.
   */
  relayFiles(options: { keepDirectCopy?: boolean } = {}): void {
    const previous = this.handlers.send;
    this.handlers.send = async (request) => {
      if (request.file === undefined) {
        return previous === undefined ? {} : previous(request);
      }
      const key = `${request.agentId}\u0000${request.messageId}`;
      // A repeated message id is answered with its stored outcome before the
      // target is looked up, as the Broker does.
      if (request.messageId !== "" && this.handledFileMessages.has(key)) {
        return {};
      }
      const kind = request.file.kind.case;
      const offerId = request.file.offerId;
      const sender = [...this.agents].find((conn) => conn.agentId === request.agentId);
      const senderAddress = sender?.uniqueAddress ?? sender?.displayAddress ?? "";
      if (kind !== "offer") {
        const offer = this.relayedOffers.get(offerId);
        // An accept or decline comes from the receiver to the sender; content
        // comes from the sender to the receiver; a result comes from either
        // side to the other, so its destination follows its sender.
        let expected: string | undefined;
        if (kind === "accept" || kind === "decline") {
          expected = offer?.from;
        } else if (kind === "content") {
          expected = offer?.to;
        } else {
          expected = senderAddress === offer?.from ? offer?.to : offer?.from;
        }
        if (offer === undefined || request.toAddress !== expected) {
          throw ErrorStatus(
            ErrorCode.INVALID_ARGUMENT,
            `no offer ${offerId} for ${request.toAddress}`,
          );
        }
        if (kind === "accept" || kind === "decline") {
          if (offer.state !== "offered") {
            throw ErrorStatus(ErrorCode.INVALID_ARGUMENT, `offer ${offerId} is ${offer.state}`);
          }
          // The entry moves when its answer starts being handed on.
          offer.state = kind === "accept" ? "accepted" : "declined";
        }
      }
      const target = [...this.agents].find((conn) => conn.hasAddress(request.toAddress));
      if (target === undefined) {
        throw ErrorStatus(ErrorCode.NOT_FOUND, `no such agent ${request.toAddress}`);
      }
      if (request.messageId !== "") {
        this.handledFileMessages.add(key);
      }
      if (kind === "offer") {
        // The offer is recorded before it is sent, so an answer that arrives
        // while the send is in flight finds it.
        this.relayedOffers.set(offerId, {
          from: senderAddress,
          to: request.toAddress,
          state: "offered",
        });
      }
      this.deliverySeq += 1;
      const deliveryId = BigInt(this.deliverySeq);
      // A local direct-copy block is local-only; this fake Broker stands in for
      // one whose parties are ineligible unless a test asks to keep it.
      let deliveredFile = request.file;
      if (
        options.keepDirectCopy !== true &&
        deliveredFile.kind.case === "accept" &&
        deliveredFile.kind.value.localDirectCopy !== undefined
      ) {
        deliveredFile = create(FileMessageSchema, {
          offerId: deliveredFile.offerId,
          kind: {
            case: "accept",
            value: create(FileAcceptSchema, {
              token: deliveredFile.kind.value.token,
              key: deliveredFile.kind.value.key,
            }),
          },
        });
      }
      await target.deliver({
        deliveryId,
        messageId: request.messageId === "" ? randomUUID() : request.messageId,
        sender: sender?.displayAddress ?? "",
        text: "",
        timeLimitMs: 30_000,
        file: deliveredFile,
        senderUniqueAddress: senderAddress,
        senderAllowed: kind === "offer",
      });
      // The send is answered only after the target reported the delivery.
      await target.waitDeliveryReport(deliveryId);
      return {};
    };
  }


  /** @internal */
  agentStarted(conn: FakeAgentConn): void {
    this.record("RegisterAgent", conn.first);
    if (this.stopping) {
      conn.end();
      return;
    }
    this.agents.add(conn);
    const waiter = this.waiters.shift();
    if (waiter === undefined) {
      this.ready.push(conn);
    } else {
      waiter.resolve(conn);
    }
  }

  /** @internal */
  agentFinished(conn: FakeAgentConn): void {
    this.agents.delete(conn);
    conn.finish();
  }

  private record(method: string, request: Message, timeoutMs?: number): void {
    this.recorded.push({ method, request, ...(timeoutMs === undefined ? {} : { timeoutMs }) });
  }

  private async serve(): Promise<void> {
    const server = createServer(
      connectNodeAdapter({
        routes: (router) => {
          router.service(Local, this.implementation());
        },
      }),
    );
    server.on("session", (session) => {
      this.sessions.add(session);
      session.on("close", () => this.sessions.delete(session));
    });
    this.server = server;
    await new Promise<void>((resolveListening, reject) => {
      const onError = (error: Error) => {
        reject(error);
      };
      server.once("error", onError);
      server.listen(this.socketPath, () => {
        server.off("error", onError);
        resolveListening();
      });
    });
  }

  private implementation(): ServiceImpl<typeof Local> {
    return {
      hello: (request, context) =>
        this.answer<typeof HelloResponseSchema>("Hello", "hello", request, context),
      listAgents: (request, context) =>
        this.answer<typeof ListAgentsResponseSchema>("ListAgents", "listAgents", request, context),
      send: (request, context) =>
        this.answer<typeof SendResponseSchema>("Send", "send", request, context),
      joinTopic: (request, context) =>
        this.answer<typeof JoinTopicResponseSchema>("JoinTopic", "joinTopic", request, context),
      leaveTopic: (request, context) =>
        this.answer<typeof LeaveTopicResponseSchema>("LeaveTopic", "leaveTopic", request, context),
      listTopics: (request, context) =>
        this.answer<typeof ListTopicsResponseSchema>("ListTopics", "listTopics", request, context),
      listBrokers: (request, context) =>
        this.answer<typeof ListBrokersResponseSchema>(
          "ListBrokers",
          "listBrokers",
          request,
          context,
        ),
      connect: (request, context) =>
        this.answer<typeof ConnectResponseSchema>("Connect", "connect", request, context),
      redial: (request, context) =>
        this.answer<typeof RedialResponseSchema>("Redial", "redial", request, context),
      disconnect: (request, context) =>
        this.answer<typeof DisconnectResponseSchema>("Disconnect", "disconnect", request, context),
      createPairingKey: (request, context) =>
        this.answer<typeof CreatePairingKeyResponseSchema>(
          "CreatePairingKey",
          "createPairingKey",
          request,
          context,
        ),
      exportCard: (request, context) =>
        this.answer<typeof ExportCardResponseSchema>(
          "ExportCard",
          "exportCard",
          request,
          context,
        ),
      addPeer: (request, context) =>
        this.answer<typeof AddPeerResponseSchema>(
          "AddPeer",
          "addPeer",
          request,
          context,
        ),
      getConfig: (request, context) =>
        this.answer<typeof GetConfigResponseSchema>("GetConfig", "getConfig", request, context),
      setConfig: (request, context) =>
        this.answer<typeof SetConfigResponseSchema>("SetConfig", "setConfig", request, context),
      status: (request, context) =>
        this.answer<typeof StatusResponseSchema>("Status", "status", request, context),
      updateStatus: (request, context) =>
        this.answer<typeof UpdateStatusResponseSchema>(
          "UpdateStatus",
          "updateStatus",
          request,
          context,
        ),
      registerAgent: (requests, context) => this.registerAgent(requests, context),
      register: () => {
        throw unimplemented("Register");
      },
      audit: (request, context) => this.serveAudit(request, context),
      getFilePolicy: (request, context) =>
        this.answer<typeof FilePolicySchema>(
          "GetFilePolicy",
          "getFilePolicy",
          request,
          context,
        ),
      reportFileEvent: (request, context) =>
        this.answer<typeof FileEventResponseSchema>(
          "ReportFileEvent",
          "reportFileEvent",
          request,
          context,
        ),
      reportFileProgress: (request, context) =>
        this.answer<typeof ReportFileProgressResponseSchema>(
          "ReportFileProgress",
          "reportFileProgress",
          request,
          context,
        ),
      transfer: (requests, context) => this.serveTransfer(requests, context),
    };
  }

  private async answer<ResponseSchema extends DescMessage>(
    method: string,
    key: keyof Handlers,
    request: Message,
    context?: HandlerContext,
  ): Promise<MessageInitShape<ResponseSchema>> {
    this.record(method, request, context?.timeoutMs());
    const handler: unknown = this.handlers[key];
    if (handler === undefined) {
      if (key === "hello") {
        return {
          protocolVersion: PROTOCOL_VERSION,
        } as unknown as MessageInitShape<ResponseSchema>;
      }
      throw unimplemented(method);
    }
    const answer = await (handler as (request: Message) => unknown)(request);
    return (answer ?? {}) as MessageInitShape<ResponseSchema>;
  }

  private registerAgent(
    requests: AsyncIterable<AgentUp>,
    context: HandlerContext,
  ): AsyncIterable<MessageInitShape<typeof AgentDownSchema>> {
    this.openAgentStreams += 1;
    return this.serveAgentStream(requests, context);
  }

  private async *serveAgentStream(
    requests: AsyncIterable<AgentUp>,
    context: HandlerContext,
  ): AsyncGenerator<MessageInitShape<typeof AgentDownSchema>> {
    try {
      const iterator = requests[Symbol.asyncIterator]();
      let first: IteratorResult<AgentUp>;
      try {
        first = await iterator.next();
      } catch {
        return;
      }
      if (first.done) {
        return;
      }
      const conn = new FakeAgentConn(first.value);
      conn.readFrom(iterator);
      this.agentStarted(conn);
      const aborted = abortPromise(context.signal);
      try {
        for (;;) {
          const item = await Promise.race([conn.nextDown(), aborted]);
          if (item === ABORTED) {
            return;
          }
          if (item.kind === "frame") {
            yield item.frame;
            continue;
          }
          throw item.error;
        }
      } finally {
        this.agentFinished(conn);
      }
    } finally {
      this.openAgentStreams -= 1;
    }
  }

  private async *serveAudit(
    request: AuditRequest,
    context: HandlerContext,
  ): AsyncGenerator<MessageInitShape<typeof AuditEventSchema>> {
    const handler = this.handlers.audit;
    if (handler === undefined) {
      throw unimplemented("Audit");
    }
    yield* handler(request, context);
  }

  private serveTransfer(
    requests: AsyncIterable<TransferUp>,
    context: HandlerContext,
  ): AsyncIterable<MessageInitShape<typeof TransferDownSchema>> {
    const handler = this.handlers.transfer;
    if (handler === undefined) {
      return {
        [Symbol.asyncIterator]: () => ({
          next: () => Promise.reject(unimplemented("Transfer")),
        }),
      };
    }
    return handler(requests, context);
  }
}

/** One open RegisterAgent stream, controlled by the test. */
export class FakeAgentConn {
  /** The first frame the client sent, as received. */
  readonly first: AgentUp;
  /** The agent id the test completed the registration with, empty until then. */
  agentId = "";
  /** The display address the test gave the registration, empty until then. */
  displayAddress = "";
  /** The unique address the test gave the registration, empty until then. */
  uniqueAddress = "";
  /** The sender field the test gave the registration, empty until then. */
  senderField = "";
  /** Each session report a Registration or session_report frame carried, in arrival order. */
  readonly sessionReports: SessionReportMessage[] = [];

  private readonly addresses = new Set<string>();
  private readonly reportedDeliveries = new Set<string>();
  private readonly reportWaiters = new Map<string, (() => void)[]>();
  private downItems: DownItem[] = [];
  private downWaiters: ((item: DownItem) => void)[] = [];
  private upItems: AgentUp[] = [];
  private upWaiters: ((frame: AgentUp | null) => void)[] = [];
  private upEnded = false;
  private ended = false;
  private finished = false;

  /** @internal */
  constructor(first: AgentUp) {
    this.first = first;
    if (
      first.event.case === "registration" &&
      first.event.value.session !== undefined
    ) {
      this.sessionReports.push(first.event.value.session);
    }
  }

  /**
   * Returns the next frame the client sent after the first, in order, or null
   * once the client ended its sending side.
   */
  async recv(): Promise<AgentUp | null> {
    const frame = this.upItems.shift();
    if (frame !== undefined) {
      return frame;
    }
    if (this.upEnded) {
      return null;
    }
    return new Promise((resolveFrame) => this.upWaiters.push(resolveFrame));
  }

  /**
   * Sends a registration_complete event. `uniqueAddress` is optional; a test
   * that relays file messages gives it so the other side can address this
   * agent. `senderField` is optional and defaults to the display address
   * followed by `#` and the first 12 hex digits of the digest the default
   * unique address uses. `sessionScanInterval` is optional, in milliseconds;
   * 0 leaves the interval absent and any other value is sent as it is.
   */
  complete(
    agentId: string,
    address: string,
    autoJoin = false,
    uniqueAddress = "",
    senderField = "",
    sessionScanInterval = 0,
  ): Promise<void> {
    const digest = createHash("sha256").update(agentId).digest("hex");
    const name = address.split("@")[0] ?? address;
    const unique = uniqueAddress !== "" ? uniqueAddress : `${name} [${digest.slice(0, 6)}]@${digest}`;
    const sender = senderField !== "" ? senderField : `${address}#${digest.slice(0, 12)}`;
    const interval =
      sessionScanInterval === 0
        ? undefined
        : durationFromMilliseconds(sessionScanInterval);
    this.agentId = agentId;
    this.displayAddress = address;
    this.uniqueAddress = unique;
    this.senderField = sender;
    this.addAddress(address);
    this.addAddress(unique);
    return this.write({
      event: {
        case: "registrationComplete",
        value: {
          agentId,
          agentAddress: address,
          agentUniqueAddress: unique,
          agentSenderField: sender,
          autoJoin,
          ...(interval === undefined ? {} : { sessionScanInterval: interval }),
        },
      },
    });
  }

  /** Reports whether this agent answers to the address. */
  hasAddress(address: string): boolean {
    return this.addresses.has(address);
  }

  /** Sends a not_registered event. */
  notRegistered(reason: NotRegisteredReason, detail: string): Promise<void> {
    return this.write({
      event: { case: "notRegistered", value: { reason, detail } },
    });
  }

  /** Sends an agent_changed event. */
  changed(event: MessageInitShape<typeof AgentChangedEventSchema>): Promise<void> {
    if (event.agentId !== undefined && event.agentId !== "") {
      this.agentId = event.agentId;
    }
    this.addAddress(event.agentAddress ?? "");
    this.addAddress(event.agentUniqueAddress ?? "");
    if (event.agentAddress !== undefined && event.agentAddress !== "") {
      this.displayAddress = event.agentAddress;
    }
    if (event.agentUniqueAddress !== undefined && event.agentUniqueAddress !== "") {
      this.uniqueAddress = event.agentUniqueAddress;
    }
    if (event.agentSenderField !== undefined && event.agentSenderField !== "") {
      this.senderField = event.agentSenderField;
    }
    return this.write({ event: { case: "agentChanged", value: event } });
  }

  /** Sends a delivery event. */
  deliver(delivery: MessageInitShape<typeof DeliverySchema>): Promise<void> {
    return this.write({ event: { case: "delivery", value: delivery } });
  }

  /** Sends a session_value event with the value the test supplies. */
  sessionValue(value: MessageInitShape<typeof SessionValueSchema>): Promise<void> {
    return this.write({ event: { case: "sessionValue", value } });
  }

  /**
   * Ends the stream with `code` and, when `detail` is given, exactly one
   * ErrorDetail. Safe to call more than once.
   */
  refuse(code: Code, detail?: MessageInitShape<typeof ErrorDetailSchema>): void {
    if (this.ended || this.finished) {
      return;
    }
    const message =
      detail === undefined
        ? "peerstest: register agent stream refused"
        : (detail.message ?? "");
    this.endWith(
      new ConnectError(
        message,
        code,
        undefined,
        detail === undefined ? undefined : [{ desc: ErrorDetailSchema, value: detail }],
      ),
    );
  }

  /** Ends the stream with Unavailable and no ErrorDetail. Safe to call more than once. */
  end(): void {
    if (this.ended || this.finished) {
      return;
    }
    this.endWith(
      new ConnectError(
        "peerstest: server ended the register agent stream",
        Code.Unavailable,
      ),
    );
  }

  /** @internal */
  readFrom(iterator: AsyncIterator<AgentUp>): void {
    void (async () => {
      try {
        for (;;) {
          const next = await iterator.next();
          if (next.done) {
            this.pushUpstream(null);
            return;
          }
          const frame = next.value;
          if (frame.event.case === "sessionReport") {
            this.sessionReports.push(frame.event.value);
          }
          if (frame.event.case === "deliveryReport") {
            this.noteDeliveryReport(frame.event.value.deliveryId);
          }
          this.pushUpstream(frame);
        }
      } catch {
        this.pushUpstream(null);
      }
    })();
  }

  /** @internal */
  nextDown(): Promise<DownItem> {
    const item = this.downItems.shift();
    if (item !== undefined) {
      return Promise.resolve(item);
    }
    return new Promise((resolveItem) => this.downWaiters.push(resolveItem));
  }

  /** @internal */
  finish(): void {
    this.finished = true;
    this.pushUpstream(null);
  }

  /** Resolves once the client reported the delivery's outcome. */
  waitDeliveryReport(deliveryId: bigint): Promise<void> {
    const key = deliveryId.toString();
    if (this.reportedDeliveries.has(key)) {
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      const waiters = this.reportWaiters.get(key) ?? [];
      waiters.push(resolve);
      this.reportWaiters.set(key, waiters);
    });
  }

  private noteDeliveryReport(deliveryId: bigint): void {
    const key = deliveryId.toString();
    this.reportedDeliveries.add(key);
    for (const resolve of this.reportWaiters.get(key) ?? []) {
      resolve();
    }
    this.reportWaiters.delete(key);
  }

  private addAddress(value: string): void {
    if (value !== "") {
      this.addresses.add(value);
    }
  }

  private write(frame: MessageInitShape<typeof AgentDownSchema>): Promise<void> {
    if (this.ended || this.finished) {
      return Promise.reject(
        new ConnectError(
          "peerstest: register agent stream ended",
          Code.Unavailable,
        ),
      );
    }
    const waiter = this.downWaiters.shift();
    if (waiter === undefined) {
      this.downItems.push({ kind: "frame", frame });
    } else {
      waiter({ kind: "frame", frame });
    }
    return Promise.resolve();
  }

  private endWith(error: ConnectError): void {
    this.ended = true;
    const waiter = this.downWaiters.shift();
    if (waiter === undefined) {
      this.downItems.push({ kind: "error", error });
    } else {
      waiter({ kind: "error", error });
    }
  }

  private pushUpstream(frame: AgentUp | null): void {
    if (frame === null) {
      this.upEnded = true;
      for (const waiter of this.upWaiters.splice(0)) {
        waiter(null);
      }
      return;
    }
    const waiter = this.upWaiters.shift();
    if (waiter === undefined) {
      this.upItems.push(frame);
    } else {
      waiter(frame);
    }
  }
}

const brokerStatuses: ReadonlyMap<number, Code> = new Map([
  [ErrorCode.INVALID_ARGUMENT, Code.InvalidArgument],
  [ErrorCode.TOO_LARGE, Code.InvalidArgument],
  [ErrorCode.NOT_FOUND, Code.NotFound],
  [ErrorCode.AMBIGUOUS, Code.FailedPrecondition],
  [ErrorCode.NOT_VISIBLE, Code.FailedPrecondition],
  [ErrorCode.NOT_REGISTERED, Code.FailedPrecondition],
  [ErrorCode.VERSION_MISMATCH, Code.FailedPrecondition],
  [ErrorCode.PAIRING_REJECTED, Code.FailedPrecondition],
  [ErrorCode.BROKER_OFFLINE, Code.FailedPrecondition],
  [ErrorCode.BROKER_DEGRADED, Code.FailedPrecondition],
  [ErrorCode.PERMISSION_DENIED, Code.PermissionDenied],
  [ErrorCode.PEER_UNREACHABLE, Code.Unavailable],
  [ErrorCode.INBOX_UNWRITABLE, Code.Unavailable],
  [ErrorCode.RELAY_FAILED, Code.Unavailable],
  [ErrorCode.DELIVERY_UNKNOWN, Code.Unknown],
  [ErrorCode.QUOTA_EXCEEDED, Code.ResourceExhausted],
  [ErrorCode.INTERNAL, Code.Internal],
  [ErrorCode.CONNECTION_LOST, Code.Unavailable],
  [ErrorCode.REFUSED, Code.FailedPrecondition],
  [ErrorCode.BUSY, Code.ResourceExhausted],
]);

/**
 * Returns the refusal a handler throws for a Broker error code: a ConnectError
 * with the gRPC status Go's `Error.GRPCStatus` gives that code and exactly one
 * ErrorDetail carrying the code and message.
 */
export function ErrorStatus(code: number, message: string): ConnectError {
  return new ConnectError(
    message,
    brokerStatuses.get(code) ?? Code.Internal,
    undefined,
    [{ desc: ErrorDetailSchema, value: { code: code as ErrorCode, message } }],
  );
}

/** The default `files.no_write_dirs` of design-config.md. */
export const DEFAULT_NO_WRITE_DIRS: readonly string[] = [
  "/etc",
  "/usr",
  "/bin",
  "/sbin",
  "/lib",
  "/lib32",
  "/lib64",
  "/boot",
  "/System",
  "/Library",
  "/private/etc",
  "~/.ssh",
  "~/.gnupg",
  "~/.aws",
  "~/.config",
  "~/.local",
  "~/.bashrc.d",
  "~/.zshrc.d",
  "~/.ipython",
  "~/.mozilla",
  "~/.vscode",
  "~/.cursor",
  "~/.peers",
  "~/.claude",
  "~/.codex",
  "~/Library/LaunchAgents",
  ".git",
  ".claude",
  ".github",
  "site-packages",
];

/** The default `files.never_send` of design-config.md. */
export const DEFAULT_NEVER_SEND: readonly string[] = [
  "/proc",
  "/sys",
  "/dev",
  "~/.ssh",
  "~/.gnupg",
  "~/.aws",
  "~/.azure",
  "~/.kube",
  "~/.docker/config.json",
  "~/.config/gcloud",
  "~/.config/gh",
  "~/.config/op",
  "~/.netrc",
  "~/.git-credentials",
  "~/.npmrc",
  "~/.pypirc",
  "~/.cargo/credentials.toml",
  "~/.password-store",
  "~/.local/share/keyrings",
  "~/.peers",
  "~/.claude/.credentials.json",
  "~/.codex/auth.json",
  "/etc/peers",
  "/var/lib/peers",
  "/etc/shadow",
  "/etc/ssh",
];

/** Returns the default file policy of design-config.md's `files.*` keys. */
export function defaultFilePolicy(): FilePolicy {
  return create(FilePolicySchema, {
    receiveDir: "",
    receiveQuotaMib: 10240n,
    minFreeMib: 1024n,
    noWriteDirs: [...DEFAULT_NO_WRITE_DIRS],
    neverSend: [...DEFAULT_NEVER_SEND],
    offerLifetime: create(DurationSchema, { seconds: 1800n, nanos: 0 }),
    resumeWindow: create(DurationSchema, { seconds: 300n, nanos: 0 }),
    stallTimeout: create(DurationSchema, { seconds: 120n, nanos: 0 }),
  });
}

/** Returns a `getFilePolicy` handler that answers `policy`. */
export function filePolicyAnswer(
  policy: FilePolicy,
): Handler<FilePolicyRequest, typeof FilePolicySchema> {
  return () => policy;
}

function durationFromMilliseconds(milliseconds: number): Duration {
  const totalNanos = Math.round(milliseconds * 1_000_000);
  const seconds = Math.trunc(totalNanos / 1_000_000_000);
  const nanos = totalNanos - seconds * 1_000_000_000;
  return create(DurationSchema, { seconds: BigInt(seconds), nanos });
}

function unimplemented(method: string): ConnectError {
  return new ConnectError(
    `peerstest: ${method} not implemented`,
    Code.Unimplemented,
  );
}

type DownFrame = MessageInitShape<typeof TransferDownSchema>;

function openedFrame(): DownFrame {
  return { msg: { case: "opened", value: { path: TransferPath.LOCAL } } };
}

function recordFrame(bytes: Uint8Array): DownFrame {
  return { msg: { case: "record", value: bytes } };
}

function transferEnded(): ConnectError {
  return ErrorStatus(
    ErrorCode.CONNECTION_LOST,
    "the other side of the transfer stream ended",
  );
}

/** Queues the frames of one Transfer stream for its generator to yield. */
class DownQueue {
  private readonly frames: DownFrame[] = [];
  private readonly waiters: {
    resolve: (result: IteratorResult<DownFrame>) => void;
    reject: (error: ConnectError) => void;
  }[] = [];
  private ended = false;
  private failure: ConnectError | undefined;

  push(frame: DownFrame): void {
    if (this.ended) {
      return;
    }
    const waiter = this.waiters.shift();
    if (waiter !== undefined) {
      waiter.resolve({ value: frame, done: false });
    } else {
      this.frames.push(frame);
    }
  }

  close(): void {
    if (this.ended) {
      return;
    }
    this.ended = true;
    for (const waiter of this.waiters.splice(0)) {
      waiter.resolve({ value: undefined, done: true });
    }
  }

  fail(error: ConnectError): void {
    if (this.ended) {
      return;
    }
    this.ended = true;
    this.failure = error;
    for (const waiter of this.waiters.splice(0)) {
      waiter.reject(error);
    }
  }

  next(): Promise<IteratorResult<DownFrame>> {
    const frame = this.frames.shift();
    if (frame !== undefined) {
      return Promise.resolve({ value: frame, done: false });
    }
    if (this.failure !== undefined) {
      return Promise.reject(this.failure);
    }
    if (this.ended) {
      return Promise.resolve({ value: undefined, done: true });
    }
    return new Promise((resolveNext, rejectNext) =>
      this.waiters.push({ resolve: resolveNext, reject: rejectNext }),
    );
  }
}

interface SpliceSide {
  readonly queue: DownQueue;
  readonly backlog: Uint8Array[];
  readonly agentId: string;
  partner?: SpliceSide;
  ended: boolean;
}

/**
 * Returns a `transfer` handler that relays two agents' Transfer streams to each
 * other. The stream whose `TransferOpen` carries an offer id waits for the
 * other agent's stream of that id; once both are open each gets a
 * `TransferOpened` with `TRANSFER_PATH_LOCAL`, records are copied one to one,
 * and when one side ends the other ends with `connection_lost`. It opens no
 * connection and dials nothing.
 */
export function transferSplice(): TransferHandler {
  const waiting = new Map<string, SpliceSide>();
  return (requests) => splice(requests, waiting);
}

async function* splice(
  requests: AsyncIterable<TransferUp>,
  waiting: Map<string, SpliceSide>,
): AsyncGenerator<DownFrame> {
  const iterator = requests[Symbol.asyncIterator]();
  let first: IteratorResult<TransferUp>;
  try {
    first = await iterator.next();
  } catch {
    return;
  }
  if (first.done) {
    return;
  }
  const firstFrame = first.value;
  if (firstFrame.msg.case !== "open") {
    throw ErrorStatus(
      ErrorCode.INVALID_ARGUMENT,
      "the first Transfer message is not a TransferOpen",
    );
  }
  const open = firstFrame.msg.value;
  const side: SpliceSide = {
    queue: new DownQueue(),
    backlog: [],
    agentId: open.agentId,
    ended: false,
  };

  const endLocal = (failure: ConnectError | undefined): void => {
    if (side.ended) {
      return;
    }
    side.ended = true;
    if (side.partner === undefined && waiting.get(open.offerId) === side) {
      waiting.delete(open.offerId);
    }
    const partner = side.partner;
    if (partner !== undefined && !partner.ended) {
      partner.ended = true;
      partner.queue.fail(transferEnded());
    }
    if (failure === undefined) {
      side.queue.close();
    } else {
      side.queue.fail(failure);
    }
  };

  const existing = waiting.get(open.offerId);
  if (existing !== undefined && existing.agentId !== side.agentId) {
    waiting.delete(open.offerId);
    side.partner = existing;
    existing.partner = side;
    existing.queue.push(openedFrame());
    side.queue.push(openedFrame());
    for (const bytes of existing.backlog.splice(0)) {
      side.queue.push(recordFrame(bytes));
    }
    for (const bytes of side.backlog.splice(0)) {
      existing.queue.push(recordFrame(bytes));
    }
  } else {
    waiting.set(open.offerId, side);
  }

  const pump = async (): Promise<void> => {
    for (;;) {
      let result: IteratorResult<TransferUp>;
      try {
        result = await iterator.next();
      } catch {
        endLocal(undefined);
        return;
      }
      if (result.done) {
        endLocal(undefined);
        return;
      }
      const next = result.value;
      if (next.msg.case !== "record") {
        endLocal(
          ErrorStatus(
            ErrorCode.INVALID_ARGUMENT,
            "a Transfer stream sent more than one open",
          ),
        );
        return;
      }
      const partner = side.partner;
      if (partner === undefined) {
        side.backlog.push(next.msg.value);
      } else if (!partner.ended) {
        partner.queue.push(recordFrame(next.msg.value));
      }
    }
  };
  void pump();

  try {
    for (;;) {
      const result = await side.queue.next();
      if (result.done) {
        return;
      }
      yield result.value;
    }
  } finally {
    side.ended = true;
    void iterator.return?.(undefined);
  }
}

function ignoreMissing(error: unknown): void {
  if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
    throw error;
  }
}
