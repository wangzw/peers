import { create, fromBinary, toBinary, type MessageInitShape } from "@bufbuild/protobuf";
import { randomBytes } from "node:crypto";
import { rm } from "node:fs/promises";
import { join } from "node:path";

import { ConnectError } from "@connectrpc/connect";

import {
  DirectTransferGrantSchema,
  DirectTransferHelloSchema,
  ErrorCode,
  TransferDownSchema,
  TransferPath,
  type DirectTransferHello,
  type TransferOpen,
  type TransferUp,
} from "../../src/gen/pkg/peers/localpb/local_pb.js";
import { nativeDirectFunctions, type DirectFunctions } from "../../src/native.js";
import { ErrorStatus, socketDir, type TransferHandler } from "../../src/testing.js";

/** One direct handoff grant the fake Broker answers with. */
export type GrantMode =
  | "ready"
  | "not-ready"
  | "none"
  | "no-fd"
  | "bad-header"
  | "bad-body"
  | "truncated"
  | "partial"
  | "partial-body";

export type Role = "sender" | "receiver";

export interface DirectSession {
  readonly token: Uint8Array;
  readonly offerId: string;
  readonly agentId: string;
  readonly role: Role;
  readonly grant: GrantMode;
  hello?: DirectTransferHello;
}

export interface DirectSide {
  readonly role: Role;
  readonly open: TransferOpen;
  session: DirectSession;
  readonly records: Uint8Array[];
  triggerError(error: ConnectError): void;
  triggerEnd(): void;
  triggerMessage(frame: MessageInitShape<typeof TransferDownSchema>): void;
}

export interface DirectAttempt {
  readonly index: number;
  readonly offerId: string;
  readonly sender?: DirectSide;
  readonly receiver?: DirectSide;
  /** The other end of a single-side attempt's socketpair, if one was kept. */
  readonly peerFd?: number;
}

export interface DirectHandoffOptions {
  readonly roleOf: (open: TransferOpen) => Role;
  /**
   * "pair" waits for both sides' TransferOpen and hands them one socketpair;
   * "single" pairs each open with a quiet socketpair end kept by the fixture.
   */
  readonly mode?: "pair" | "single";
  /** Send TransferOpened LOCAL after TransferHandoff and relay records over it. */
  readonly fallback?: boolean;
  /** Overrides the grant answer by role and one-based attempt index. */
  readonly grant?: GrantMode | ((role: Role, attempt: number) => GrantMode);
  readonly io?: DirectFunctions;
}

interface ControlAction {
  readonly kind: "handoff" | "opened" | "message" | "error" | "end";
  readonly frame?: MessageInitShape<typeof TransferDownSchema>;
  readonly error?: ConnectError;
}

function messageFrame(record: Uint8Array): MessageInitShape<typeof TransferDownSchema> {
  return { msg: { case: "record", value: record } };
}

function openedFrame(): MessageInitShape<typeof TransferDownSchema> {
  return { msg: { case: "opened", value: { path: TransferPath.LOCAL } } };
}

function handoffFrame(
  endpoint: string,
  token: Uint8Array,
  open: TransferOpen,
  role: Role,
): MessageInitShape<typeof TransferDownSchema> {
  return {
    msg: {
      case: "handoff",
      value: {
        endpoint,
        token,
        offerId: open.offerId,
        agentId: open.agentId,
        role,
      },
    },
  };
}

function lengthPrefixed(body: Uint8Array): Buffer {
  const frame = Buffer.alloc(4 + body.length);
  frame.writeUInt32BE(body.length, 0);
  frame.set(body, 4);
  return frame;
}

/** Creates two connected Unix stream sockets under dir. */
export async function connectedPair(
  io: DirectFunctions,
  dir: string,
  name: string,
): Promise<[number, number]> {
  const path = join(dir, name);
  const listener = io.listen(path);
  try {
    const accepting = io.accept(listener, 5_000);
    const connected = await io.connect(path, 5_000);
    const accepted = await accepting;
    if (accepted === null) {
      io.close(connected.fd);
      throw new Error("the fixture pair accept timed out");
    }
    return [accepted.fd, connected.fd];
  } finally {
    io.close(listener);
  }
}

/** The fake Broker's direct-handoff listener, which grants socketpair ends. */
export class HandoffListener {
  private readonly io: DirectFunctions;
  private readonly listenerFd: number;
  private readonly heldFds: number[] = [];
  private readonly sessions = new Map<string, { session: DirectSession; grantFd: number }>();
  private closed = false;
  readonly hellos: DirectTransferHello[] = [];

  constructor(io: DirectFunctions, readonly path: string) {
    this.io = io;
    this.listenerFd = io.listen(path);
    void this.acceptLoop();
  }

  add(session: DirectSession, grantFd: number): void {
    this.sessions.set(Buffer.from(session.token).toString("hex"), { session, grantFd });
  }

  private async acceptLoop(): Promise<void> {
    while (!this.closed) {
      let connection;
      try {
        connection = await this.io.accept(this.listenerFd, 100);
      } catch {
        if (this.closed) {
          return;
        }
        continue;
      }
      if (connection === null) {
        continue;
      }
      void this.handle(connection.fd);
    }
  }

  private async handle(fd: number): Promise<void> {
    let entry: { session: DirectSession; grantFd: number } | undefined;
    let keepOpen = false;
    try {
      const frame = await this.io.recvFrame(fd, 2_000, 4096);
      if (frame === null || frame.fd >= 0) {
        return;
      }
      let hello: DirectTransferHello;
      try {
        hello = fromBinary(DirectTransferHelloSchema, frame.data);
      } catch {
        return;
      }
      const key = Buffer.from(hello.token).toString("hex");
      entry = this.sessions.get(key);
      if (entry === undefined) {
        return;
      }
      const session = entry.session;
      session.hello = hello;
      if (
        hello.offerId !== session.offerId ||
        hello.agentId !== session.agentId ||
        hello.role !== session.role
      ) {
        return;
      }
      this.hellos.push(hello);
      switch (session.grant) {
        case "none":
          return;
        case "not-ready": {
          const body = Buffer.from([0x08, 0x00]);
          await this.io.sendFrame(fd, lengthPrefixed(body), entry.grantFd, 2_000);
          return;
        }
        case "no-fd": {
          const body = toBinary(
            DirectTransferGrantSchema,
            create(DirectTransferGrantSchema, { ready: true }),
          );
          await this.io.sendFrame(fd, lengthPrefixed(body), -1, 2_000);
          return;
        }
        case "ready": {
          const body = toBinary(
            DirectTransferGrantSchema,
            create(DirectTransferGrantSchema, { ready: true }),
          );
          await this.io.sendFrame(fd, lengthPrefixed(body), entry.grantFd, 2_000);
          return;
        }
        case "bad-header": {
          await this.io.sendFrame(fd, Buffer.from([0, 0, 0, 0]), entry.grantFd, 2_000);
          return;
        }
        case "bad-body": {
          await this.io.sendFrame(fd, Buffer.from([0, 0, 0, 1, 0xff]), entry.grantFd, 2_000);
          return;
        }
        case "truncated": {
          await this.io.sendFrame(fd, Buffer.from([0, 0, 0, 5, 0xff]), entry.grantFd, 2_000);
          return;
        }
        case "partial": {
          await this.io.sendFrame(fd, Buffer.from([0, 0]), -1, 2_000);
          this.heldFds.push(fd);
          keepOpen = true;
          return;
        }
        case "partial-body": {
          await this.io.sendFrame(fd, Buffer.from([0, 0, 0, 2, 0x08]), entry.grantFd, 2_000);
          this.heldFds.push(fd);
          keepOpen = true;
          return;
        }
      }
    } catch {
      // An unfinished handshake closes its connection; the adapter falls back.
    } finally {
      if (!keepOpen) {
        // The grant descriptor is a duplicate of the adapter's socket endpoint:
        // native close shuts the endpoint down, so the fixture keeps its copy
        // until DirectHandoffBroker.close closes all descriptors.
        try {
          this.io.close(fd);
        } catch {
          // The connection is already closed.
        }
      }
    }
  }

  close(): void {
    if (this.closed) {
      return;
    }
    this.closed = true;
    try {
      this.io.close(this.listenerFd);
    } catch {
      // The listener is already closed.
    }
    for (const fd of this.heldFds.splice(0)) {
      try {
        this.io.close(fd);
      } catch {
        // The connection is already closed.
      }
    }
  }
}

interface SideState extends DirectSide {
  readonly actions: ControlAction[];
  actionWaiter?: (action: ControlAction) => void;
  push(action: ControlAction): void;
}

function makeSide(
  role: Role,
  open: TransferOpen,
  session: DirectSession,
): SideState {
  const actions: ControlAction[] = [];
  const side: SideState = {
    role,
    open,
    session,
    records: [],
    actions,
    push(action: ControlAction): void {
      const waiter = side.actionWaiter;
      if (waiter !== undefined) {
        side.actionWaiter = undefined;
        waiter(action);
      } else {
        actions.push(action);
      }
    },
    triggerError(error: ConnectError): void {
      side.push({ kind: "error", error });
    },
    triggerEnd(): void {
      side.push({ kind: "end" });
    },
    triggerMessage(frame: MessageInitShape<typeof TransferDownSchema>): void {
      side.push({ kind: "message", frame });
    },
  };
  return side;
}

/**
 * A fake Broker that hands its local adapters a direct socketpair through a
 * HandoffListener, keeps their Transfer streams as control channels, and can
 * fall back to relaying sealed records over them.
 */
export class DirectHandoffBroker {
  readonly io: DirectFunctions;
  readonly dir: string;
  readonly listener: HandoffListener;
  readonly attempts: DirectAttempt[] = [];
  readonly opens: TransferOpen[] = [];
  private readonly options: DirectHandoffOptions;
  private readonly waiting = new Map<
    string,
    { sender?: { open: TransferOpen; side: SideState }; receiver?: { open: TransferOpen; side: SideState } }
  >();
  private readonly heldFds: number[] = [];
  private readonly allFds: number[] = [];
  private readonly cleanup: () => Promise<void>;
  private counter = 0;

  private constructor(
    io: DirectFunctions,
    dir: string,
    listener: HandoffListener,
    options: DirectHandoffOptions,
  ) {
    this.io = io;
    this.dir = dir;
    this.listener = listener;
    this.options = options;
    this.cleanup = async () => {
      this.listener.close();
      for (const fd of this.allFds.splice(0)) {
        try {
          this.io.close(fd);
        } catch {
          // The descriptor is already closed.
        }
      }
      this.heldFds.length = 0;
      await rm(this.dir, { recursive: true, force: true });
    };
  }

  static async start(options: DirectHandoffOptions): Promise<DirectHandoffBroker> {
    const io = options.io ?? nativeDirectFunctions;
    if (io === undefined) {
      throw new Error("the native addon lacks the direct socket functions");
    }
    const dir = await socketDir();
    const path = join(dir, "h.sock");
    const listener = new HandoffListener(io, path);
    return new DirectHandoffBroker(io, dir, listener, options);
  }

  close(): Promise<void> {
    return this.cleanup();
  }

  readonly handler: TransferHandler = (requests) => {
    const iterator = requests[Symbol.asyncIterator]();
    return this.serve(iterator);
  };

  private async *serve(
    iterator: AsyncIterator<TransferUp>,
  ): AsyncGenerator<MessageInitShape<typeof TransferDownSchema>> {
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
    const role = this.options.roleOf(open);
    this.opens.push(open);
    const side = makeSide(role, open, {
      token: new Uint8Array(0),
      offerId: open.offerId,
      agentId: open.agentId,
      role,
      grant: "ready",
    });
    let resolveEnded: () => void = () => undefined;
    const endedPromise = new Promise<void>((resolve) => {
      resolveEnded = resolve;
    });
    void (async () => {
      try {
        for (;;) {
          const step = await iterator.next();
          if (step.done) {
            break;
          }
          if (step.value.msg.case === "record") {
            const bytes = step.value.msg.value;
            side.records.push(bytes);
            if (this.options.fallback === true) {
              this.forward(side, bytes);
            }
          }
        }
      } catch {
        // The stream ended with an error; the test only reads what arrived.
      }
      resolveEnded();
    })();
    if (this.options.mode === "single") {
      this.startSingle(side);
    } else {
      this.pair(side, open);
    }
    for (;;) {
      const action = await Promise.race([
        this.takeAction(side),
        endedPromise.then(() => ({ kind: "ended" as const })),
      ]);
      if (action === null || action.kind === "ended") {
        return;
      }
      if (action.kind === "handoff" || action.kind === "opened" || action.kind === "message") {
        if (action.frame !== undefined) {
          yield action.frame;
        }
        continue;
      }
      if (action.kind === "error") {
        throw action.error;
      }
      return;
    }
  }

  private takeAction(side: SideState): Promise<ControlAction> {
    const queued = side.actions.shift();
    if (queued !== undefined) {
      return Promise.resolve(queued);
    }
    return new Promise<ControlAction>((resolve) => {
      side.actionWaiter = resolve;
    });
  }

  private forward(from: SideState, bytes: Uint8Array): void {
    const attempt = this.attempts.find(
      (entry) => entry.sender === from || entry.receiver === from,
    );
    const target = attempt?.sender === from ? attempt.receiver : attempt?.sender;
    target?.triggerMessage(messageFrame(bytes));
  }

  private sessionFor(
    open: TransferOpen,
    role: Role,
    token: Uint8Array,
    grant: GrantMode,
  ): DirectSession {
    return {
      token,
      offerId: open.offerId,
      agentId: open.agentId,
      role,
      grant,
    };
  }

  private grantFor(role: Role, attemptIndex: number): GrantMode {
    const grant = this.options.grant;
    if (typeof grant === "function") {
      return grant(role, attemptIndex);
    }
    return grant ?? "ready";
  }

  private startSingle(side: SideState): void {
    const index = this.attempts.length + 1;
    this.counter += 1;
    void this.createPair(`pair-${this.counter}`).then(([first, second]) => {
      const grant = this.grantFor(side.role, index);
      const token = randomBytes(32);
      const session = this.sessionFor(side.open, side.role, token, grant);
      this.listener.add(session, first);
      this.allFds.push(first, second);
      this.heldFds.push(second);
      side.session = session;
      const attempt: DirectAttempt = {
        index,
        offerId: side.open.offerId,
        ...(side.role === "sender" ? { sender: side } : { receiver: side }),
        peerFd: second,
      };
      (this.attempts as DirectAttempt[]).push(attempt);
      side.push({
        kind: "handoff",
        frame: handoffFrame(this.listener.path, token, side.open, side.role),
      });
      if (this.options.fallback === true) {
        side.push({ kind: "opened", frame: openedFrame() });
      }
    });
  }

  private pair(side: SideState, open: TransferOpen): void {
    const entry = this.waiting.get(open.offerId) ?? {};
    entry[side.role] = { open, side };
    if (entry.sender === undefined || entry.receiver === undefined) {
      this.waiting.set(open.offerId, entry);
      return;
    }
    this.waiting.delete(open.offerId);
    const sender = entry.sender.side;
    const receiver = entry.receiver.side;
    const index = this.attempts.length + 1;
    this.counter += 1;
    void this.createPair(`pair-${this.counter}`).then(([first, second]) => {
      const senderToken = randomBytes(32);
      const receiverToken = randomBytes(32);
      const senderGrant = this.grantFor("sender", index);
      const receiverGrant = this.grantFor("receiver", index);
      const senderSession = this.sessionFor(sender.open, "sender", senderToken, senderGrant);
      const receiverSession = this.sessionFor(
        receiver.open,
        "receiver",
        receiverToken,
        receiverGrant,
      );
      this.listener.add(senderSession, first);
      this.listener.add(receiverSession, second);
      this.allFds.push(first, second);
      sender.session = senderSession;
      receiver.session = receiverSession;
      const attempt: DirectAttempt = {
        index,
        offerId: open.offerId,
        sender,
        receiver,
      };
      (this.attempts as DirectAttempt[]).push(attempt);
      sender.push({
        kind: "handoff",
        frame: handoffFrame(this.listener.path, senderToken, sender.open, "sender"),
      });
      receiver.push({
        kind: "handoff",
        frame: handoffFrame(this.listener.path, receiverToken, receiver.open, "receiver"),
      });
      if (this.options.fallback === true) {
        sender.push({ kind: "opened", frame: openedFrame() });
        receiver.push({ kind: "opened", frame: openedFrame() });
      }
    });
  }

  private async createPair(name: string): Promise<[number, number]> {
    return connectedPair(this.io, this.dir, name);
  }
}
