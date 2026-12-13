/**
 * The SDK's connections to one Broker socket: it builds the transport, opens a
 * connection under the gate, exchanges `Hello`, and hands out a client with its
 * connection-lost signal.
 */

import { ConnectError, createClient, type Client } from "@connectrpc/connect";
import type { Duplex } from "node:stream";

import {
  BrokerError,
  BrokerUnavailableError,
  CLIENT_CLOSED_TEXT,
  PeersError,
  VersionMismatchError,
  brokerErrorFrom,
} from "../errors.js";
import {
  ErrorCode,
  ErrorDetailSchema,
  Local,
} from "../gen/pkg/peers/localpb/local_pb.js";
import { connectChecked } from "../native.js";
import { Code } from "../status.js";
import { rpcTimeoutMs } from "../timeout.js";
import { probePath, type Connect, type Kind, type ProbeInfo } from "./check.js";
import { createGate } from "./gate.js";
import {
  BROKER_REFUSED_CONNECTION,
  LOOP_LOST_TEXT,
  NO_BROKER,
  loopRemedy,
  mismatchText,
  systemBrokerUnavailable,
  systemBrokerUnresponsive,
  systemBrokerUnreachable,
  unavailable,
  versionMismatchDetail,
} from "./texts.js";
import { createTransport, type BuildGrpcTransport } from "./transport.js";

/** The local interface protocol version this SDK speaks. */
export const PROTOCOL_VERSION = 1;

/** A new connection becoming ready and its `Hello` answered. */
export const HELLO_TIMEOUT_MS = 3000;

/** The registration streams one transport carries. */
export const MAX_STREAMS_PER_TRANSPORT = 64;

/** The generated local interface client one connection runs. */
export type LocalClient = Client<typeof Local>;

/** Options for {@link Connector}. */
export interface ConnectorOptions {
  /** The Broker socket to dial; the caller has already selected it. */
  path: string;
  /** The kind of Broker the socket names; default `"user"`. */
  kind?: Kind;
  /** Names the calling program in the texts; default `"this program"`. */
  caller?: string;
  /** The protocol version sent in `Hello`; default {@link PROTOCOL_VERSION}. */
  protocolVersion?: number;
  /** The caller's effective uid; default `process.geteuid()`. */
  callerEuid?: number;
  /** The `Hello` bound; default {@link HELLO_TIMEOUT_MS}. */
  helloTimeoutMs?: number;
  /** The streams one transport carries; default {@link MAX_STREAMS_PER_TRANSPORT}. */
  maxStreamsPerTransport?: number;
  /** The gate's connect; default the native addon. */
  connect?: Connect;
  /** The transport factory's builder; default the SDK's own. */
  buildTransport?: BuildGrpcTransport;
}

/** One checked connection: a client, its lost signal and its stream reservation. */
export interface Connection {
  /** The generated local interface client on this connection. */
  readonly client: LocalClient;
  /** Aborted when this connection's gate closes. */
  readonly lost: AbortSignal;
  /** Gives back the registration stream this connection reserved. */
  release(): void;
  /**
   * Classifies a stream that ended without the Broker's error detail, probing
   * the target as Go's `Lost` does. The probe ends when `signal` aborts.
   *
   * @internal
   */
  classifyLost(signal?: AbortSignal): Promise<BrokerUnavailableError>;
  /** Marks the connection dead, so a later stream dials another one. @internal */
  markLost(): void;
}

interface Slot {
  readonly client: LocalClient;
  readonly lost: AbortController;
  gate: Duplex | undefined;
  streams: number;
  dead: boolean;
}

interface Mismatch {
  readonly slot: Slot;
  readonly error: VersionMismatchError;
}

/**
 * Opens checked connections to one Broker socket. Each transport carries at
 * most the configured number of registration streams; a full one leads to a new
 * transport. After a version mismatch it keeps that transport and refuses new
 * connections until its gate closes.
 */
export class Connector {
  private readonly path: string;
  private readonly kind: Kind;
  private readonly caller: string;
  private readonly protocolVersion: number;
  private readonly callerEuid: number;
  private readonly helloTimeoutMs: number;
  private readonly maxStreams: number;
  private readonly connect: Connect | undefined;
  private readonly buildTransport: BuildGrpcTransport | undefined;

  private readonly slots: Slot[] = [];
  private mismatch: Mismatch | undefined;
  private closed = false;
  private tail: Promise<void> = Promise.resolve();

  constructor(options: ConnectorOptions) {
    this.path = options.path;
    this.kind = options.kind ?? "user";
    this.caller = options.caller ?? "this program";
    this.protocolVersion = options.protocolVersion ?? PROTOCOL_VERSION;
    this.callerEuid = options.callerEuid ?? process.geteuid!();
    this.helloTimeoutMs = options.helloTimeoutMs ?? HELLO_TIMEOUT_MS;
    this.maxStreams = options.maxStreamsPerTransport ?? MAX_STREAMS_PER_TRANSPORT;
    this.connect = options.connect;
    this.buildTransport = options.buildTransport;
  }

  /**
   * Returns a checked connection with one registration stream reserved. It
   * rejects with a `VersionMismatchError` while a mismatched transport is still
   * open, with the Broker's error for a refused `Hello`, and with a
   * `BrokerUnavailableError` when the socket cannot be reached.
   */
  acquire(signal?: AbortSignal): Promise<Connection> {
    return this.serialize(() => this.acquireLocked(signal));
  }

  /** Destroys every connection; a later acquire fails. */
  close(): void {
    if (this.closed) {
      return;
    }
    this.closed = true;
    const mismatch = this.mismatch;
    this.mismatch = undefined;
    if (mismatch !== undefined) {
      this.dispose(mismatch.slot);
    }
    for (const slot of this.slots.splice(0)) {
      this.dispose(slot);
    }
  }

  private serialize<T>(task: () => Promise<T>): Promise<T> {
    const previous = this.tail;
    let release!: () => void;
    this.tail = new Promise<void>((resolve) => {
      release = resolve;
    });
    return (async () => {
      await previous;
      try {
        return await task();
      } finally {
        release();
      }
    })();
  }

  private async acquireLocked(signal?: AbortSignal): Promise<Connection> {
    if (this.closed) {
      throw new PeersError(CLIENT_CLOSED_TEXT);
    }
    const mismatch = this.mismatch;
    if (mismatch !== undefined) {
      if (!mismatch.slot.dead) {
        throw mismatch.error;
      }
      this.mismatch = undefined;
      this.drop(mismatch.slot);
    }
    for (const slot of [...this.slots]) {
      if (slot.dead && slot.streams <= 0) {
        this.drop(slot);
      }
    }
    const reusable = this.slots.find(
      (slot) => !slot.dead && slot.streams < this.maxStreams,
    );
    if (reusable !== undefined) {
      reusable.streams += 1;
      return this.connectionFor(reusable);
    }
    return this.open(signal);
  }

  private async open(signal?: AbortSignal): Promise<Connection> {
    const lost = new AbortController();
    const box: { slot?: Slot } = {};
    const connect = this.connect ?? connectChecked;
    let gateConnected = false;
    const createConnection = (): Duplex => {
      if (this.closed) {
        throw new PeersError(CLIENT_CLOSED_TEXT);
      }
      if (box.slot !== undefined && box.slot.dead) {
        throw new BrokerUnavailableError("unavailable", unavailable(LOOP_LOST_TEXT));
      }
      const gate = createGate({
        path: this.path,
        callerEuid: this.callerEuid,
        connect: async (path, timeoutMs) => {
          const credentials = await connect(path, timeoutMs);
          gateConnected = true;
          return credentials;
        },
      });
      if (box.slot !== undefined) {
        box.slot.gate = gate;
      }
      gate.once("close", () => {
        if (box.slot !== undefined) {
          box.slot.dead = true;
        }
        if (!lost.signal.aborted) {
          lost.abort();
        }
      });
      return gate;
    };
    const transport = createTransport(createConnection, this.buildTransport);
    const client = createClient(Local, transport);
    box.slot = { client, lost, gate: undefined, streams: 0, dead: false };
    const slot = box.slot;
    let hello: { protocolVersion: number };
    try {
      hello = await client.hello(
        { protocolVersion: this.protocolVersion },
        { timeoutMs: rpcTimeoutMs(this.helloTimeoutMs), signal },
      );
    } catch (error) {
      const mismatch = this.errorMismatch(error);
      if (mismatch !== undefined) {
        this.mismatch = { slot, error: mismatch };
        throw mismatch;
      }
      const closedDuringHandshake = slot.dead;
      this.drop(slot);
      if (signal?.aborted === true) {
        throw signal.reason;
      }
      throw await this.failureFor(error, gateConnected && closedDuringHandshake, signal);
    }
    if (hello.protocolVersion !== this.protocolVersion) {
      const mismatch = this.mismatchError(hello.protocolVersion);
      this.mismatch = { slot, error: mismatch };
      throw mismatch;
    }
    if (this.closed) {
      this.drop(slot);
      throw new PeersError(CLIENT_CLOSED_TEXT);
    }
    slot.streams = 1;
    this.slots.push(slot);
    return this.connectionFor(slot);
  }

  private connectionFor(slot: Slot): Connection {
    let released = false;
    return {
      client: slot.client,
      lost: slot.lost.signal,
      release: () => {
        if (released) {
          return;
        }
        released = true;
        slot.streams -= 1;
        if (slot.streams <= 0) {
          this.drop(slot);
        }
      },
      classifyLost: (signal?: AbortSignal) => this.failureStatus(LOOP_LOST_TEXT, signal),
      markLost: () => {
        slot.dead = true;
      },
    };
  }

  private mismatchError(brokerVersion: number): VersionMismatchError {
    const detail = versionMismatchDetail(brokerVersion, this.caller, this.protocolVersion);
    return new VersionMismatchError({
      code: Code.VersionMismatch,
      text: detail,
      unavailable: new BrokerUnavailableError(
        "version_mismatch",
        detail,
        loopRemedy(this.kind, this.caller),
      ),
    });
  }

  private errorMismatch(error: unknown): VersionMismatchError | undefined {
    if (!(error instanceof ConnectError)) {
      return undefined;
    }
    const [detail] = error.findDetails(ErrorDetailSchema);
    if (detail === undefined || detail.code !== ErrorCode.VERSION_MISMATCH) {
      return undefined;
    }
    return this.mismatchError(0);
  }

  /**
   * Classifies a dial or `Hello` failure by probing the target, as Go's
   * `Connector.Connect` does. `closedDuringHandshake` is true when the gate had
   * connected and was closed before `Hello` returned, which means the Broker
   * ended the transport during the handshake.
   */
  private async failureFor(
    error: unknown,
    closedDuringHandshake: boolean,
    signal?: AbortSignal,
  ): Promise<PeersError> {
    const mapped = brokerErrorFrom(error);
    if (mapped instanceof BrokerError) {
      return mapped;
    }
    const info = await this.probeTarget(signal);
    if (info.outcome === "ok" && closedDuringHandshake) {
      return new BrokerUnavailableError("rejected", BROKER_REFUSED_CONNECTION);
    }
    const detail =
      errnoText(error) ?? (error instanceof ConnectError ? error.rawMessage : causeText(error));
    return this.probeFailure(info, detail === "" ? causeText(error) : detail);
  }

  /** Classifies a stream lost without the Broker's detail, as Go's `Lost` does. */
  private async failureStatus(
    detail: string,
    signal?: AbortSignal,
  ): Promise<BrokerUnavailableError> {
    const info = await this.probeTarget(signal);
    return this.probeFailure(info, detail);
  }

  /**
   * Probes the target and classifies the answering account as Go's
   * `inspectSocket` does: this account or root may serve the socket of either
   * kind, and any other uid does not.
   */
  private async probeTarget(signal?: AbortSignal): Promise<ProbeInfo> {
    const connect = this.connect;
    const probing =
      connect === undefined
        ? probePath(this.path, this.kind, this.callerEuid)
        : probePath(this.path, this.kind, this.callerEuid, connect);
    const info = await raceSignal(probing, signal);
    if (
      info.outcome === "wrong_peer" &&
      info.peerUid !== undefined &&
      (info.peerUid === this.callerEuid || info.peerUid === 0)
    ) {
      return { outcome: "ok", peerUid: info.peerUid };
    }
    return info;
  }

  /** The error of one probe outcome, with the text of the target's kind. */
  private probeFailure(info: ProbeInfo, detail: string): BrokerUnavailableError {
    switch (info.outcome) {
      case "missing":
      case "refused":
        return this.kind === "system"
          ? new BrokerUnavailableError("no_broker", systemBrokerUnavailable(this.callerEuid === 0))
          : new BrokerUnavailableError("no_broker", NO_BROKER);
      case "wrong_peer":
        return new BrokerUnavailableError(
          "unavailable",
          mismatchText(this.kind, this.path, info.peerUid ?? 0, this.callerEuid),
        );
      case "ok":
        return this.kind === "system"
          ? new BrokerUnavailableError(
              "unavailable",
              systemBrokerUnresponsive(detail, this.caller),
            )
          : new BrokerUnavailableError("unavailable", unavailable(detail));
      default:
        return this.kind === "system"
          ? new BrokerUnavailableError(
              "unavailable",
              systemBrokerUnreachable(this.path, detail, this.caller),
            )
          : new BrokerUnavailableError("unavailable", unavailable(detail));
    }
  }

  private drop(slot: Slot): void {
    this.dispose(slot);
    const index = this.slots.indexOf(slot);
    if (index !== -1) {
      this.slots.splice(index, 1);
    }
  }

  private dispose(slot: Slot): void {
    slot.dead = true;
    const gate = slot.gate;
    slot.gate = undefined;
    gate?.destroy();
    if (!slot.lost.signal.aborted) {
      slot.lost.abort();
    }
  }
}

function causeText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** The shape of an errno name, as the addon reports one in an error's `code`. */
const ERRNO_CODE = /^E[A-Z0-9]+$/;

/**
 * Returns the message of the first error in the cause chain that carries an
 * errno name as its `code`, such as the dial error the gate wraps. A code of
 * another shape is not an errno and is skipped.
 *
 * @internal
 */
export function errnoText(error: unknown): string | undefined {
  let cursor: unknown = error;
  const seen = new Set<unknown>();
  while (cursor instanceof Error && !seen.has(cursor)) {
    seen.add(cursor);
    const code = (cursor as { code?: unknown }).code;
    if (typeof code === "string" && ERRNO_CODE.test(code) && cursor.message !== "") {
      return cursor.message;
    }
    cursor = (cursor as { cause?: unknown }).cause;
  }
  return undefined;
}

/** Settles as `promise` does, rejecting with `signal.reason` when it aborts. */
function raceSignal<T>(promise: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (signal === undefined) {
    return promise;
  }
  if (signal.aborted) {
    return Promise.reject(signal.reason);
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = (): void => {
      reject(signal.reason);
    };
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}
