/**
 * The gate stream an HTTP/2 session runs on: it holds the session's writes
 * until the addon has connected the socket and the answering account is
 * checked, then hands the session the socket's bytes one HTTP/2 frame at a
 * time.
 */

import { closeSync } from "node:fs";
import { Socket } from "node:net";
import { Duplex } from "node:stream";

import { connectChecked, type PeerCredentials } from "../native.js";
import { checkConnectionAccount, type Connect } from "./check.js";

/** The gate bounds its connect at one second. */
export const GATE_CONNECT_TIMEOUT_MS = 1000;

/** Options for {@link createGate}. */
export interface GateOptions {
  /** The Broker socket to connect. */
  path: string;
  /** The caller's effective uid; a socket served by uid 0 or by this uid passes. */
  callerEuid: number;
  /** Connects the socket; defaults to the native addon. */
  connect?: Connect;
}

/**
 * Returns a duplex stream for one HTTP/2 session. Writes are buffered until the
 * socket is connected and its answering uid is this account or root; another
 * uid or a failed connect destroys the stream with that error before any byte
 * is written. Incoming bytes are delivered one complete HTTP/2 frame per
 * event-loop turn, and the readable side ends after the last buffered frame.
 */
export function createGate(options: GateOptions): Duplex {
  return new Gate(options);
}

class Gate extends Duplex {
  private readonly path: string;
  private readonly callerEuid: number;
  private readonly connect: Connect;

  private socket: Socket | undefined;
  private connected = false;
  private finalRequested = false;
  private readonly bufferedWrites: Buffer[] = [];

  private incoming: Buffer = Buffer.alloc(0);
  private readonly frames: Buffer[] = [];
  private deliveryScheduled = false;
  private sourceEnded = false;
  private socketClosed = false;
  private readFinished = false;
  private closing = false;

  constructor(options: GateOptions) {
    super({ allowHalfOpen: true });
    this.path = options.path;
    this.callerEuid = options.callerEuid;
    this.connect = options.connect ?? connectChecked;
    void this.run();
  }

  override _write(
    chunk: Buffer,
    _encoding: BufferEncoding,
    callback: (error?: Error | null) => void,
  ): void {
    if (this.connected && this.socket !== undefined) {
      this.socket.write(chunk, callback);
      return;
    }
    this.bufferedWrites.push(chunk);
    callback();
  }

  override _final(callback: (error?: Error | null) => void): void {
    this.finalRequested = true;
    if (this.connected && this.socket !== undefined) {
      if (this.socket.writableEnded || this.socket.destroyed) {
        callback();
        return;
      }
      this.socket.end(callback);
      return;
    }
    callback();
  }

  override _read(): void {
    this.scheduleDelivery();
  }

  /** Keeps the event loop alive, as a connection's socket does. */
  ref(): this {
    this.socket?.ref();
    return this;
  }

  /** Releases the event loop, as a connection's socket does. */
  unref(): this {
    this.socket?.unref();
    return this;
  }

  setNoDelay(noDelay = true): this {
    this.socket?.setNoDelay(noDelay);
    return this;
  }

  setKeepAlive(enable = false, initialDelay = 0): this {
    this.socket?.setKeepAlive(enable, initialDelay);
    return this;
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    this.connected = false;
    const socket = this.socket;
    this.socket = undefined;
    socket?.destroy();
    callback(error);
  }

  private async run(): Promise<void> {
    let credentials: PeerCredentials;
    try {
      credentials = await this.connect(this.path, GATE_CONNECT_TIMEOUT_MS);
    } catch (error) {
      this.destroy(error as Error);
      return;
    }
    const refused = checkConnectionAccount(this.path, credentials.uid, this.callerEuid);
    if (refused !== undefined) {
      closeQuietly(credentials.fd);
      this.destroy(refused);
      return;
    }
    if (this.destroyed) {
      closeQuietly(credentials.fd);
      return;
    }
    const socket = new Socket({ fd: credentials.fd, readable: true, writable: true });
    this.socket = socket;
    this.connected = true;
    socket.on("data", (chunk: Buffer) => this.receive(chunk));
    socket.on("end", () => this.endSource());
    socket.on("close", () => this.closeSocket());
    socket.on("error", (error: Error) => this.destroy(error));
    for (const chunk of this.bufferedWrites.splice(0)) {
      socket.write(chunk);
    }
    if (this.finalRequested) {
      socket.end();
    }
  }

  private receive(chunk: Buffer): void {
    this.incoming = this.incoming.length === 0 ? chunk : Buffer.concat([this.incoming, chunk]);
    while (this.incoming.length >= 9) {
      const length = this.incoming.readUIntBE(0, 3);
      const total = 9 + length;
      if (this.incoming.length < total) {
        break;
      }
      this.frames.push(this.incoming.subarray(0, total));
      this.incoming = this.incoming.subarray(total);
    }
    this.scheduleDelivery();
  }

  private endSource(): void {
    this.sourceEnded = true;
    this.scheduleDelivery();
  }

  private closeSocket(): void {
    this.socketClosed = true;
    this.sourceEnded = true;
    if (this.readFinished) {
      this.maybeClose();
      return;
    }
    this.scheduleDelivery();
  }

  private scheduleDelivery(): void {
    if (this.destroyed || this.deliveryScheduled) {
      return;
    }
    this.deliveryScheduled = true;
    setImmediate(() => {
      this.deliveryScheduled = false;
      this.deliverOne();
    });
  }

  private deliverOne(): void {
    if (this.destroyed) {
      return;
    }
    const frame = this.frames.shift();
    if (frame !== undefined) {
      const accepted = this.push(frame);
      if (!accepted) {
        return;
      }
      if (this.frames.length > 0 || this.sourceEnded) {
        this.scheduleDelivery();
      }
      return;
    }
    if (this.sourceEnded && !this.readFinished) {
      this.readFinished = true;
      this.push(null);
      this.maybeClose();
    }
  }

  private maybeClose(): void {
    if (!this.socketClosed || this.destroyed || this.closing) {
      return;
    }
    this.closing = true;
    if (this.readableEnded) {
      setImmediate(() => {
        if (!this.destroyed) {
          this.destroy();
        }
      });
      return;
    }
    this.once("end", () => {
      this.closing = false;
      this.maybeClose();
    });
  }
}

function closeQuietly(fd: number): void {
  try {
    closeSync(fd);
  } catch {
    // A descriptor the addon already closed needs no second close.
  }
}
