/**
 * Tests of the gate stream: the account check before any write, frame-paced
 * delivery, partial-frame holding, the readable end, and a whole response in
 * one write.
 */

import { once } from "node:events";
import { rmSync } from "node:fs";
import { createServer, type Server, type Socket } from "node:net";
import { join } from "node:path";

import { Code as ConnectCode, ConnectError, createClient } from "@connectrpc/connect";
import { describe, expect, it, afterEach } from "vitest";

import { BrokerUnavailableError } from "../../src/errors.js";
import { Local } from "../../src/gen/pkg/peers/localpb/local_pb.js";
import type { Connect } from "../../src/localclient/check.js";
import {
  createGate,
  GATE_CONNECT_TIMEOUT_MS,
  type GateOptions,
} from "../../src/localclient/gate.js";
import { createTransport } from "../../src/localclient/transport.js";
import { connectChecked } from "../../src/native.js";

import { RawListener, shortDir } from "./support.js";

const EUID: number = process.geteuid!();
const PAYLOAD = Buffer.from("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");

const directories: string[] = [];

afterEach(() => {
  for (const directory of directories.splice(0)) {
    rmSync(directory, { recursive: true, force: true });
  }
});

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function immediate(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

async function waitUntil(check: () => boolean, timeoutMs = 3000): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (!check()) {
    if (performance.now() > deadline) {
      throw new Error("timed out waiting for the condition");
    }
    await delay(5);
  }
}

/** A Unix-socket server that records the bytes it receives. */
class WireServer {
  readonly path: string;
  private readonly server: Server;
  private readonly sockets = new Set<Socket>();
  private receivedBytes = 0;

  private constructor(path: string, server: Server) {
    this.path = path;
    this.server = server;
  }

  static async start(respond: (socket: Socket) => void): Promise<WireServer> {
    const directory = await shortDir();
    directories.push(directory);
    const path = join(directory, "broker.sock");
    const instance = new WireServer(path, createServer());
    instance.server.on("connection", (socket: Socket) => {
      instance.sockets.add(socket);
      socket.on("data", (chunk: Buffer) => {
        instance.receivedBytes += chunk.length;
      });
      socket.on("error", () => undefined);
      socket.on("close", () => instance.sockets.delete(socket));
      respond(socket);
    });
    await new Promise<void>((resolve, reject) => {
      instance.server.once("error", reject);
      instance.server.listen(path, () => resolve());
    });
    return instance;
  }

  get bytes(): number {
    return this.receivedBytes;
  }

  async close(): Promise<void> {
    for (const socket of this.sockets) {
      socket.destroy();
    }
    this.sockets.clear();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }
}

/** A raw HTTP/2 frame header and body. */
function frame(
  payload: Buffer,
  { type = 0x0, flags = 0x0, streamId = 1 }: { type?: number; flags?: number; streamId?: number } = {},
): Buffer {
  const header = Buffer.alloc(9);
  header.writeUIntBE(payload.length, 0, 3);
  header[3] = type;
  header[4] = flags;
  header.writeUInt32BE(streamId, 5);
  return Buffer.concat([header, payload]);
}

function hpackLiteral(name: string, value: string): Buffer {
  const nameBytes = Buffer.from(name, "ascii");
  const valueBytes = Buffer.from(value, "utf8");
  return Buffer.concat([
    Buffer.from([0x00, nameBytes.length]),
    nameBytes,
    Buffer.from([valueBytes.length]),
    valueBytes,
  ]);
}

function headerBlock(entries: [string, string][]): Buffer {
  return Buffer.concat(entries.map(([name, value]) => hpackLiteral(name, value)));
}

const SETTINGS = frame(Buffer.alloc(0), { type: 0x4, streamId: 0 });

/** The frames of one successful unary response, headers, data and trailers. */
function successResponse(): Buffer {
  const headers = frame(
    headerBlock([
      [":status", "200"],
      ["content-type", "application/grpc"],
    ]),
    { type: 0x1, flags: 0x4 },
  );
  const message = frame(Buffer.from([0, 0, 0, 0, 2, 0x08, 0x01]));
  const trailers = frame(headerBlock([["grpc-status", "0"]]), { type: 0x1, flags: 0x5 });
  return Buffer.concat([SETTINGS, headers, message, trailers]);
}

/** The frames of one trailers-only error response. */
function errorResponse(): Buffer {
  const headers = frame(
    headerBlock([
      [":status", "200"],
      ["content-type", "application/grpc"],
      ["grpc-status", "9"],
      ["grpc-message", "hello refused"],
    ]),
    { type: 0x1, flags: 0x5 },
  );
  return Buffer.concat([SETTINGS, headers]);
}

/** Answers the first request chunk with `response`, all in one write. */
function answerOnce(response: Buffer): (socket: Socket) => void {
  return (socket) => {
    socket.once("data", () => {
      socket.write(response);
      socket.end();
    });
  };
}

describe("the gate's account check", () => {
  it("writes nothing until the check passes", async () => {
    const server = await WireServer.start(() => undefined);
    let release!: () => void;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const connect: Connect = async (path, timeoutMs) => {
      const credentials = await connectChecked(path, timeoutMs);
      await held;
      return credentials;
    };
    const gate = createGate({ path: server.path, callerEuid: EUID, connect });
    try {
      gate.write(PAYLOAD);
      await delay(50);
      expect(server.bytes).toBe(0);
      release();
      await waitUntil(() => server.bytes >= PAYLOAD.length);
      expect(server.bytes).toBe(PAYLOAD.length);
    } finally {
      gate.destroy();
      await server.close();
    }
  });

  it("destroys a gate whose socket is served by another account, writing zero bytes", async () => {
    const directory = await shortDir();
    directories.push(directory);
    const listener = new RawListener(join(directory, "broker.sock"));
    await listener.start();
    const wrong = EUID === 0 ? 1 : EUID + 1;
    const connect: Connect = async (path, timeoutMs) => {
      const credentials = await connectChecked(path, timeoutMs);
      return { ...credentials, uid: wrong };
    };
    const options: GateOptions = { path: listener.path, callerEuid: EUID, connect };
    const gate = createGate(options);
    const errorEvent = once(gate, "error");
    const closeEvent = new Promise<void>((resolve) => {
      gate.once("close", () => resolve());
    });
    try {
      const [error] = (await errorEvent) as [Error];
      expect(error).toBeInstanceOf(BrokerUnavailableError);
      expect(error.message).toBe(
        `the Broker socket ${listener.path} is served by uid ${wrong}, ` +
          `not this account (${EUID}) or root`,
      );
      await closeEvent;
      await listener.waitForConnections(1);
      expect(listener.bytes).toEqual([0]);
    } finally {
      gate.destroy();
      await listener.stop();
    }
  });

  it("bounds the connect at one second", () => {
    expect(GATE_CONNECT_TIMEOUT_MS).toBe(1000);
  });
});

describe("the gate's frame delivery", () => {
  it("hands three frames arriving in one chunk to the session in three turns", async () => {
    const frames = [
      frame(Buffer.from("one")),
      frame(Buffer.from("two-two")),
      frame(Buffer.from("three-three-three")),
    ];
    const server = await WireServer.start((socket) => {
      socket.write(Buffer.concat(frames));
    });
    const gate = createGate({ path: server.path, callerEuid: EUID });
    try {
      await once(gate, "readable");
      const first = gate.read();
      expect(first).not.toBeNull();
      expect(first?.length).toBe(frames[0]!.length);
      expect(gate.read()).toBeNull();
      await immediate();
      const second = gate.read();
      expect(second).not.toBeNull();
      expect(second?.length).toBe(frames[1]!.length);
      expect(gate.read()).toBeNull();
      await immediate();
      const third = gate.read();
      expect(third).not.toBeNull();
      expect(third?.length).toBe(frames[2]!.length);
      expect(gate.read()).toBeNull();
    } finally {
      gate.destroy();
      await server.close();
    }
  });

  it("holds a frame split across two chunks until it is complete", async () => {
    const complete = frame(Buffer.from("split-frame-payload"));
    const cut = 5;
    const server = await WireServer.start((socket) => {
      socket.write(complete.subarray(0, cut));
      setTimeout(() => socket.write(complete.subarray(cut)), 30);
    });
    const gate = createGate({ path: server.path, callerEuid: EUID });
    try {
      await delay(20);
      expect(gate.readableLength).toBe(0);
      await once(gate, "readable");
      const received = gate.read();
      expect(received?.length).toBe(complete.length);
      expect(received?.equals(complete)).toBe(true);
    } finally {
      gate.destroy();
      await server.close();
    }
  });

  it("ends its writable side without error when the socket is already gone", async () => {
    let serverClosed!: () => void;
    const serverGone = new Promise<void>((resolve) => {
      serverClosed = resolve;
    });
    const server = await WireServer.start((socket) => {
      socket.once("data", () => socket.end());
      socket.once("close", () => serverClosed());
    });
    const gate = createGate({ path: server.path, callerEuid: EUID });
    try {
      gate.write(PAYLOAD);
      await waitUntil(() => server.bytes >= PAYLOAD.length);
      await serverGone;
      // The readable side is left unread, so the gate outlives its socket,
      // which is the state a session destroyed during a call leaves.
      await delay(50);
      expect(gate.destroyed).toBe(false);
      const outcome = await new Promise<string>((resolve) => {
        gate.once("finish", () => resolve("finish"));
        gate.once("error", (error: Error) => resolve(`error ${error.name}`));
        gate.end();
      });
      expect(outcome).toBe("finish");
    } finally {
      gate.destroy();
      await server.close();
    }
  });

  it("ends the readable side after the last buffered frame", async () => {
    const frames = [frame(Buffer.from("first")), frame(Buffer.from("second"))];
    const server = await WireServer.start((socket) => {
      socket.end(Buffer.concat(frames));
    });
    const gate = createGate({ path: server.path, callerEuid: EUID });
    const chunks: Buffer[] = [];
    gate.on("data", (chunk: Buffer) => chunks.push(chunk));
    try {
      await once(gate, "end");
      expect(chunks.map((chunk) => chunk.length)).toEqual([
        frames[0]!.length,
        frames[1]!.length,
      ]);
    } finally {
      gate.destroy();
      await server.close();
    }
  });
});

describe("the gate over a whole response in one write", () => {
  it("gives the client a success response written in one write", async () => {
    const server = await WireServer.start(answerOnce(successResponse()));
    const transport = createTransport(() =>
      createGate({ path: server.path, callerEuid: EUID }),
    );
    const client = createClient(Local, transport);
    try {
      const response = await client.hello({ protocolVersion: 1 }, { timeoutMs: 3000 });
      expect(response.protocolVersion).toBe(1);
    } finally {
      await server.close();
    }
  }, 10000);

  it("gives the client a trailers-only error written in one write", async () => {
    const server = await WireServer.start(answerOnce(errorResponse()));
    const transport = createTransport(() =>
      createGate({ path: server.path, callerEuid: EUID }),
    );
    const client = createClient(Local, transport);
    try {
      const failure = await client
        .hello({ protocolVersion: 1 }, { timeoutMs: 3000 })
        .then(() => undefined)
        .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(ConnectError);
      expect((failure as ConnectError).code).toBe(ConnectCode.FailedPrecondition);
    } finally {
      await server.close();
    }
  }, 10000);
});
