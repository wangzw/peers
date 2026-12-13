/**
 * Tests of the transport factory and of the source rule that keeps every
 * transport and connection in it.
 */

import { readFileSync, readdirSync } from "node:fs";
import { dirname, join } from "node:path";
import { PassThrough } from "node:stream";
import { fileURLToPath } from "node:url";

import type { Transport } from "@connectrpc/connect";
import type { GrpcTransportOptions } from "@connectrpc/connect-node";
import { describe, expect, it } from "vitest";

import type { Connect } from "../../src/localclient/check.js";
import {
  Connector,
} from "../../src/localclient/connector.js";
import {
  createTransport,
  IDLE_TIMEOUT_OFF,
  type BuildGrpcTransport,
  type CreateConnection,
} from "../../src/localclient/transport.js";
import { connectChecked } from "../../src/native.js";
import { FakeBroker } from "../../src/testing.js";

const EUID: number = process.geteuid!();

const packageRoot = dirname(dirname(dirname(fileURLToPath(import.meta.url))));

describe("createTransport", () => {
  it("sets createConnection, passes no sessionManager and turns the idle timeout off", () => {
    let seen: GrpcTransportOptions | undefined;
    const marker = {} as Transport;
    const build: BuildGrpcTransport = (options) => {
      seen = options;
      return marker;
    };
    const createConnection: CreateConnection = () => new PassThrough();
    const transport = createTransport(createConnection, build);
    expect(transport).toBe(marker);
    expect(seen?.baseUrl).toBe("http://localhost");
    expect(typeof seen?.nodeOptions?.createConnection).toBe("function");
    expect(seen?.nodeOptions?.createConnection).toBe(createConnection);
    expect(seen?.sessionManager).toBeUndefined();
    expect(seen?.idleConnectionTimeoutMs).toBe(IDLE_TIMEOUT_OFF);
    expect(IDLE_TIMEOUT_OFF).toBeGreaterThan(0x7fffffff);
  });

  it("refuses a transport without createConnection", () => {
    expect(() =>
      createTransport(undefined as unknown as CreateConnection),
    ).toThrow(/createConnection/);
  });
});

describe("the connections the connector builds", () => {
  it("gives two connections two gates and two checks", async () => {
    const broker = await FakeBroker.start();
    let checks = 0;
    const connect: Connect = async (path, timeoutMs) => {
      checks += 1;
      return connectChecked(path, timeoutMs);
    };
    const connector = new Connector({
      path: broker.socketPath,
      callerEuid: EUID,
      maxStreamsPerTransport: 1,
      connect,
    });
    try {
      const first = await connector.acquire();
      const second = await connector.acquire();
      expect(checks).toBe(2);
      expect(first.client).not.toBe(second.client);
      expect(broker.calls.filter((call) => call.method === "Hello")).toHaveLength(2);
      first.release();
      second.release();
    } finally {
      connector.close();
      await broker.close();
    }
  });
});

describe("the transport source rule", () => {
  it("finds no second transport or raw connection in src/", () => {
    expect(scanSource()).toEqual([]);
  });

  it("fails on a multi-line import of connect from node:http2", () => {
    const text = 'import {\n  connect,\n} from "node:http2";\n';
    expect(scanText(text)).toEqual([
      {
        token: "an import of connect or createConnection from http2 or net",
        line: 1,
      },
    ]);
  });

  it("fails on a multi-line import of createConnection from net", () => {
    const text = 'import {\n  createConnection,\n} from "net";\n';
    expect(scanText(text)).toEqual([
      {
        token: "an import of connect or createConnection from http2 or net",
        line: 1,
      },
    ]);
  });

  it("fails on a namespace import of node:http2 used to connect", () => {
    const text =
      'import * as h2 from "node:http2";\n' +
      'const session = h2.connect("/run/broker.sock");\n';
    expect(scanText(text)).toEqual([
      {
        token: "a namespace import of http2 or net used to connect",
        line: 2,
      },
    ]);
  });

  it("accepts a namespace import that opens no connection", () => {
    const text =
      'import * as http2 from "node:http2";\n' +
      "const constants = http2.constants;\n";
    expect(scanText(text)).toEqual([]);
  });
});

function scanSource(): string[] {
  const findings: string[] = [];
  for (const file of filesUnder(join(packageRoot, "src"))) {
    if (file === join(packageRoot, "src", "localclient", "transport.ts")) {
      continue;
    }
    const text = readFileSync(file, "utf8");
    for (const { token, line } of scanText(text)) {
      findings.push(`${file.slice(packageRoot.length + 1)}:${line}: ${token}`);
    }
  }
  return findings;
}

function scanText(text: string): { token: string; line: number }[] {
  const findings: { token: string; line: number }[] = [];
  for (const { token, pattern } of FORBIDDEN) {
    for (const match of text.matchAll(pattern)) {
      findings.push({ token, line: lineAt(text, match.index) });
    }
  }
  for (const alias of text.matchAll(NAMESPACE_IMPORT)) {
    const name = alias[1]!;
    const use = new RegExp(
      `\\b${name}\\s*\\.\\s*(?:connect|createConnection)\\b`,
      "g",
    );
    for (const match of text.matchAll(use)) {
      findings.push({
        token: "a namespace import of http2 or net used to connect",
        line: lineAt(text, match.index),
      });
    }
  }
  return findings;
}

function lineAt(text: string, index: number): number {
  return text.slice(0, index).split("\n").length;
}

const FORBIDDEN: { token: string; pattern: RegExp }[] = [
  { token: "createGrpcTransport", pattern: /createGrpcTransport/g },
  { token: "http2.connect", pattern: /http2\.connect/g },
  { token: "net.connect", pattern: /net\.connect/g },
  { token: "net.createConnection", pattern: /net\.createConnection/g },
  { token: "sessionManager", pattern: /sessionManager/g },
  {
    token: "an import of connect or createConnection from http2 or net",
    pattern:
      /import\s+(?:type\s+)?\{[^}]*\b(?:connect|createConnection)\b[^}]*\}\s*from\s*["'](?:node:)?(?:http2|net)["']/gs,
  },
];

const NAMESPACE_IMPORT: RegExp =
  /import\s+\*\s+as\s+([A-Za-z_$][\w$]*)\s+from\s*["'](?:node:)?(?:http2|net)["']/g;

function filesUnder(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      out.push(...filesUnder(path));
    } else {
      out.push(path);
    }
  }
  return out;
}
