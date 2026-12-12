/**
 * Tests of the account check, the errno mapping and the probe's refusal path.
 */

import { fstatSync, rmSync } from "node:fs";
import { createConnection } from "node:net";
import { join } from "node:path";
import { once } from "node:events";
import { afterEach, describe, expect, it } from "vitest";

import { BrokerUnavailableError } from "../../src/errors.js";
import {
  checkAccount,
  checkConnectionAccount,
  classifyConnectError,
  probePath,
  PROBE_TIMEOUT_MS,
} from "../../src/localclient/check.js";
import { connectChecked } from "../../src/native.js";

import { RawListener, shortDir } from "./support.js";

const EUID: number = process.geteuid!();
const PAYLOAD = Buffer.from("CONTROL-0123456789012345678901234567");

const directories: string[] = [];

afterEach(() => {
  for (const directory of directories.splice(0)) {
    rmSync(directory, { recursive: true, force: true });
  }
});

async function listenerUnder(): Promise<RawListener> {
  const directory = await shortDir();
  directories.push(directory);
  const listener = new RawListener(join(directory, "broker.sock"));
  await listener.start();
  return listener;
}

describe("checkAccount", () => {
  it("accepts the caller's uid on a user socket and refuses another account", () => {
    expect(checkAccount("user", "/p", EUID, EUID)).toBeUndefined();
    const failure = checkAccount("user", "/p", EUID + 1, EUID);
    expect(failure).toBeInstanceOf(BrokerUnavailableError);
    expect(failure?.phase).toBe("unavailable");
    expect(failure?.message).toBe(
      `the user Broker socket /p is served by uid ${EUID + 1}, not this account (${EUID})`,
    );
  });

  it("refuses root on a user socket, which the selection check keeps strict", () => {
    expect(checkAccount("user", "/p", 0, EUID)?.message).toBe(
      `the user Broker socket /p is served by uid 0, not this account (${EUID})`,
    );
  });

  it("accepts uid 0 on a system socket and refuses another account", () => {
    expect(checkAccount("system", "/p", 0, EUID)).toBeUndefined();
    expect(checkAccount("system", "/p", EUID, EUID)?.message).toBe(
      `the system Broker socket /p is served by uid ${EUID}, not root`,
    );
  });
});

describe("checkConnectionAccount", () => {
  it("accepts the caller's uid and root on every target", () => {
    expect(checkConnectionAccount("/p", EUID, EUID)).toBeUndefined();
    expect(checkConnectionAccount("/p", 0, EUID)).toBeUndefined();
  });

  it("refuses another account with the path-and-uid sentence", () => {
    const failure = checkConnectionAccount("/p", EUID + 1, EUID);
    expect(failure).toBeInstanceOf(BrokerUnavailableError);
    expect(failure?.message).toBe(
      `the Broker socket /p is served by uid ${EUID + 1}, not this account (${EUID}) or root`,
    );
  });
});

describe("classifyConnectError", () => {
  it("maps a missing path to missing", () => {
    expect(classifyConnectError({ code: "ENOENT" })).toBe("missing");
    expect(classifyConnectError({ code: "ENOTDIR" })).toBe("missing");
  });

  it("maps a refused socket to refused", () => {
    expect(classifyConnectError({ code: "ECONNREFUSED" })).toBe("refused");
    expect(classifyConnectError({ code: "ENOTSOCK" })).toBe("refused");
  });

  it("maps a denied connection to denied", () => {
    expect(classifyConnectError({ code: "EACCES" })).toBe("denied");
    expect(classifyConnectError({ code: "EPERM" })).toBe("denied");
  });

  it("maps every other error, including the bound, to other", () => {
    expect(classifyConnectError({ code: "ETIMEDOUT" })).toBe("other");
    expect(classifyConnectError({ code: "EAGAIN" })).toBe("other");
    expect(classifyConnectError(new Error("boom"))).toBe("other");
  });
});

describe("probePath", () => {
  it("bounds the connect at one second and closes the accepted descriptor", async () => {
    const listener = await listenerUnder();
    let seen: number | undefined;
    let descriptor: number | undefined;
    try {
      const info = await probePath(listener.path, "user", EUID, async (path, timeoutMs) => {
        seen = timeoutMs;
        const credentials = await connectChecked(path, timeoutMs);
        descriptor = credentials.fd;
        return credentials;
      });
      expect(info).toEqual({ outcome: "ok", peerUid: EUID });
      expect(seen).toBe(PROBE_TIMEOUT_MS);
      expect(PROBE_TIMEOUT_MS).toBe(1000);
      expect(descriptor).toBeDefined();
      expect(() => fstatSync(descriptor!)).toThrow(/EBADF/);
      await listener.waitForConnections(1);
      expect(listener.bytes).toEqual([0]);
    } finally {
      await listener.stop();
    }
  });

  it("refuses a socket answered by an account other than the expected one before writing", async () => {
    const listener = await listenerUnder();
    const expected = EUID === 0 ? 1 : EUID + 1;
    let descriptor: number | undefined;
    try {
      const info = await probePath(listener.path, "user", expected, async (path) => {
        const credentials = await connectChecked(path, PROBE_TIMEOUT_MS);
        descriptor = credentials.fd;
        return credentials;
      });
      expect(info).toEqual({ outcome: "wrong_peer", peerUid: EUID });
      expect(() => fstatSync(descriptor!)).toThrow(/EBADF/);

      const failure = checkAccount("user", listener.path, EUID, expected);
      expect(failure?.message).toBe(
        `the user Broker socket ${listener.path} is served by uid ${EUID}, ` +
          `not this account (${expected})`,
      );

      await listener.waitForConnections(1);
      expect(listener.bytes[0]).toBe(0);

      const control = createConnection(listener.path);
      await once(control, "connect");
      control.write(PAYLOAD);
      control.end();
      await listener.waitForConnections(2);
      expect(listener.bytes[1]).toBe(PAYLOAD.length);
    } finally {
      await listener.stop();
    }
  });

  it("reports a missing socket without rejecting", async () => {
    const directory = await shortDir();
    directories.push(directory);
    expect(await probePath(join(directory, "absent.sock"), "user", EUID)).toEqual({
      outcome: "missing",
    });
  });
});
