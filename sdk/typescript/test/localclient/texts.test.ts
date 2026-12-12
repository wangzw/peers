/**
 * Tests that every text the SDK produces is the contract's, byte for byte.
 */

import { describe, expect, it } from "vitest";

import {
  BROKER_REFUSED_CONNECTION,
  LOOP_LOST_TEXT,
  loopRemedy,
  mismatchText,
  NO_BROKER,
  peerAccountText,
  peerCredentialsText,
  selectionMismatch,
  systemBrokerUnavailable,
  systemBrokerUnresponsive,
  systemBrokerUnreachable,
  unavailable,
  versionMismatchDetail,
} from "../../src/localclient/texts.js";

const CALLER = "this program";

describe("selection texts", () => {
  it("gives the no-Broker sentence", () => {
    expect(NO_BROKER).toBe(
      "no Broker is available for this account; if a system Broker is installed on this host, " +
        "ask the administrator to start it. Otherwise start a user Broker with `peers-broker " +
        "install`, or run `peers-broker run` in a terminal.",
    );
  });

  it("gives the unavailable sentence with its reason", () => {
    expect(unavailable("the socket did not answer")).toBe(
      "the Broker is unavailable: the socket did not answer; retrying in the background.",
    );
  });

  it("gives the system Broker sentence by whether the caller is root", () => {
    expect(systemBrokerUnavailable(false)).toBe(
      "the system Broker is unavailable; ask the administrator to start it",
    );
    expect(systemBrokerUnavailable(true)).toBe(
      "the system Broker is unavailable; start it with `peers-broker start`",
    );
  });

  it("gives the system Broker's unresponsive and unreachable sentences", () => {
    expect(systemBrokerUnresponsive("boom", CALLER)).toBe(
      "the system Broker is running but is not answering: boom; this program retries in " +
        "the background, and if this persists, ask the administrator to check it.",
    );
    expect(systemBrokerUnreachable("/run/peers/broker.sock", "denied", CALLER)).toBe(
      "cannot reach the system Broker at /run/peers/broker.sock: denied; this program " +
        "retries in the background.",
    );
  });
});

describe("account texts", () => {
  it("gives the user socket's path-and-uid sentence", () => {
    expect(mismatchText("user", "/tmp/peers-1001/broker.sock", 1002, 1001)).toBe(
      "the user Broker socket /tmp/peers-1001/broker.sock is served by uid 1002, " +
        "not this account (1001)",
    );
  });

  it("gives the system socket's path-and-uid sentence", () => {
    expect(mismatchText("system", "/run/peers/broker.sock", 1001, 1001)).toBe(
      "the system Broker socket /run/peers/broker.sock is served by uid 1001, not root",
    );
  });

  it("appends the no-Broker sentence only for a system socket at selection", () => {
    expect(selectionMismatch("user", "/tmp/peers-1001/broker.sock", 1002, 1001)).toBe(
      "the user Broker socket /tmp/peers-1001/broker.sock is served by uid 1002, " +
        "not this account (1001)",
    );
    expect(selectionMismatch("system", "/run/peers/broker.sock", 1001, 1001)).toBe(
      `the system Broker socket /run/peers/broker.sock is served by uid 1001, not root; ${NO_BROKER}`,
    );
  });

  it("gives the connected socket's path-and-uid sentence", () => {
    expect(peerAccountText("/tmp/peers-1001/broker.sock", 1002, 1001)).toBe(
      "the Broker socket /tmp/peers-1001/broker.sock is served by uid 1002, " +
        "not this account (1001) or root",
    );
  });

  it("gives the unreadable-credentials sentence with its cause", () => {
    expect(peerCredentialsText("/tmp/peers-1001/broker.sock", "EBADF")).toBe(
      "cannot read the peer credentials of /tmp/peers-1001/broker.sock: EBADF",
    );
  });
});

describe("version texts", () => {
  it("names both versions when the Broker reported one", () => {
    expect(versionMismatchDetail(2, CALLER, 1)).toBe(
      "the running Broker speaks local protocol version 2; this program speaks version 1",
    );
  });

  it("uses the versionless sentence when the Broker named none", () => {
    expect(versionMismatchDetail(0, CALLER, 1)).toBe(
      "the running Broker speaks a different local protocol version; this program speaks " +
        "version 1",
    );
  });

  it("gives the remedy of the target's kind", () => {
    expect(loopRemedy("system", CALLER)).toBe(
      "ask the administrator to restart the Broker system service with the same peers " +
        "version as this program; this program reconnects by itself",
    );
    expect(loopRemedy("user", CALLER)).toBe(
      "restart the Broker of this account with the same peers version as this program, either " +
        "with `peers-broker install` or by running `peers-broker run` in a terminal; " +
        "this program reconnects by itself",
    );
  });
});

describe("connection texts", () => {
  it("gives the refused-handshake sentence", () => {
    expect(BROKER_REFUSED_CONNECTION).toBe(
      "the Broker is running but refused this connection; this account or the whole host may " +
        "have reached its connection limit, so retry shortly.",
    );
  });

  it("gives the lost-connection sentence", () => {
    expect(LOOP_LOST_TEXT).toBe("the connection to the Broker was lost; reconnecting");
  });
});
