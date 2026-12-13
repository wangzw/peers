/**
 * Tests of the integer a call's remaining time becomes.
 */

import { describe, expect, it } from "vitest";

import { rpcTimeoutMs } from "../src/timeout.js";

describe("rpcTimeoutMs", () => {
  it("floors a fractional remainder and keeps at least one millisecond", () => {
    expect(rpcTimeoutMs(4999.42)).toBe(4999);
    expect(rpcTimeoutMs(10.9)).toBe(10);
    expect(rpcTimeoutMs(0.5)).toBe(1);
    expect(rpcTimeoutMs(0.0001)).toBe(1);
    expect(rpcTimeoutMs(1)).toBe(1);
    expect(rpcTimeoutMs(5000)).toBe(5000);
  });

  it("keeps a non-positive remainder as a non-positive integer", () => {
    expect(rpcTimeoutMs(0)).toBe(0);
    expect(rpcTimeoutMs(-0.5)).toBe(-1);
    expect(rpcTimeoutMs(-10)).toBe(-10);
  });

  it("passes undefined through", () => {
    expect(rpcTimeoutMs(undefined)).toBeUndefined();
  });
});
