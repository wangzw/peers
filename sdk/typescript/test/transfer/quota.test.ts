import { describe, expect, it } from "vitest";

import { NoSpaceError, QuotaError } from "../../src/transfer/quota.js";

describe("QuotaError", () => {
  it("carries the needed and available bytes and the quota key", () => {
    const error = new QuotaError(3, 2);
    expect(error).toBeInstanceOf(Error);
    expect(error.name).toBe("QuotaError");
    expect(error.needed).toBe(3);
    expect(error.available).toBe(2);
    expect(error.limit).toBe("files.receive_quota_mib");
    expect(error.message).toBe("not enough room: 3 bytes needed, 2 available under files.receive_quota_mib");
  });
});

describe("NoSpaceError", () => {
  it("carries the needed and available bytes and the free-space key", () => {
    const error = new NoSpaceError(5, 4);
    expect(error).toBeInstanceOf(Error);
    expect(error.name).toBe("NoSpaceError");
    expect(error.needed).toBe(5);
    expect(error.available).toBe(4);
    expect(error.limit).toBe("files.min_free_mib");
    expect(error.message).toBe("not enough room: 5 bytes needed, 4 available under files.min_free_mib");
  });

  it("takes another limit", () => {
    expect(new NoSpaceError(1, 0, "files.min_free_mib").limit).toBe("files.min_free_mib");
  });
});
