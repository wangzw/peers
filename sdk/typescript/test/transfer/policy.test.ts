import { create } from "@bufbuild/protobuf";
import { DurationSchema } from "@bufbuild/protobuf/wkt";
import { describe, expect, it } from "vitest";

import { FilePolicySchema, type FilePolicy } from "../../src/gen/pkg/peers/localpb/local_pb.js";
import {
  BLOCK_SIZE,
  INLINE_MAX,
  MAX_DATA_PART_BYTES,
  MAX_DETAIL_BYTES,
  MAX_MEDIA_TYPE,
  MAX_NAME_BYTES,
  MAX_NOTE_BYTES,
  MAX_OWNER_BYTES,
  MAX_PATH_BYTES,
  MAX_RESUMES,
  parsePolicy,
  READY_TIMEOUT,
  SEGMENT_BYTES,
  TransferError,
} from "../../src/transfer/policy.js";

function seconds(value: bigint, nanos = 0) {
  return create(DurationSchema, { seconds: value, nanos });
}

function policy(overrides: Partial<{
  receiveDir: string;
  receiveQuotaMib: bigint;
  minFreeMib: bigint;
  noWriteDirs: string[];
  neverSend: string[];
  offerLifetime: ReturnType<typeof seconds> | undefined;
  resumeWindow: ReturnType<typeof seconds> | undefined;
  stallTimeout: ReturnType<typeof seconds> | undefined;
}> = {}): FilePolicy {
  return create(FilePolicySchema, {
    receiveDir: overrides.receiveDir ?? "",
    receiveQuotaMib: overrides.receiveQuotaMib ?? 10240n,
    minFreeMib: overrides.minFreeMib ?? 1024n,
    noWriteDirs: overrides.noWriteDirs ?? ["/etc", "~/x", ".git"],
    neverSend: overrides.neverSend ?? ["/proc", "~/.ssh"],
    offerLifetime: "offerLifetime" in overrides ? overrides.offerLifetime : seconds(1800n),
    resumeWindow: "resumeWindow" in overrides ? overrides.resumeWindow : seconds(300n),
    stallTimeout: "stallTimeout" in overrides ? overrides.stallTimeout : seconds(120n),
  });
}

function refusal(call: () => unknown): TransferError {
  try {
    call();
  } catch (error) {
    if (error instanceof TransferError) {
      return error;
    }
    throw error;
  }
  throw new Error("the call was accepted");
}

describe("parsePolicy", () => {
  it("parses every member", () => {
    expect(
      parsePolicy(
        policy({
          receiveDir: "incoming",
          receiveQuotaMib: 2048n,
          minFreeMib: 0n,
          offerLifetime: seconds(60n),
          resumeWindow: seconds(0n, 500_000_000),
          stallTimeout: seconds(2n, 250_000_000),
        }),
      ),
    ).toEqual({
      receiveDir: "incoming",
      receiveQuotaMiB: 2048,
      minFreeMiB: 0,
      noWriteDirs: ["/etc", "~/x", ".git"],
      neverSend: ["/proc", "~/.ssh"],
      offerLifetime: 60_000,
      resumeWindow: 500,
      stallTimeout: 2250,
    });
  });

  it("refuses no policy at all", () => {
    const error = refusal(() => parsePolicy(undefined));
    expect(error.code).toBe("invalid_argument");
    expect(error.text).toContain("no policy");
    expect(error.message).toBe(error.text);
  });

  it("refuses a quota below its range, above it, and above the safe integer bound", () => {
    expect(refusal(() => parsePolicy(policy({ receiveQuotaMib: 0n }))).text).toContain(
      "files.receive_quota_mib",
    );
    expect(refusal(() => parsePolicy(policy({ receiveQuotaMib: 1048577n }))).text).toContain(
      "files.receive_quota_mib",
    );
    expect(
      refusal(() => parsePolicy(policy({ receiveQuotaMib: 9007199254740992n }))).text,
    ).toContain("files.receive_quota_mib");
  });

  it("refuses a free-space reserve above the safe integer bound", () => {
    expect(
      refusal(() => parsePolicy(policy({ minFreeMib: 9007199254740992n }))).text,
    ).toContain("files.min_free_mib");
  });

  it("refuses a missing duration, naming the member", () => {
    const cases: [() => FilePolicy, string][] = [
      [() => policy({ offerLifetime: undefined }), "files.offer_lifetime"],
      [() => policy({ resumeWindow: undefined }), "files.resume_window"],
      [() => policy({ stallTimeout: undefined }), "files.stall_timeout"],
    ];
    for (const [build, name] of cases) {
      const error = refusal(() => parsePolicy(build()));
      expect(error.text).toContain(name);
      expect(error.text).toContain("present and positive");
    }
  });

  it("refuses a zero and a negative duration, naming the value", () => {
    expect(refusal(() => parsePolicy(policy({ offerLifetime: seconds(0n) }))).text).toContain(
      "must be positive, got 0s",
    );
    expect(
      refusal(() => parsePolicy(policy({ resumeWindow: seconds(-5n) }))).text,
    ).toContain("must be positive, got -5s");
    expect(
      refusal(() => parsePolicy(policy({ stallTimeout: seconds(0n, -1) }))).text,
    ).toContain("must be positive");
  });

  it("writes a duration in Go's time.Duration String form", () => {
    expect(refusal(() => parsePolicy(policy({ offerLifetime: seconds(-90n) }))).text).toContain(
      "got -1m30s",
    );
    expect(
      refusal(() => parsePolicy(policy({ resumeWindow: seconds(0n, -500_000_000) }))).text,
    ).toContain("got -500ms");
    expect(
      refusal(() => parsePolicy(policy({ stallTimeout: seconds(0n, -1_500_000) }))).text,
    ).toContain("got -1.5ms");
  });

  it("judges positivity on the total duration, not on the sign of each part", () => {
    const error = refusal(() => parsePolicy(policy({ offerLifetime: seconds(1n, -2_000_000_000) })));
    expect(error.text).toContain("files.offer_lifetime");
    expect(error.text).toContain("must be positive, got -1s");
  });

  it("accepts an absolute entry, a home entry and one component, and refuses the rest", () => {
    expect(() => parsePolicy(policy({ noWriteDirs: ["/etc", "~/x", ".git"] }))).not.toThrow();
    for (const entry of ["", "a/b", "../x"]) {
      expect(refusal(() => parsePolicy(policy({ noWriteDirs: [entry] }))).text).toContain(
        "files.no_write_dirs",
      );
    }
  });

  it("accepts an absolute and a home entry for never-send, and refuses the rest", () => {
    expect(() => parsePolicy(policy({ neverSend: ["/x", "~/y"] }))).not.toThrow();
    for (const entry of ["", "relative", ".git"]) {
      expect(refusal(() => parsePolicy(policy({ neverSend: [entry] }))).text).toContain(
        "files.never_send",
      );
    }
  });

  it("copies the entry lists", () => {
    const input = policy();
    const parsed = parsePolicy(input);
    input.noWriteDirs.push("/late");
    expect(parsed.noWriteDirs).not.toContain("/late");
  });
});

describe("the fixed sizes", () => {
  it("are the values the contract fixes", () => {
    expect(INLINE_MAX).toBe(750_000);
    expect(BLOCK_SIZE).toBe(65_536);
    expect(MAX_PATH_BYTES).toBe(4096);
    expect(MAX_NOTE_BYTES).toBe(4096);
    expect(MAX_NAME_BYTES).toBe(255);
    expect(MAX_OWNER_BYTES).toBe(256);
    expect(MAX_MEDIA_TYPE).toBe(127);
    expect(MAX_DETAIL_BYTES).toBe(256);
    expect(MAX_DATA_PART_BYTES).toBe(131_072);
    expect(SEGMENT_BYTES).toBe(67_108_864);
    expect(MAX_RESUMES).toBe(16);
    expect(READY_TIMEOUT).toBe(30_000);
  });
});
