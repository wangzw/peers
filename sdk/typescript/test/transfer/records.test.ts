import { create } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";

import {
  SealedBodySchema,
  TransferRecordSchema,
} from "../../src/gen/pkg/peers/localpb/local_pb.js";
import {
  BLOCK_SIZE,
  MalformedBodyError,
  MAX_DATA_RECORD,
  RecordTooLargeError,
  ackLimit,
  ackOffsetReason,
  byteCapExceeded,
  clearAbortReason,
  dataRecordReason,
  marshalBody,
  marshalRecord,
  readyOffsetReason,
  sealedAbortReason,
  unmarshalBody,
  unmarshalRecord,
} from "../../src/transfer/records.js";

describe("record serialization", () => {
  it("accepts a record at the size bound and refuses one past it", () => {
    const atBound = marshalRecord({
      record: { case: "sealed", value: new Uint8Array(MAX_DATA_RECORD - 4) },
    });
    expect(atBound.length).toBe(MAX_DATA_RECORD);
    expect(unmarshalRecord(atBound).record.case).toBe("sealed");
    expect(() =>
      marshalRecord({ record: { case: "sealed", value: new Uint8Array(MAX_DATA_RECORD - 3) } }),
    ).toThrow(RecordTooLargeError);
    expect(() => unmarshalRecord(new Uint8Array(MAX_DATA_RECORD + 1))).toThrow(
      RecordTooLargeError,
    );
  });

  it("parses one body and refuses an empty one", () => {
    const raw = marshalBody({
      body: { case: "data", value: { offset: 0n, data: new Uint8Array(BLOCK_SIZE) } },
    });
    const body = unmarshalBody(raw);
    expect(body.body.case).toBe("data");
    expect(() => unmarshalBody(new Uint8Array(0))).toThrow(MalformedBodyError);
    expect(() => marshalBody(create(SealedBodySchema, {}))).toThrow(MalformedBodyError);
  });
});

describe("the Data record rules", () => {
  it.each([
    [0, BLOCK_SIZE, 2 * BLOCK_SIZE, undefined],
    [0, BLOCK_SIZE, BLOCK_SIZE, undefined],
    [BLOCK_SIZE, 10, BLOCK_SIZE + 10, undefined],
    [0, 0, BLOCK_SIZE, "protocol_error"],
    [0, BLOCK_SIZE + 1, 2 * BLOCK_SIZE, "protocol_error"],
    [0, 10, BLOCK_SIZE, "protocol_error"],
    [BLOCK_SIZE, BLOCK_SIZE, BLOCK_SIZE, "size_mismatch"],
    [0, BLOCK_SIZE, 10, "size_mismatch"],
  ])("dataRecordReason(%i, %i, %i) is %s", (offset, length, size, reason) => {
    expect(dataRecordReason(offset, length, size)).toBe(reason);
  });
});

describe("the Ready and Ack rules", () => {
  it.each([
    [0, 0, 0, 100, undefined],
    [BLOCK_SIZE, 0, BLOCK_SIZE, 2 * BLOCK_SIZE, undefined],
    [100, 0, 100, 100, undefined],
    [10, 0, 100, 100, "protocol_error"],
    [2 * BLOCK_SIZE, 0, BLOCK_SIZE, 2 * BLOCK_SIZE, "protocol_error"],
  ])("readyOffsetReason(%i, %i, %i, %i) is %s", (off, acked, sent, size, reason) => {
    expect(readyOffsetReason(off, acked, sent, size)).toBe(reason);
  });

  it.each([
    [1, 0, 1, undefined],
    [0, 0, 1, "protocol_error"],
    [2, 0, 1, "protocol_error"],
  ])("ackOffsetReason(%i, %i, %i) is %s", (off, acked, sent, reason) => {
    expect(ackOffsetReason(off, acked, sent)).toBe(reason);
  });

  it("bounds the Ack count and the data allowance", () => {
    expect(ackLimit(0, 0)).toBe(2);
    expect(ackLimit(4 * 1024 * 1024, 0)).toBe(3);
    expect(ackLimit(0, 10_000)).toBe(3);
    expect(ackLimit(4 * 1024 * 1024, 20_000)).toBe(5);
    expect(byteCapExceeded(2 * 100 + 64 * 1024 * 1024, 100)).toBe(false);
    expect(byteCapExceeded(2 * 100 + 64 * 1024 * 1024 + 1, 100)).toBe(true);
  });
});

describe("the abort reason sets", () => {
  it("allows only token_rejected and protocol_error in a clear Abort", () => {
    expect(clearAbortReason("token_rejected")).toBe(true);
    expect(clearAbortReason("protocol_error")).toBe(true);
    expect(clearAbortReason("checksum_mismatch")).toBe(false);
  });

  it("allows the closed failure set in a sealed Abort", () => {
    for (const reason of [
      "token_rejected",
      "size_mismatch",
      "checksum_mismatch",
      "source_changed",
      "write_failed",
      "no_space",
      "connection_lost",
      "expired",
      "cancelled",
      "protocol_error",
    ]) {
      expect(sealedAbortReason(reason), reason).toBe(true);
    }
    expect(sealedAbortReason("declined")).toBe(false);
  });
});

describe("the generated record", () => {
  it("carries the sealed field of an encoded record", () => {
    const sealed = new Uint8Array([1, 2, 3]);
    const record = unmarshalRecord(marshalRecord({ record: { case: "sealed", value: sealed } }));
    expect(record.record.case).toBe("sealed");
    if (record.record.case === "sealed") {
      expect(Array.from(record.record.value)).toEqual([1, 2, 3]);
    }
    expect(create(TransferRecordSchema, {}).record.case).toBeUndefined();
  });
});

describe("malformed input", () => {
  it("refuses a record that does not parse", () => {
    expect(() => unmarshalRecord(new Uint8Array([0xff, 0xff, 0xff, 0xff]))).toThrow();
  });

  it("refuses a sealed body that does not parse", () => {
    expect(() => unmarshalBody(new Uint8Array([0xff, 0xff, 0xff, 0xff]))).toThrow(
      MalformedBodyError,
    );
  });
});
