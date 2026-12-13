import { create } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";

import { FileMessageSchema, FileOfferSchema } from "../../src/gen/pkg/peers/localpb/local_pb.js";
import { checkOffer, validOfferId } from "../../src/transfer/offerCheck.js";

const FINGERPRINT = "f".repeat(64);
const SHA = "a".repeat(64);
const OFFER_ID = "7c1e4d2a-1b3c-4d5e-8f90-123456789abc";

type OfferInit = Partial<{
  path: string;
  realPath: string;
  name: string;
  pathType: string;
  size: bigint;
  sha256: string;
  mode: number;
  owner: { uid: number; name: string } | undefined;
  modified: string;
  delivery: string;
  key: Uint8Array;
  note: string;
  mediaType: string;
}>;

function offerInit(overrides: OfferInit = {}) {
  return {
    path: "/home/alice/report.pdf",
    realPath: "/home/alice/report.pdf",
    name: "report.pdf",
    pathType: "file",
    size: 10n,
    sha256: SHA,
    mode: 0o644,
    owner: { uid: 1000, name: "alice" },
    modified: "2026-01-02T03:04:05Z",
    delivery: "inline",
    key: new Uint8Array(0),
    note: "",
    mediaType: "application/pdf",
    ...overrides,
  };
}

function check(overrides: OfferInit = {}, fingerprint = FINGERPRINT): string | undefined {
  const message = create(FileMessageSchema, {
    offerId: OFFER_ID,
    kind: { case: "offer", value: create(FileOfferSchema, offerInit(overrides)) },
  });
  return checkOffer(message, fingerprint);
}

describe("checkOffer", () => {
  it("passes a complete offer", () => {
    expect(check()).toBeUndefined();
    expect(
      check({ path: "/x/a", realPath: "/x/a", name: "a", pathType: "symlink" }),
    ).toBeUndefined();
    expect(check({ pathType: "symlink" })).toBeUndefined();
  });

  it("refuses a message that is not an offer", () => {
    const message = create(FileMessageSchema, { offerId: OFFER_ID });
    expect(checkOffer(message, FINGERPRINT)).toBe("offer");
  });

  it("checks the offer id", () => {
    expect(validOfferId(OFFER_ID)).toBe(true);
    // Any canonical lowercase UUID passes; the version and variant are not checked.
    expect(validOfferId("00000000-0000-0000-0000-000000000000")).toBe(true);
    expect(validOfferId("ffffffff-ffff-ffff-ffff-ffffffffffff")).toBe(true);
    for (const id of [
      OFFER_ID.toUpperCase(),
      OFFER_ID.replace(/-/g, ""),
      "7c1e4d2a-1b3c-4d5e-8f90-123456789abz",
      "",
    ]) {
      expect(validOfferId(id)).toBe(false);
      const message = create(FileMessageSchema, {
        offerId: id,
        kind: { case: "offer", value: create(FileOfferSchema, offerInit()) },
      });
      expect(checkOffer(message, FINGERPRINT)).toBe("offer_id");
    }
  });

  it("checks both paths", () => {
    const longName = "y".repeat(255);
    const atLimit = `/${"x".repeat(3839)}/${longName}`;
    const overLimit = `/${"x".repeat(3840)}/${longName}`;
    expect(atLimit.length).toBe(4096);
    expect(check({ path: "relative" })).toBe("path");
    expect(check({ path: overLimit, name: longName })).toBe("path");
    expect(check({ path: atLimit, name: longName })).toBeUndefined();
    expect(check({ realPath: "relative" })).toBe("real_path");
    expect(check({ realPath: overLimit })).toBe("real_path");
  });

  it("checks the name", () => {
    expect(check({ name: "", path: "/x/" })).toBe("name");
    expect(check({ name: ".", path: "/x/." })).toBe("name");
    expect(check({ name: "..", path: "/x/.." })).toBe("name");
    expect(check({ name: "a/b" })).toBe("name");
    expect(check({ name: "a\\b", path: "/x/a\\b" })).toBe("name");
    expect(check({ name: "a\u0001b", path: "/x/a\u0001b" })).toBe("name");
    expect(check({ name: "x".repeat(256), path: "/x/" + "x".repeat(256) })).toBe("name");
    expect(check({ name: "report" })).toBe("name");
    expect(check({ name: "x".repeat(255), path: "/x/" + "x".repeat(255) })).toBeUndefined();
  });

  it("measures a name and its paths by their exact bytes", () => {
    const nameBytes = Buffer.from(Array(255).fill(0xff));
    const replacement = "�".repeat(255);
    const pathBytes = Buffer.concat([Buffer.from("/"), nameBytes]);
    const message = create(FileMessageSchema, {
      offerId: OFFER_ID,
      kind: {
        case: "offer",
        value: create(FileOfferSchema, {
          ...offerInit(),
          path: "/" + replacement,
          pathBytes,
          realPath: "/" + replacement,
          realPathBytes: pathBytes,
          name: replacement,
          nameBytes,
        }),
      },
    });
    expect(checkOffer(message, FINGERPRINT)).toBeUndefined();

    const longer = Buffer.from(Array(256).fill(0xff));
    const tooLong = create(FileMessageSchema, {
      offerId: OFFER_ID,
      kind: {
        case: "offer",
        value: create(FileOfferSchema, {
          ...offerInit(),
          path: "/" + "�".repeat(256),
          pathBytes: Buffer.concat([Buffer.from("/"), longer]),
          name: "�".repeat(256),
          nameBytes: longer,
        }),
      },
    });
    expect(checkOffer(tooLong, FINGERPRINT)).toBe("name");
  });

  it("measures a path by its exact bytes though its replacement form is longer", () => {
    const component = Buffer.from(Array(260).fill(0xff));
    const componentText = "�".repeat(260);
    const nameBytes = Buffer.from("n".repeat(179));
    const pathBytes = Buffer.concat([
      Buffer.from("/"),
      ...Array.from({ length: 15 }, () => Buffer.concat([component, Buffer.from("/")])),
      nameBytes,
    ]);
    expect(pathBytes.length).toBe(4095);
    const path = "/" + Array.from({ length: 15 }, () => componentText + "/").join("") + "n".repeat(179);
    expect(Buffer.byteLength(path, "utf8")).toBeGreaterThan(4096);
    const message = create(FileMessageSchema, {
      offerId: OFFER_ID,
      kind: {
        case: "offer",
        value: create(FileOfferSchema, {
          ...offerInit(),
          path,
          pathBytes,
          realPath: path,
          realPathBytes: pathBytes,
          name: "n".repeat(179),
        }),
      },
    });
    expect(checkOffer(message, FINGERPRINT)).toBeUndefined();

    const over = create(FileMessageSchema, {
      offerId: OFFER_ID,
      kind: {
        case: "offer",
        value: create(FileOfferSchema, {
          ...offerInit(),
          path,
          pathBytes: Buffer.concat([pathBytes, Buffer.from([0xff])]),
          name: "n".repeat(179),
        }),
      },
    });
    expect(checkOffer(over, FINGERPRINT)).toBe("path");
  });

  it("refuses a bytes field that is valid UTF-8 or not the replacement form", () => {
    const validBytes = create(FileMessageSchema, {
      offerId: OFFER_ID,
      kind: {
        case: "offer",
        value: create(FileOfferSchema, { ...offerInit(), nameBytes: Buffer.from("report.pdf") }),
      },
    });
    expect(checkOffer(validBytes, FINGERPRINT)).toBe("name");

    const wrongReplacement = create(FileMessageSchema, {
      offerId: OFFER_ID,
      kind: {
        case: "offer",
        value: create(FileOfferSchema, {
          ...offerInit(),
          name: "report?pdf",
          nameBytes: Buffer.concat([Buffer.from("report"), Buffer.from([0xff]), Buffer.from(".pdf")]),
        }),
      },
    });
    expect(checkOffer(wrongReplacement, FINGERPRINT)).toBe("name");
  });

  it("checks the note and the owner name", () => {
    expect(check({ note: "x".repeat(4096) })).toBeUndefined();
    expect(check({ note: "x".repeat(4097) })).toBe("note");
    expect(check({ owner: { uid: 1, name: "x".repeat(256) } })).toBeUndefined();
    expect(check({ owner: { uid: 1, name: "x".repeat(257) } })).toBe("owner.name");
    expect(check({ owner: undefined })).toBeUndefined();
  });

  it("checks the media type", () => {
    for (const mediaType of [
      "",
      "text",
      "a/b/c",
      "a b/c",
      "a/b ".repeat(30),
      `a/${"b".repeat(64)}`,
      "/plain",
    ]) {
      expect(check({ mediaType })).toBe("media_type");
    }
    for (const mediaType of ["text/plain", "IMAGE/PNG", "application/vnd.x+y", "a/b"]) {
      expect(check({ mediaType })).toBeUndefined();
    }
  });

  it("checks the fingerprint the URL carries", () => {
    expect(check({}, "A".repeat(64))).toBe("url");
    expect(check({}, "f".repeat(63))).toBe("url");
    expect(check({}, "g".repeat(64))).toBe("url");
  });

  it("checks the permission bits", () => {
    expect(check({ mode: 0 })).toBeUndefined();
    expect(check({ mode: 0o7777 })).toBeUndefined();
    expect(check({ mode: -1 })).toBe("mode");
    expect(check({ mode: 0o10000 })).toBe("mode");
    expect(check({ mode: 1.5 })).toBe("mode");
  });

  it("checks the modification time", () => {
    for (const modified of [
      "not a date",
      "2026-02-30T00:00:00Z",
      "2026-01-02T03:04:05",
      "2026-13-02T03:04:05Z",
      "2026-01-02T24:00:00Z",
      "2026-01-02T03:04:05+24:00",
      "2026-01-02T03:04:05+00:60",
    ]) {
      expect(check({ modified })).toBe("modified");
    }
    for (const modified of [
      "2026-01-02T03:04:05Z",
      "2026-01-02T03:04:05.123456Z",
      "2026-01-02T03:04:05+07:30",
      "2024-02-29T00:00:00Z",
      "2026-12-31T23:59:60Z",
    ]) {
      expect(check({ modified })).toBeUndefined();
    }
  });

  it("checks the path type", () => {
    expect(check({ pathType: "directory" })).toBe("path_type");
    expect(check({ pathType: "" })).toBe("path_type");
  });

  it("checks the size and the digest", () => {
    expect(check({ size: -1n })).toBe("size");
    expect(check({ size: 9007199254740992n, delivery: "channel", key: new Uint8Array(32) })).toBe(
      "size",
    );
    expect(check({ sha256: "A".repeat(64) })).toBe("sha256");
    expect(check({ sha256: "a".repeat(63) })).toBe("sha256");
  });

  it("checks the delivery against the size", () => {
    expect(check({ size: 750_000n, delivery: "inline" })).toBeUndefined();
    expect(check({ size: 750_000n, delivery: "channel", key: new Uint8Array(32) })).toBe("delivery");
    expect(check({ size: 750_001n, delivery: "channel", key: new Uint8Array(32) })).toBeUndefined();
    expect(check({ size: 750_001n, delivery: "inline" })).toBe("delivery");
  });

  it("checks the key against the delivery", () => {
    expect(check({ size: 750_001n, delivery: "channel", key: new Uint8Array(31) })).toBe("key");
    expect(check({ size: 750_001n, delivery: "channel", key: new Uint8Array(33) })).toBe("key");
    expect(check({ size: 1n, delivery: "inline", key: new Uint8Array(1) })).toBe("key");
    expect(check({ size: 1n, delivery: "inline", key: new Uint8Array(31) })).toBe("key");
    expect(check({ size: 1n, delivery: "inline", key: new Uint8Array(32) })).toBe("key");
    expect(check({ size: 1n, delivery: "inline", key: new Uint8Array(33) })).toBe("key");
  });
});
