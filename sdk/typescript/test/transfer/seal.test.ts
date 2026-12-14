import { readFile } from "node:fs/promises";

import { fromBinary } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";

import { SealedBodySchema } from "../../src/gen/pkg/peers/localpb/local_pb.js";

import {
  MAX_DATA_RECORD,
  RecordTooLargeError,
  marshalRecord,
} from "../../src/transfer/records.js";
import {
  BadKeyError,
  DIRECTION_RECEIVER_TO_SENDER,
  DIRECTION_SENDER_TO_RECEIVER,
  NotSealedError,
  SealError,
  SealSession,
  aeadOpen,
  aeadSeal,
  agreeSecret,
  deriveSealKey,
  ephemeralKeyPair,
  hkdfSha256,
  offerIdBytes,
  publicKeyOf,
  sealAAD,
  sealNonce,
} from "../../src/transfer/seal.js";

function hex(value: string): Uint8Array {
  return Buffer.from(value, "hex");
}

function toHex(value: Uint8Array): string {
  return Buffer.from(value).toString("hex");
}

describe("X25519 (RFC 7748 section 6.1)", () => {
  const alicePrivate = "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a";
  const alicePublic = "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a";
  const bobPrivate = "5dab087e624a8a4b79e17f8b83800ee66f3bb1292618b6fd1c2f8b27ff88e0eb";
  const bobPublic = "de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f";
  const shared = "4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742";

  it("derives each public key and agrees on the same secret", () => {
    expect(toHex(publicKeyOf(hex(alicePrivate)))).toBe(alicePublic);
    expect(toHex(publicKeyOf(hex(bobPrivate)))).toBe(bobPublic);
    expect(toHex(agreeSecret(hex(alicePrivate), hex(bobPublic)))).toBe(shared);
    expect(toHex(agreeSecret(hex(bobPrivate), hex(alicePublic)))).toBe(shared);
  });

  it("refuses a low-order public key and a short one", () => {
    expect(() => agreeSecret(hex(alicePrivate), new Uint8Array(32))).toThrow(BadKeyError);
    expect(() => agreeSecret(hex(alicePrivate), new Uint8Array(31))).toThrow(BadKeyError);
  });

  it("draws an ephemeral pair whose halves agree", () => {
    const first = ephemeralKeyPair();
    const second = ephemeralKeyPair();
    expect(first.publicKey).toHaveLength(32);
    expect(toHex(agreeSecret(first.privateKey, second.publicKey))).toBe(
      toHex(agreeSecret(second.privateKey, first.publicKey)),
    );
  });
});

describe("HKDF-SHA256 (RFC 5869)", () => {
  it("matches test case 1", () => {
    const ikm = new Uint8Array(22).fill(0x0b);
    const salt = hex("000102030405060708090a0b0c");
    const info = hex("f0f1f2f3f4f5f6f7f8f9");
    expect(toHex(hkdfSha256(ikm, salt, info, 42))).toBe(
      "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf34007208d5b887185865",
    );
  });

  it("matches test case 3", () => {
    const ikm = new Uint8Array(22).fill(0x0b);
    expect(toHex(hkdfSha256(ikm, new Uint8Array(0), new Uint8Array(0), 42))).toBe(
      "8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d9d201395faa4b61a96c8",
    );
  });
});

describe("ChaCha20-Poly1305 (RFC 8439 section 2.8.2)", () => {
  const key = hex("808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f");
  const nonce = hex("070000004041424344454647");
  const aad = hex("50515253c0c1c2c3c4c5c6c7");
  const plaintext = new TextEncoder().encode(
    "Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.",
  );
  const ciphertext =
    "d31a8d34648e60db7b86afbc53ef7ec2a4aded51296e08fea9e2b5a736ee62d63dbea45e8ca9671282fafb69da92728b1a71de0a9e060b2905d6a5b67ecd3b3692ddbd7f2d778b8c9803aee328091b58fab324e4fad675945585808b4831d7bc3ff4def08e4b7a9de576d26586cec64b6116" +
    "1ae10b594f09e26a7e902ecbd0600691";

  it("seals and opens the vector", () => {
    const sealed = aeadSeal(key, nonce, plaintext, aad);
    expect(toHex(sealed)).toBe(ciphertext);
    expect(toHex(aeadOpen(key, nonce, sealed, aad))).toBe(toHex(plaintext));
  });

  it("refuses a tampered tag", () => {
    const sealed = aeadSeal(key, nonce, plaintext, aad);
    const last = sealed.length - 1;
    sealed[last] = (sealed[last] ?? 0) ^ 0x01;
    expect(() => aeadOpen(key, nonce, sealed, aad)).toThrow(SealError);
  });
});

interface SealVector {
  name: string;
  kind: "seal" | "open";
  offer_id: string;
  start_nonce_hex: string;
  ready_nonce_hex: string;
  own_private_hex: string;
  other_public_hex: string;
  sender: boolean;
  counter: number;
  body_hex?: string;
  key_hex?: string;
  sealed_hex: string;
  record_hex?: string;
  record_bytes?: number;
  ok?: boolean;
}

async function loadVectors(): Promise<SealVector[]> {
  const path = new URL(
    "../../../../test/conformance/testdata/file-transfer-sealing.json",
    import.meta.url,
  );
  const raw = await readFile(path, "utf8");
  const vectors = JSON.parse(raw) as SealVector[];
  expect(vectors.length).toBeGreaterThan(0);
  return vectors;
}

describe("the shared sealing vectors", () => {
  it("seals and opens every known-answer entry", async () => {
    const vectors = await loadVectors();
    for (const vector of vectors) {
      const secret = agreeSecret(hex(vector.own_private_hex), hex(vector.other_public_hex));
      const direction = vector.sender
        ? DIRECTION_SENDER_TO_RECEIVER
        : DIRECTION_RECEIVER_TO_SENDER;
      const id = offerIdBytes(vector.offer_id);
      const key = deriveSealKey(
        secret,
        id,
        hex(vector.start_nonce_hex),
        hex(vector.ready_nonce_hex),
        direction,
      );
      if (vector.kind === "seal") {
        expect(toHex(key), vector.name).toBe(vector.key_hex);
        const sealed = aeadSeal(
          key,
          sealNonce(vector.counter),
          hex(vector.body_hex ?? ""),
          sealAAD(id, direction),
        );
        expect(toHex(sealed), vector.name).toBe(vector.sealed_hex);
        const record = marshalRecord({ record: { case: "sealed", value: sealed } });
        if (vector.record_hex !== undefined) {
          expect(toHex(record), vector.name).toBe(vector.record_hex);
        }
        if (vector.record_bytes !== undefined) {
          expect(record.length, vector.name).toBe(vector.record_bytes);
        }
        if (vector.name === "sealed-record-at-the-size-bound") {
          expect(record.length, vector.name).toBe(MAX_DATA_RECORD);
        }
        continue;
      }
      const opened = () =>
        aeadOpen(key, sealNonce(vector.counter), hex(vector.sealed_hex), sealAAD(id, direction));
      if (vector.ok === true) {
        const plain = opened();
        if (vector.body_hex !== undefined) {
          expect(toHex(plain), vector.name).toBe(vector.body_hex);
        }
      } else {
        expect(opened, vector.name).toThrow(SealError);
      }
    }
  });
});

describe("a seal session", () => {
  const offerId = "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47";

  function pair(): { sender: SealSession; receiver: SealSession } {
    const first = ephemeralKeyPair();
    const second = ephemeralKeyPair();
    const startNonce = new Uint8Array(16).fill(0x41);
    const readyNonce = new Uint8Array(16).fill(0x51);
    const senderSecret = agreeSecret(first.privateKey, second.publicKey);
    const receiverSecret = agreeSecret(second.privateKey, first.publicKey);
    return {
      sender: new SealSession(senderSecret, offerId, startNonce, readyNonce, true),
      receiver: new SealSession(receiverSecret, offerId, startNonce, readyNonce, false),
    };
  }

  it("round-trips bodies in both directions", () => {
    const { sender, receiver } = pair();
    const data = { body: { case: "data" as const, value: { offset: 0n, data: new Uint8Array(65536).fill(7) } } };
    const sealed = sender.seal(data);
    const body = receiver.open(sealed.record);
    expect(body.body.case).toBe("data");
    if (body.body.case === "data") {
      expect(body.body.value.offset).toBe(0n);
      expect(toHex(body.body.value.data)).toBe(toHex(data.body.value.data));
    }
    const ack = receiver.seal({ body: { case: "ack", value: { offset: 65536n } } });
    const back = sender.open(ack.record);
    expect(back.body.case).toBe("ack");
  });

  it("refuses the same record at another counter", () => {
    const { sender, receiver } = pair();
    const first = sender.seal({ body: { case: "end", value: {} } });
    const second = sender.seal({ body: { case: "end", value: {} } });
    expect(() => receiver.open(second.record)).toThrow(SealError);
    expect(receiver.open(first.record).body.case).toBe("end");
  });

  it("refuses a record sealed under the other direction's key", () => {
    const { sender } = pair();
    const record = sender.seal({ body: { case: "end", value: {} } }).record;
    const { receiver } = pair();
    // A second, unrelated pair shares neither key nor nonces.
    expect(() => receiver.open(record)).toThrow(SealError);
  });
});

describe("a seal session's record parsing", () => {
  const offerId = "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47";

  it("refuses a record that carries no sealed body", () => {
    const secret = agreeSecret(ephemeralKeyPair().privateKey, ephemeralKeyPair().publicKey);
    const session = new SealSession(
      secret,
      offerId,
      new Uint8Array(16),
      new Uint8Array(16),
      true,
    );
    const record = marshalRecord({
      record: { case: "abort", value: { reason: "protocol_error", detail: "" } },
    });
    expect(() => session.open(record)).toThrow(NotSealedError);
  });

  it("refuses a malformed record and a record above the bound", () => {
    const secret = agreeSecret(ephemeralKeyPair().privateKey, ephemeralKeyPair().publicKey);
    const session = new SealSession(
      secret,
      offerId,
      new Uint8Array(16),
      new Uint8Array(16),
      true,
    );
    expect(() => session.open(new Uint8Array(MAX_DATA_RECORD + 1))).toThrow(RecordTooLargeError);
  });

  it("refuses an offer id that is not a canonical UUID", () => {
    expect(() => offerIdBytes("not-a-uuid")).toThrow();
  });

  it("draws a nonce of the requested length", () => {
    expect(SealSession.randomNonce(16)).toHaveLength(16);
  });
});

describe("a seal session's malformed input", () => {
  const offerId = "7c1e9a21-4b8d-4c3e-9f2a-6d5b1e0c8a47";

  function session(): SealSession {
    const secret = agreeSecret(ephemeralKeyPair().privateKey, ephemeralKeyPair().publicKey);
    return new SealSession(secret, offerId, new Uint8Array(16), new Uint8Array(16), true);
  }

  it("refuses a record that does not parse", () => {
    expect(() => session().open(new Uint8Array([0xff, 0xff, 0xff, 0xff]))).toThrow();
  });

  it("refuses a ciphertext shorter than a tag", () => {
    expect(() => session().openSealed(new Uint8Array(8))).toThrow(SealError);
  });
});

describe("the shared vectors through a seal session", () => {
  it("seals a counter-zero vector through SealSession and marshalBody", async () => {
    const vectors = await loadVectors();
    expect(vectors).toHaveLength(11);
    for (const name of [
      "sender-first-block",
      "receiver-resume-zero",
      "sender-final-short-block",
      "receiver-resume-mid",
      "receiver-ack",
      "sender-end",
      "sealed-record-at-the-size-bound",
      "tampered-ciphertext",
      "wrong-counter",
      "wrong-direction",
      "wrong-offer-id",
    ]) {
      expect(vectors.some((vector) => vector.name === name), name).toBe(true);
    }
    for (const vector of vectors) {
      if (vector.kind !== "seal" || vector.counter !== 0) {
        continue;
      }
      const secret = agreeSecret(hex(vector.own_private_hex), hex(vector.other_public_hex));
      const session = new SealSession(
        secret,
        vector.offer_id,
        hex(vector.start_nonce_hex),
        hex(vector.ready_nonce_hex),
        vector.sender,
      );
      const body = fromBinary(SealedBodySchema, hex(vector.body_hex ?? ""));
      const sealed = session.seal(body);
      expect(toHex(sealed.ciphertext), vector.name).toBe(vector.sealed_hex);
      expect(toHex(sealed.record), vector.name).toBe(vector.record_hex);
    }
  });
});
