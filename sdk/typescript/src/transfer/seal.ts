/**
 * The X25519 key agreement, HKDF-SHA256 key derivation and ChaCha20-Poly1305
 * sealing of one file-transfer connection, the TypeScript form of
 * design-sdk-transfer.md "Keys and Sealing".
 */

import {
  createCipheriv,
  createDecipheriv,
  createPrivateKey,
  createPublicKey,
  diffieHellman,
  generateKeyPairSync,
  hkdfSync,
  randomBytes,
} from "node:crypto";

import type { MessageInitShape } from "@bufbuild/protobuf";

import {
  SealedBodySchema,
  type SealedBody,
} from "../gen/pkg/peers/localpb/local_pb.js";
import { validOfferId } from "./offerCheck.js";
import {
  MalformedBodyError,
  MalformedRecordError,
  marshalBody,
  marshalRecord,
  RecordTooLargeError,
  unmarshalBody,
  unmarshalRecord,
} from "./records.js";

/** The length of one direction's key, in bytes. */
export const KEY_BYTES = 32;

/** The length of an AEAD nonce, in bytes. */
export const NONCE_BYTES = 12;

/** The length of a Start or Ready nonce, in bytes. */
export const START_NONCE_BYTES = 16;

/** The direction byte of the sender's key. */
export const DIRECTION_SENDER_TO_RECEIVER = 0x01;

/** The direction byte of the receiver's key. */
export const DIRECTION_RECEIVER_TO_SENDER = 0x02;

const INFO_PREFIX = Buffer.from("peers-file v1", "ascii");

/** Refuses a key agreement that yields no usable secret. */
export class BadKeyError extends Error {
  constructor() {
    super("the key agreement produced no secret");
    this.name = "BadKeyError";
  }
}

/** Refuses a sealed body that does not authenticate or decode. */
export class SealError extends Error {
  constructor() {
    super("a sealed body does not authenticate");
    this.name = "SealError";
  }
}

/** Refuses a record that carries no sealed body. */
export class NotSealedError extends Error {
  constructor() {
    super("the record carries no sealed body");
    this.name = "NotSealedError";
  }
}

/** One ephemeral X25519 key pair, as raw 32-byte keys. */
export interface EphemeralKey {
  readonly privateKey: Uint8Array;
  readonly publicKey: Uint8Array;
}

/** Draws one side's ephemeral X25519 key pair. */
export function ephemeralKeyPair(): EphemeralKey {
  const { privateKey, publicKey } = generateKeyPairSync("x25519");
  const priv = privateKey.export({ format: "jwk" }).d;
  const pub = publicKey.export({ format: "jwk" }).x;
  if (priv === undefined || pub === undefined) {
    throw new BadKeyError();
  }
  return { privateKey: Buffer.from(priv, "base64url"), publicKey: Buffer.from(pub, "base64url") };
}

const PKCS8_X25519_PREFIX = Buffer.from("302e020100300506032b656e04220420", "hex");
const SPKI_X25519_PREFIX = Buffer.from("302a300506032b656e032100", "hex");

function privateKeyObject(privateKey: Uint8Array) {
  if (privateKey.length !== KEY_BYTES) {
    throw new BadKeyError();
  }
  try {
    return createPrivateKey({
      key: Buffer.concat([PKCS8_X25519_PREFIX, Buffer.from(privateKey)]),
      format: "der",
      type: "pkcs8",
    });
  } catch {
    throw new BadKeyError();
  }
}

function publicKeyObject(publicKey: Uint8Array) {
  if (publicKey.length !== KEY_BYTES) {
    throw new BadKeyError();
  }
  try {
    return createPublicKey({
      key: Buffer.concat([SPKI_X25519_PREFIX, Buffer.from(publicKey)]),
      format: "der",
      type: "spki",
    });
  } catch {
    throw new BadKeyError();
  }
}

/** Returns the X25519 public key of a private key. */
export function publicKeyOf(privateKey: Uint8Array): Uint8Array {
  const key = privateKeyObject(privateKey);
  const pub = createPublicKey(key).export({ format: "jwk" }).x;
  if (pub === undefined) {
    throw new BadKeyError();
  }
  return Buffer.from(pub, "base64url");
}

/**
 * Returns the X25519 shared secret of a private key and the other side's public
 * key. It refuses a malformed key and the all-zero secret of a low-order point.
 */
export function agreeSecret(
  privateKey: Uint8Array,
  otherPublic: Uint8Array,
): Uint8Array {
  const priv = privateKeyObject(privateKey);
  const pub = publicKeyObject(otherPublic);
  let secret: Buffer;
  try {
    secret = diffieHellman({ privateKey: priv, publicKey: pub });
  } catch {
    throw new BadKeyError();
  }
  if (secret.every((byte) => byte === 0)) {
    throw new BadKeyError();
  }
  return secret;
}

/** Derives a key with HKDF-SHA256, the primitive the seal keys come from. */
export function hkdfSha256(
  ikm: Uint8Array,
  salt: Uint8Array,
  info: Uint8Array,
  length: number,
): Uint8Array {
  return Buffer.from(hkdfSync("sha256", ikm, salt, info, length));
}

/** Decodes a canonical UUID to its 16 bytes, refusing any other form. */
export function offerIdBytes(offerId: string): Uint8Array {
  if (!validOfferId(offerId)) {
    throw new Error(`"${offerId}" is not a canonical UUID`);
  }
  return Buffer.from(offerId.replace(/-/g, ""), "hex");
}

function offerIdOrBytes(offerId: string | Uint8Array): Uint8Array {
  return typeof offerId === "string" ? offerIdBytes(offerId) : offerId;
}

/**
 * Derives one connection's key for one direction from the shared secret, the
 * offer id and the connection's nonces.
 */
export function deriveSealKey(
  secret: Uint8Array,
  offerId: string | Uint8Array,
  startNonce: Uint8Array,
  readyNonce: Uint8Array,
  direction: number,
): Uint8Array {
  if (startNonce.length !== START_NONCE_BYTES || readyNonce.length !== START_NONCE_BYTES) {
    throw new Error("a Start or Ready nonce is not 16 bytes");
  }
  const id = offerIdOrBytes(offerId);
  const salt = Buffer.concat([id, startNonce, readyNonce]);
  const info = Buffer.concat([INFO_PREFIX, Buffer.from([direction])]);
  return hkdfSha256(secret, salt, info, KEY_BYTES);
}

/** Returns the 12-byte big-endian nonce of one sealed body. */
export function sealNonce(counter: number | bigint): Uint8Array {
  const nonce = Buffer.alloc(NONCE_BYTES);
  nonce.writeBigUInt64BE(BigInt(counter), NONCE_BYTES - 8);
  return nonce;
}

/** Returns the associated data of one direction's sealed bodies. */
export function sealAAD(offerId: string | Uint8Array, direction: number): Uint8Array {
  return Buffer.concat([offerIdOrBytes(offerId), Buffer.from([direction])]);
}

/** Seals one plaintext with ChaCha20-Poly1305, appending the tag. */
export function aeadSeal(
  key: Uint8Array,
  nonce: Uint8Array,
  plaintext: Uint8Array,
  aad: Uint8Array,
): Uint8Array {
  const cipher = createCipheriv("chacha20-poly1305", key, nonce, { authTagLength: 16 });
  cipher.setAAD(aad, { plaintextLength: plaintext.length });
  const body = Buffer.concat([cipher.update(plaintext), cipher.final()]);
  return Buffer.concat([body, cipher.getAuthTag()]);
}

/** Opens one ChaCha20-Poly1305 ciphertext with its trailing tag. */
export function aeadOpen(
  key: Uint8Array,
  nonce: Uint8Array,
  ciphertext: Uint8Array,
  aad: Uint8Array,
): Uint8Array {
  if (ciphertext.length < 16) {
    throw new SealError();
  }
  const body = ciphertext.subarray(0, ciphertext.length - 16);
  const tag = ciphertext.subarray(ciphertext.length - 16);
  const decipher = createDecipheriv("chacha20-poly1305", key, nonce, { authTagLength: 16 });
  decipher.setAAD(aad, { plaintextLength: body.length });
  decipher.setAuthTag(tag);
  try {
    return Buffer.concat([decipher.update(body), decipher.final()]);
  } catch {
    throw new SealError();
  }
}

/**
 * The keys and counters of one file-transfer connection. A new connection, a
 * resume included, builds a new session.
 */
export class SealSession {
  private readonly offerId: Uint8Array;
  private readonly sendDirection: number;
  private readonly receiveDirection: number;
  private readonly sendKey: Uint8Array;
  private readonly receiveKey: Uint8Array;
  private sendCount = 0;
  private receiveCount = 0;

  constructor(
    secret: Uint8Array,
    offerId: string | Uint8Array,
    startNonce: Uint8Array,
    readyNonce: Uint8Array,
    sender: boolean,
  ) {
    this.offerId = offerIdOrBytes(offerId);
    this.sendDirection = sender ? DIRECTION_SENDER_TO_RECEIVER : DIRECTION_RECEIVER_TO_SENDER;
    this.receiveDirection = sender ? DIRECTION_RECEIVER_TO_SENDER : DIRECTION_SENDER_TO_RECEIVER;
    this.sendKey = deriveSealKey(secret, this.offerId, startNonce, readyNonce, this.sendDirection);
    this.receiveKey = deriveSealKey(
      secret,
      this.offerId,
      startNonce,
      readyNonce,
      this.receiveDirection,
    );
  }

  /** Seals one body and returns its ciphertext, advancing the sending counter. */
  sealBody(body: MessageInitShape<typeof SealedBodySchema>): Uint8Array {
    const plain = marshalBody(body);
    const ciphertext = aeadSeal(
      this.sendKey,
      sealNonce(this.sendCount),
      plain,
      sealAAD(this.offerId, this.sendDirection),
    );
    this.sendCount += 1;
    return ciphertext;
  }

  /** Seals one body and returns its ciphertext and the record that carries it. */
  seal(body: MessageInitShape<typeof SealedBodySchema>): {
    ciphertext: Uint8Array;
    record: Uint8Array;
  } {
    const ciphertext = this.sealBody(body);
    const record = marshalRecord({
      record: { case: "sealed", value: ciphertext },
    });
    return { ciphertext, record };
  }

  /** Opens one sealed body's ciphertext, advancing the receiving counter. */
  openSealed(ciphertext: Uint8Array): SealedBody {
    const plain = aeadOpen(
      this.receiveKey,
      sealNonce(this.receiveCount),
      ciphertext,
      sealAAD(this.offerId, this.receiveDirection),
    );
    this.receiveCount += 1;
    try {
      return unmarshalBody(plain);
    } catch (error) {
      if (error instanceof MalformedBodyError) {
        throw error;
      }
      throw new SealError();
    }
  }

  /** Opens the body of one sealed record. */
  open(record: Uint8Array): SealedBody {
    let parsed;
    try {
      parsed = unmarshalRecord(record);
    } catch (error) {
      if (error instanceof RecordTooLargeError || error instanceof MalformedRecordError) {
        throw error;
      }
      throw new SealError();
    }
    if (parsed.record.case !== "sealed") {
      throw new NotSealedError();
    }
    return this.openSealed(parsed.record.value);
  }

  /** Draws `count` random bytes, for a caller that needs a nonce. */
  static randomNonce(count: number = START_NONCE_BYTES): Uint8Array {
    return randomBytes(count);
  }
}
