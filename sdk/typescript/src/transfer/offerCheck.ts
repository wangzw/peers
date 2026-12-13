/**
 * The offer check the receiving engine runs on every offer, and the canonical
 * offer-id rule. It is the counterpart of the Go engine's CheckOffer and
 * ValidOfferID.
 */

import { cc } from "../unicodeTables.js";
import type { FileMessage } from "../gen/pkg/peers/localpb/local_pb.js";
import { exactBytes, replaceInvalid, utf8 } from "./bytes.js";
import {
  INLINE_MAX,
  MAX_MEDIA_TYPE,
  MAX_NAME_BYTES,
  MAX_NOTE_BYTES,
  MAX_OWNER_BYTES,
  MAX_PATH_BYTES,
} from "./policy.js";

const OFFER_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const SHA256 = /^[0-9a-f]{64}$/;
const FINGERPRINT = /^[0-9a-f]{64}$/;
const MEDIA_PART = /^[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*$/;
const TIMESTAMP =
  /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(?:Z|[+-](\d{2}):(\d{2}))$/;
const MAX_SIZE = 9_007_199_254_740_991n;

/** Returns whether id is a canonical lowercase UUID. */
export function validOfferId(id: string): boolean {
  return OFFER_ID.test(id);
}

/**
 * Runs the offer check; `fromFingerprint` is the full fingerprint of the
 * Broker the offer came from. It returns the first failing member's name, or
 * undefined when the offer passes.
 */
export function checkOffer(message: FileMessage, fromFingerprint: string): string | undefined {
  if (message.kind.case !== "offer") {
    return "offer";
  }
  const offer = message.kind.value;
  if (!validOfferId(message.offerId)) {
    return "offer_id";
  }
  const path = exactBytes(offer.path, offer.pathBytes);
  if (path === undefined || path[0] !== 0x2f || path.length > MAX_PATH_BYTES) {
    return "path";
  }
  const realPath = exactBytes(offer.realPath, offer.realPathBytes);
  if (realPath === undefined || realPath[0] !== 0x2f || realPath.length > MAX_PATH_BYTES) {
    return "real_path";
  }
  const name = exactBytes(offer.name, offer.nameBytes);
  if (name === undefined || componentRuleBytes(name) !== undefined || !name.equals(baseNameBytes(path))) {
    return "name";
  }
  if (byteLength(offer.note) > MAX_NOTE_BYTES) {
    return "note";
  }
  if (byteLength(offer.owner?.name ?? "") > MAX_OWNER_BYTES) {
    return "owner.name";
  }
  if (!validMediaType(offer.mediaType)) {
    return "media_type";
  }
  if (!FINGERPRINT.test(fromFingerprint)) {
    return "url";
  }
  if (!Number.isInteger(offer.mode) || offer.mode < 0 || offer.mode > 0o7777) {
    return "mode";
  }
  if (!validTimestamp(offer.modified)) {
    return "modified";
  }
  if (offer.pathType !== "file" && offer.pathType !== "symlink") {
    return "path_type";
  }
  if (offer.size < 0n || offer.size > MAX_SIZE) {
    return "size";
  }
  if (!SHA256.test(offer.sha256)) {
    return "sha256";
  }
  const delivery = offer.size <= BigInt(INLINE_MAX) ? "inline" : "channel";
  if (offer.delivery !== delivery) {
    return "delivery";
  }
  if (delivery === "channel" ? offer.key.length !== 32 : offer.key.length !== 0) {
    return "key";
  }
  return undefined;
}

/** byteLength counts the UTF-8 bytes of value. */
function byteLength(value: string): number {
  return Buffer.byteLength(value, "utf8");
}

/** baseNameBytes returns the last component of a path's exact bytes. */
function baseNameBytes(value: Uint8Array): Buffer {
  let cut = -1;
  for (let index = value.length - 1; index >= 0; index--) {
    if (value[index] === 0x2f) {
      cut = index;
      break;
    }
  }
  return Buffer.from(value.subarray(cut + 1));
}

/** componentRule returns the rule a name breaks as a phrase, or undefined when it passes. */
export function componentRule(name: string): string | undefined {
  return componentRuleBytes(utf8(name));
}

/** componentRuleBytes returns the rule exact name bytes break, or undefined when they pass. */
function componentRuleBytes(bytes: Uint8Array): string | undefined {
  const text = replaceInvalid(bytes);
  if (
    bytes.length === 0 ||
    bytes.includes(0x2f) ||
    bytes.includes(0x5c) ||
    bytes.includes(0x00) ||
    text === "." ||
    text === ".." ||
    hasControl(text)
  ) {
    return "it contains a backslash or a control character";
  }
  if (bytes.length > MAX_NAME_BYTES) {
    return "it is longer than 255 bytes";
  }
  return undefined;
}

/** hasControl reports whether value holds a code point of category Cc. */
function hasControl(value: string): boolean {
  for (const char of value) {
    const code = char.codePointAt(0) ?? 0;
    let low = 0;
    let high = cc.length / 2 - 1;
    while (low <= high) {
      const middle = (low + high) >> 1;
      const start = cc[middle * 2] ?? 0;
      const end = cc[middle * 2 + 1] ?? -1;
      if (code < start) {
        high = middle - 1;
      } else if (code > end) {
        low = middle + 1;
      } else {
        return true;
      }
    }
  }
  return false;
}

/** validMediaType reports whether value is a type/subtype of the form the offer carries. */
export function validMediaType(value: string): boolean {
  if (value.length === 0 || byteLength(value) > MAX_MEDIA_TYPE) {
    return false;
  }
  const slash = value.indexOf("/");
  if (slash < 0 || value.indexOf("/", slash + 1) >= 0) {
    return false;
  }
  const type = value.slice(0, slash);
  const subtype = value.slice(slash + 1);
  return (
    byteLength(type) <= 63 &&
    byteLength(subtype) <= 63 &&
    MEDIA_PART.test(type) &&
    MEDIA_PART.test(subtype)
  );
}

/** validTimestamp reports whether value is an RFC 3339 date and time. */
export function validTimestamp(value: string): boolean {
  const match = TIMESTAMP.exec(value);
  if (match === null) {
    return false;
  }
  const [, year, month, day, hour, minute, second, offsetHour, offsetMinute] = match;
  const y = Number(year);
  const mo = Number(month);
  const d = Number(day);
  const h = Number(hour);
  const mi = Number(minute);
  const s = Number(second);
  if (mo < 1 || mo > 12 || d < 1 || h > 23 || mi > 59 || s > 60) {
    return false;
  }
  const days = new Date(Date.UTC(y, mo, 0)).getUTCDate();
  if (d > days) {
    return false;
  }
  if (offsetHour !== undefined && (Number(offsetHour) > 23 || Number(offsetMinute) > 59)) {
    return false;
  }
  return true;
}
