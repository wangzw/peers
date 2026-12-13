/**
 * The two refusals of the receiving directory's room check: the receiving
 * area's quota and the volume's free space. The counterpart of the Go
 * engine's ErrQuota and ErrNoSpace.
 */

/**
 * The receiving area's quota would be exceeded. `needed` is the file's size
 * and `available` the room left under `limit`.
 */
export class QuotaError extends Error {
  /** The bytes the file needs. */
  readonly needed: number;
  /** The bytes available under the limit. */
  readonly available: number;
  /** The configuration key the limit comes from. */
  readonly limit: string;

  constructor(needed: number, available: number, limit = "files.receive_quota_mib") {
    super(`not enough room: ${needed} bytes needed, ${available} available under ${limit}`);
    this.name = "QuotaError";
    this.needed = needed;
    this.available = available;
    this.limit = limit;
  }
}

/**
 * The volume would keep less free space than the policy reserves. `needed`
 * is the file's size and `available` the room left above the reserve.
 */
export class NoSpaceError extends Error {
  /** The bytes the file needs. */
  readonly needed: number;
  /** The bytes available above the reserve. */
  readonly available: number;
  /** The configuration key the reserve comes from. */
  readonly limit: string;

  constructor(needed: number, available: number, limit = "files.min_free_mib") {
    super(`not enough room: ${needed} bytes needed, ${available} available under ${limit}`);
    this.name = "NoSpaceError";
    this.needed = needed;
    this.available = available;
    this.limit = limit;
  }
}
