/**
 * The integer a call's remaining time becomes before Connect-ES sends it as
 * the `grpc-timeout` header.
 */

/**
 * Returns `remainingMs` as an integer: its floor, at least 1 while time
 * remains. A non-positive remainder keeps its sign as an integer, which a
 * caller reads as a call that is not made, and `undefined` stays `undefined`.
 */
export function rpcTimeoutMs(remainingMs: number | undefined): number | undefined {
  if (remainingMs === undefined) {
    return undefined;
  }
  if (remainingMs <= 0) {
    return Math.floor(remainingMs);
  }
  return Math.max(1, Math.floor(remainingMs));
}
