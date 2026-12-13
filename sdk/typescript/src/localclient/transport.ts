/**
 * The one factory of the SDK's Connect-ES gRPC transports.
 */

import type { Transport } from "@connectrpc/connect";
import {
  createGrpcTransport,
  type GrpcTransportOptions,
} from "@connectrpc/connect-node";
import type { Duplex } from "node:stream";

/**
 * A value above `setTimeout`'s 32-bit limit, which makes Connect-ES's session
 * manager skip its idle timer and keep a session open until its gate closes.
 */
export const IDLE_TIMEOUT_OFF = 0x7fffffff + 1;

/** Builds a gRPC transport from its options; tests supply a spy. */
export type BuildGrpcTransport = (options: GrpcTransportOptions) => Transport;

/** Returns the stream an http2 session runs on. */
export type CreateConnection = () => Duplex;

/**
 * Builds the SDK's gRPC transport: HTTP/2 with the idle timeout off, at base
 * URL `http://localhost`, on the streams `createConnection` returns. It throws
 * when `createConnection` is not a function, because without it `http2.connect`
 * dials the base URL's host over TCP.
 */
export function createTransport(
  createConnection: CreateConnection,
  build: BuildGrpcTransport = createGrpcTransport,
): Transport {
  if (typeof createConnection !== "function") {
    throw new Error(
      "a transport must set nodeOptions.createConnection; without it http2.connect " +
        "dials the base URL's host over TCP",
    );
  }
  return build({
    baseUrl: "http://localhost",
    nodeOptions: { createConnection },
    idleConnectionTimeoutMs: IDLE_TIMEOUT_OFF,
  });
}
