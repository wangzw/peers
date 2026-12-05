// Package relayserver is the relay's engine: an importable package that holds
// everything about relay protocol version 2, the limits and forwarding, and
// reads no file. A program supplies relay users, limits, usage storage and log
// output through interfaces, and peers service run --relay is one such program.
//
// Served through Handler, the engine sees requests, not connections: admission
// before authentication, the per-source limit, Config.MaxConnections, the
// per-user limit on control-plane connections, the idle close of authenticated
// connections and the closing of a connection after the answers that close one
// are not applied, and a program that embeds the handler must provide
// equivalent protection in its own server.
//
// The engine calls EventSink.Event synchronously and outside every lock; an
// implementation must not block for long.
//
// The exported interface of this package is unstable: an incompatible change to
// it may come in a minor release, and such a change is listed in CHANGELOG.md.
package relayserver
