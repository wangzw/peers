// Package relayws is the minimal WebSocket implementation used by a relay's
// data connections: the opening handshake on both sides and the framing of
// binary messages, Ping, Pong and close.
//
// It implements the subset relay protocol version 2 uses and none of the
// protocol's rules about what a frame means. NextFrame reads one frame into a
// buffer the caller supplies and reports its kind, FIN bit, length and close
// code and reason; the caller decides which frames close the connection and
// with which code. The package implements no extensions, reassembles no
// fragmented message and sends no text message.
//
// The package dials nothing. Client performs the handshake over a connection
// the caller dialed and secured.
//
// relayws is unstable: an incompatible change to its exported interface is
// allowed in a minor release and listed in CHANGELOG.md.
package relayws
