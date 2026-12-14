// Package transfertest provides test support for the file-transfer protocol of
// docs/design/modules/sdk/design-sdk-transfer.md: an ephemeral X25519 key pair,
// a sealing session that derives one connection's keys and seals and opens its
// bodies, the clear-text transfer records, and a driver for one Transfer stream
// of a localpb.LocalClient. It holds no transfer plan; the programs that run
// one keep it.
package transfertest
