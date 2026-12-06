// Package relaytest provides a scriptable fake relay for tests. A Relay runs
// the relayserver engine with in-memory users, limits and usage behind an HTTPS
// server whose certificate comes from a test authority, and a scripting
// middleware in front of the engine introduces the faults a test needs.
package relaytest
