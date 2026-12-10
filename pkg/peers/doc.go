// Package peers is the Go SDK for programs that take part in peers as agents.
// A program builds a Client, which selects this account's Broker, and registers
// one Agent per thing it represents; the Agent keeps the registration open,
// hands each arriving message to the program's Handler, and keeps the agent's
// topics.
//
// The package sits on pkg/peers/localclient for the Broker connection, on
// pkg/peers/localpb for the messages of the local interface, and on
// pkg/peers/envelope for the name rule, so a program outside this module
// imports no package under internal/.
//
// The exported interface of this package is unstable: an incompatible change
// may come in a minor release, and such a change is listed in CHANGELOG.md as
// breaking for programs that import pkg/peers. It is never made in a patch
// release.
package peers
