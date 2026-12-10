// Package localclient selects the local Broker that serves the calling account,
// opens a connection to it after checking the answering account's process
// credentials, and exchanges the protocol-version Hello.
//
// The exported interface of this package is unstable: an incompatible change to
// it may come in a minor release, and such a change is listed in CHANGELOG.md.
package localclient
