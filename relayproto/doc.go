// Package relayproto defines what a relay and a Broker agree on for relay
// protocol version 2: the version constants and paths, the error codes and the
// error object, the bodies of the control-plane endpoints, the registration
// event data, the data-plane close codes, the token and relay API key forms,
// the registration statement, and the decoding of the values a Broker accepts
// from a relay.
//
// Within version 2 the names and values here are only added to. A change of
// meaning takes a new path prefix, served beside /v2/ for as long as the relay
// supports both.
package relayproto
