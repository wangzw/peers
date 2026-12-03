// Package adapter is the runtime every adapter of this repository is built on:
// it keeps each agent registered with the local Broker, dispatches the messages
// the Broker hands it, and remembers topic membership. It also determines the
// default topic of a working directory.
package adapter
