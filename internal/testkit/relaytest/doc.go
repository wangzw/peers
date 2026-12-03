// Package relaytest provides a scriptable fake relay for tests. A Relay speaks
// the relay protocol on a loopback port, answers registrations, dials and
// accept legs or hands them to the test in manual mode, and offers fault
// controls that make it refuse, stall or supersede. It never imports
// internal/relayclient, so the relay client's own tests can use it.
package relaytest
