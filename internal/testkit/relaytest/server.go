package relaytest

// relayServer is the state of one fake relay: its options, the engine built
// from them and the HTTP server that serves it.
type relayServer struct {
	opts Options
}

// newRelayServer returns the fake relay's server for opts.
func newRelayServer(opts Options) *relayServer {
	return &relayServer{opts: opts}
}

// close stops the server and releases its port.
func (s *relayServer) close() {}
