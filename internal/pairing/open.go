package pairing

import (
	"fmt"
	"path/filepath"
)

const peersFileName = "peers.json"

// Open loads the identity, the peer relationships from the data directory and
// the peer observations from the state directory, and installs the transport.
// It must be called once per data directory, after config is loaded. Each call
// returns an independent instance; a data directory should have only one. When
// the configuration keeps records in memory (config.Paths().InMemory), the
// identity and the peer table stay in memory and nothing is written: the
// identity is new at every call. A missing state directory or observations
// file is not an error and is not created here. It returns ErrNoTransport for a
// nil transport, ErrNotOpen when the data or state directory or the alias
// cannot be read, ErrIdentity when the identity is rejected, and ErrStore when
// the peer files cannot be read or parsed or are refused by OpenOwned.
func Open(t Transport) (*Pairing, error) {
	return newPairing(newConfigSettings(), t, realClock{}, realFileOps{}, nil)
}

func newPairing(s settings, t Transport, c clock, ops fileOps, randRead func([]byte) (int, error)) (*Pairing, error) {
	if t == nil {
		return nil, ErrNoTransport
	}
	if s == nil {
		return nil, fmt.Errorf("%w: no settings", ErrNotOpen)
	}
	if c == nil {
		c = realClock{}
	}
	if ops == nil {
		ops = realFileOps{}
	}

	dir, err := s.DataDir()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNotOpen, err)
	}
	var id *identity
	var table *peerTable
	if s.Ephemeral() {
		id, err = generateIdentityInMemory(c.Now)
		if err != nil {
			return nil, err
		}
		table = newMemoryPeerTable(ops)
	} else {
		stateDir, err := s.StateDir()
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrNotOpen, err)
		}
		id, err = loadIdentity(dir, c.Now)
		if err != nil {
			return nil, err
		}
		observedPath := ""
		if stateDir != "" {
			observedPath = filepath.Join(stateDir, peersObservedFileName)
		}
		table, err = loadPeerTable(filepath.Join(dir, peersFileName), observedPath, ops)
		if err != nil {
			return nil, err
		}
	}
	return &Pairing{
		settings:  s,
		transport: t,
		clock:     c,
		identity:  id,
		peers:     table,
		keys:      &keyTable{},
		storeOps:  ops,
		randRead:  randRead,
	}, nil
}
