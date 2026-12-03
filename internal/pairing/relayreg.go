package pairing

// SetRelayRegistered installs the query "does this Broker hold a relay
// registration"; nil means it holds none. broker calls it during assembly.
func (p *Pairing) SetRelayRegistered(f func() bool) {
	if p == nil {
		return
	}
	p.relayMu.Lock()
	p.relayReg = f
	p.relayMu.Unlock()
}

// relayRegistered answers the installed query, false when none is installed.
// The query runs with no pairing lock held.
func (p *Pairing) relayRegistered() bool {
	if p == nil {
		return false
	}
	p.relayMu.RLock()
	f := p.relayReg
	p.relayMu.RUnlock()
	return f != nil && f()
}
