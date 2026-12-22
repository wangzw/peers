package pairing

// CardRef names a card's publisher: its fingerprint, and its effective alias
// when it is a peer or the alias its card carries otherwise.
type CardRef struct {
	Fingerprint Fingerprint
	Alias       string
}

// CardIndex is the card check's source; *directory.Directory satisfies it.
type CardIndex interface {
	// CardsByAddress returns the publishers of the valid cards that list
	// address, compared in canonical form; empty when none.
	CardsByAddress(address string) []CardRef
}

// SetCardIndex installs the source of held cards for the card check; nil means
// no check. broker calls it during assembly, before link starts.
func (p *Pairing) SetCardIndex(ix CardIndex) {
	if p == nil {
		return
	}
	p.cardsMu.Lock()
	p.cards = ix
	p.cardsMu.Unlock()
}

// cardIndex returns the installed source of held cards, nil when none is
// installed.
func (p *Pairing) cardIndex() CardIndex {
	p.cardsMu.RLock()
	defer p.cardsMu.RUnlock()
	return p.cards
}
