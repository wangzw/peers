package pairing

import (
	"sync"
	"testing"
)

// TestRelayRegisteredAccessor checks the query's answers with no query, a nil
// query, a true query and a false query, and that a nil Pairing is a no-op.
func TestRelayRegisteredAccessor(t *testing.T) {
	t.Run("nothing installed", func(t *testing.T) {
		p := &Pairing{}
		if p.relayRegistered() {
			t.Fatal("relayRegistered() = true with nothing installed, want false")
		}
	})

	t.Run("nil query", func(t *testing.T) {
		p := &Pairing{}
		p.SetRelayRegistered(nil)
		if p.relayRegistered() {
			t.Fatal("relayRegistered() = true for a nil query, want false")
		}
	})

	t.Run("query true", func(t *testing.T) {
		p := &Pairing{}
		p.SetRelayRegistered(func() bool { return true })
		if !p.relayRegistered() {
			t.Fatal("relayRegistered() = false, want true")
		}
	})

	t.Run("query false", func(t *testing.T) {
		p := &Pairing{}
		p.SetRelayRegistered(func() bool { return false })
		if p.relayRegistered() {
			t.Fatal("relayRegistered() = true, want false")
		}
	})

	t.Run("nil pairing", func(t *testing.T) {
		var p *Pairing
		p.SetRelayRegistered(func() bool { return true })
		if p.relayRegistered() {
			t.Fatal("relayRegistered() on a nil Pairing = true, want false")
		}
	})
}

// TestRelayRegisteredConcurrentInstallAndCall installs and reads the query from
// several goroutines; the race detector is the assertion.
func TestRelayRegisteredConcurrentInstallAndCall(t *testing.T) {
	var p Pairing
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < 2000; n++ {
				if i%2 == 0 {
					p.SetRelayRegistered(func() bool { return true })
					continue
				}
				p.relayRegistered()
			}
		}()
	}
	wg.Wait()
}
