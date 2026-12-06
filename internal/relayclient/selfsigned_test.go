package relayclient

import (
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/testkit/relaytest"
)

// TestLegSelfSignedRefusedWithoutTheControl checks that a self-signed relay is
// refused for an entry that does not trust it, and the text names the remedy.
func TestLegSelfSignedRefusedWithoutTheControl(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{SelfSigned: true})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 5*time.Second, "the certificate refusal", func() bool {
		states := c.States()
		return len(states) == 1 && strings.Contains(states[0].Detail, "relay certificate could not be verified")
	})
	detail := c.States()[0].Detail
	if !strings.Contains(detail, "peers config relay change home --trust-self-signed") {
		t.Errorf("detail = %q, want the --trust-self-signed remedy", detail)
	}
	if !strings.Contains(detail, "relays.home.trust_self_signed") {
		t.Errorf("detail = %q, want the configuration key", detail)
	}
}

// TestClientSelfSignedControlOnRegisters checks that an entry that trusts a
// self-signed relay registers, and registers again after the relay replaces its
// certificate.
func TestClientSelfSignedControlOnRegisters(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{SelfSigned: true})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true, TrustSelfSigned: true}
	c := newTestClient(t, r, entry, identity, nil)
	c.Start()
	waitFor(t, 5*time.Second, "registered", func() bool { return stateOf(c) == Registered })
	before := countRegistrations(r)
	r.ReplaceCertificate(t)
	waitFor(t, 5*time.Second, "a second registration after the certificate changed", func() bool {
		return countRegistrations(r) > before
	})
	waitFor(t, 5*time.Second, "registered again", func() bool { return stateOf(c) == Registered })
}

// TestRegSelfSignedCertificateFailureWaitsReconnectMax checks that a
// certificate failure waits reconnect_max even inside the grace period.
func TestRegSelfSignedCertificateFailureWaitsReconnectMax(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{SelfSigned: true})
	identity := relaytest.NewIdentity(t)
	entry := config.RelayEntry{Name: "home", Address: r.Addr(), APIKey: validKey("a"), Register: true}
	clock := newFakeClock()
	c := newTestClientWithClock(t, r, entry, identity, nil, clock)
	c.Start()
	waitFor(t, 5*time.Second, "the certificate failure", func() bool {
		states := c.States()
		return len(states) == 1 && !states[0].NextAttempt.IsZero() && strings.Contains(states[0].Detail, "certificate")
	})
	st := c.States()[0]
	const reconnectMax = 80 * time.Millisecond
	if wait := st.NextAttempt.Sub(clock.Now()); wait < reconnectMax {
		t.Errorf("next attempt in %v, want at least reconnect_max %v", wait, reconnectMax)
	}
}
