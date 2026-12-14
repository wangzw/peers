package harness

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// RelayDialerSpec describes one run of the test relay dialer on a node.
type RelayDialerSpec struct {
	// Relay is the relay's host:port.
	Relay string
	// Name is the configuration entry name; empty uses "dialer".
	Name string
	// APIKey is the relay user's key.
	APIKey string
	// ID is the rendezvous id to dial.
	ID string
	// Mode is "hold" or "hello".
	Mode string
	// Hold is how many connections hold mode keeps at once.
	Hold int
	// Timeout bounds one hello-mode run; zero uses 20 seconds.
	Timeout time.Duration
	// NoRedial stops a hold loop after its connection closes.
	NoRedial bool
	// Stagger delays each hold loop's first dial by its index times this value.
	Stagger time.Duration
	// KeyPEM and CertPEM, when set, give the identity and TLS certificate the
	// dialer presents instead of a fresh one.
	KeyPEM, CertPEM []byte
	// Purpose is the dial's declared connection type: link or file.
	Purpose string
	// FirstFrame is the first link frame hello mode sends: hello or data_open.
	FirstFrame string
	// OfferID is the offer id a data_open first frame carries.
	OfferID string
}

// RelayDialerConn is one connection a hold-mode dialer opened and how it ended.
type RelayDialerConn struct {
	// ID names the connection within the dialer.
	ID string
	// OpenedAt is when the relay joined the dial.
	OpenedAt time.Time
	// ClosedAt is when the connection ended; zero while it is open.
	ClosedAt time.Time
	// CloseReason is the error that ended the connection.
	CloseReason string
}

// RelayDialerStatus reports what the test relay dialer holds.
type RelayDialerStatus struct {
	// Open is the number of connections hold mode holds.
	Open int
	// Reject is the Reject reason name hello mode received.
	Reject string
	// Fingerprint is the certificate fingerprint hello mode presented.
	Fingerprint string
	// Done reports that hello mode finished.
	Done bool
	// Error is the failure hello mode ended with, if any.
	Error string
	// Conns are the connections hold mode opened, in open order; the oldest
	// closed records beyond a fixed limit are dropped and every open one is kept.
	Conns []RelayDialerConn
}

// RelayDialerStart starts the test relay dialer on node.
func (c *Cluster) RelayDialerStart(t testing.TB, node string, spec RelayDialerSpec) {
	t.Helper()
	err := c.control(node).StartRelayDialer(context.Background(), ctl.RelayDialerStartRequest{
		Relay:      spec.Relay,
		Name:       spec.Name,
		APIKey:     spec.APIKey,
		ID:         spec.ID,
		Mode:       spec.Mode,
		Hold:       spec.Hold,
		TimeoutMS:  spec.Timeout.Milliseconds(),
		NoRedial:   spec.NoRedial,
		StaggerMS:  spec.Stagger.Milliseconds(),
		KeyPEM:     spec.KeyPEM,
		CertPEM:    spec.CertPEM,
		Purpose:    spec.Purpose,
		FirstFrame: spec.FirstFrame,
		OfferID:    spec.OfferID,
	})
	if err != nil {
		t.Fatalf("harness: node %s: starting the relay dialer: %v", node, err)
	}
}

// RelayDialerStatus reports the test relay dialer's counters and result.
func (c *Cluster) RelayDialerStatus(t testing.TB, node string) RelayDialerStatus {
	t.Helper()
	res, err := c.control(node).RelayDialerStatus(context.Background(), struct{}{})
	if err != nil {
		t.Fatalf("harness: node %s: reading the relay dialer status: %v", node, err)
	}
	conns := make([]RelayDialerConn, 0, len(res.Conns))
	for _, conn := range res.Conns {
		conns = append(conns, RelayDialerConn{ID: conn.ID, OpenedAt: conn.OpenedAt, ClosedAt: conn.ClosedAt, CloseReason: conn.CloseReason})
	}
	return RelayDialerStatus{
		Open:        res.Open,
		Reject:      res.Reject,
		Fingerprint: res.Fingerprint,
		Done:        res.Done,
		Error:       res.Error,
		Conns:       conns,
	}
}

// RelayDialerStop stops the test relay dialer.
func (c *Cluster) RelayDialerStop(t testing.TB, node string) {
	t.Helper()
	if err := c.control(node).StopRelayDialer(context.Background(), struct{}{}); err != nil {
		t.Fatalf("harness: node %s: stopping the relay dialer: %v", node, err)
	}
}
