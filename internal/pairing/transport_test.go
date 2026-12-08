package pairing

import (
	"context"
	"errors"
	"io"
	"testing"
)

type transportTestConn struct {
	fp       Fingerprint
	pub      []byte
	remote   string
	sent     []uint32
	receiveN int
	closed   int
}

func (c *transportTestConn) PeerFingerprint() Fingerprint { return c.fp }
func (c *transportTestConn) PeerPublicKey() []byte        { return c.pub }
func (c *transportTestConn) RemoteAddr() string           { return c.remote }
func (c *transportTestConn) ProtocolVersion() uint32      { return hsProtocolVersion }

func (c *transportTestConn) Send(ctx context.Context, kind uint32, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.sent = append(c.sent, kind)
	return nil
}

func (c *transportTestConn) Receive(ctx context.Context) (uint32, []byte, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if c.receiveN == 0 {
		return 0, nil, io.EOF
	}
	c.receiveN--
	return 0, nil, nil
}

func (c *transportTestConn) Unread(kind uint32, payload []byte) {}

func (c *transportTestConn) Close() error {
	c.closed++
	return nil
}

type transportTestFake struct {
	address   string
	conn      PairConn
	dialErr   error
	runCalled bool
	runErr    error
	dropped   []Fingerprint
}

func (f *transportTestFake) PairDial(ctx context.Context, address string, _ []Fingerprint, run func(PairConn) error) error {
	f.address = address
	f.runCalled = true
	if f.conn != nil {
		if err := run(f.conn); err != nil {
			f.runErr = err
			return err
		}
	}
	return f.dialErr
}

func (f *transportTestFake) Drop(fp Fingerprint) {
	f.dropped = append(f.dropped, fp)
}

var (
	_ Transport = (*transportTestFake)(nil)
	_ PairConn  = (*transportTestConn)(nil)
)

// TestTransportPairDialHandsConnectionToRun checks that PairDial passes the address through and hands run the dialed connection.
func TestTransportPairDialHandsConnectionToRun(t *testing.T) {
	conn := &transportTestConn{fp: auditTestFingerprint(0x10), remote: "192.0.2.10:17443"}
	tr := &transportTestFake{conn: conn}
	var got PairConn

	err := tr.PairDial(context.Background(), "192.0.2.10:17443", nil, func(c PairConn) error {
		got = c
		return nil
	})
	if err != nil {
		t.Fatalf("PairDial() error = %v", err)
	}
	if !tr.runCalled {
		t.Fatal("run was not called")
	}
	if tr.address != "192.0.2.10:17443" {
		t.Errorf("dialed %q, want 192.0.2.10:17443", tr.address)
	}
	if got != conn {
		t.Errorf("run received %v, want the dialed connection", got)
	}
}

// TestTransportPairDialPropagatesRunError checks that PairDial returns run's error unchanged.
func TestTransportPairDialPropagatesRunError(t *testing.T) {
	want := errors.New("handshake failed")
	tr := &transportTestFake{conn: &transportTestConn{}}

	err := tr.PairDial(context.Background(), "192.0.2.10:17443", nil, func(PairConn) error {
		return want
	})
	if !errors.Is(err, want) {
		t.Fatalf("PairDial() error = %v, want %v", err, want)
	}
	if !errors.Is(tr.runErr, want) {
		t.Fatalf("recorded run error = %v, want %v", tr.runErr, want)
	}
}

// TestEndpointMismatchErrorText checks both forms of the message.
func TestEndpointMismatchErrorText(t *testing.T) {
	fp := auditTestFingerprint(0xab)
	tests := []struct {
		name string
		err  *EndpointMismatchError
		want string
	}{
		{
			name: "direct",
			err:  &EndpointMismatchError{Presented: fp},
			want: "the endpoint presented fingerprint " + fp.String() + ", which is not an expected identity",
		},
		{
			name: "relay",
			err:  &EndpointMismatchError{Presented: fp, Relay: "relay.example.net:17444"},
			want: "the endpoint reached through relay relay.example.net:17444 is not the Broker the address names; it presented fingerprint " + fp.String(),
		},
		{
			name: "relay on the default port",
			err:  &EndpointMismatchError{Presented: fp, Relay: "relay.example.net:443"},
			want: "the endpoint reached through relay relay.example.net is not the Broker the address names; it presented fingerprint " + fp.String(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Fatalf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestEndpointMismatchErrorMatching checks that errors.As reaches the error and
// that it is not a dial failure.
func TestEndpointMismatchErrorMatching(t *testing.T) {
	err := error(&EndpointMismatchError{Presented: auditTestFingerprint(0x01)})
	var mismatch *EndpointMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("errors.As did not reach *EndpointMismatchError from %v", err)
	}
	if errors.Is(err, ErrDialFailed) {
		t.Fatalf("%v matches ErrDialFailed", err)
	}
}

// TestTransportDropRecordsFingerprint checks that Drop records the fingerprint and repeated drops are safe.
func TestTransportDropRecordsFingerprint(t *testing.T) {
	fp := auditTestFingerprint(0x20)
	tr := &transportTestFake{}
	tr.Drop(fp)
	tr.Drop(fp)
	if len(tr.dropped) != 2 {
		t.Fatalf("recorded %d drops, want 2", len(tr.dropped))
	}
	for i, got := range tr.dropped {
		if got != fp {
			t.Errorf("drop %d fingerprint = %x, want %x", i, got, fp)
		}
	}
}
