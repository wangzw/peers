package broker

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"time"

	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/relayclient"
)

// lateRelayDialer is the relay dialer link receives before the relay client
// exists. It may be called from any goroutine, before and during binding.
type lateRelayDialer struct {
	target atomic.Pointer[link.RelayDialer]
}

// set binds the target once; a second call panics.
func (d *lateRelayDialer) set(target link.RelayDialer) {
	if !d.target.CompareAndSwap(nil, &target) {
		panic("broker: relay dialer target set twice")
	}
}

// Dial forwards to the bound target; unbound, it fails without connecting.
func (d *lateRelayDialer) Dial(ctx context.Context, relay, rendezvousID string, purpose relayclient.Purpose) (net.Conn, error) {
	target := d.target.Load()
	if target == nil {
		return nil, errors.New("no relay client is bound")
	}
	return (*target).Dial(ctx, relay, rendezvousID, purpose)
}

// AdmitFile forwards to the bound target; unbound, it fails.
func (d *lateRelayDialer) AdmitFile(c net.Conn) error {
	target := d.target.Load()
	if target == nil {
		return errors.New("no relay client is bound")
	}
	return (*target).AdmitFile(c)
}

// Usable forwards to the bound target; unbound, no relay is usable.
func (d *lateRelayDialer) Usable(relay string) bool {
	target := d.target.Load()
	if target == nil {
		return false
	}
	return (*target).Usable(relay)
}

// RegisteredSince reports when the bound target's registration at relay began,
// or the zero time when no target is bound.
func (d *lateRelayDialer) RegisteredSince(relay string) time.Time {
	target := d.target.Load()
	if target == nil {
		return time.Time{}
	}
	return (*target).RegisteredSince(relay)
}

var _ link.RelayDialer = (*lateRelayDialer)(nil)
