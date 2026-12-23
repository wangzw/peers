package broker

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"time"
	"unicode"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// headlessPairTimeout bounds the headless pairing's Connect call; it is the
// connect_broker tool's time limit.
const headlessPairTimeout = 50 * time.Second

// headlessPairWaitFallback is the link.dial_timeout WaitPairOutcome uses when
// the value cannot be read or is not positive.
const headlessPairWaitFallback = 5 * time.Second

// newPairWaitTimer builds the timer WaitPairOutcome waits on; tests replace it
// to record the duration.
var newPairWaitTimer = time.NewTimer

// PairPending reports whether a headless pairing without a Problem is still
// pending, and the in-progress notice for it. It is pending from StartEmbedded
// until the attempt ends or the startup fails; text is empty when not pending.
func (e *Embedded) PairPending() (text string, pending bool) {
	e.pairMu.Lock()
	defer e.pairMu.Unlock()
	return e.pairPendingText, e.pairPending
}

// WaitPairOutcome returns at once when no headless pairing is pending;
// otherwise it returns once the pairing is no longer pending, ctx ends, or
// link.dial_timeout, read when it is called, has elapsed. It uses 5 seconds
// when that value cannot be read or is not positive.
func (e *Embedded) WaitPairOutcome(ctx context.Context) {
	e.pairMu.Lock()
	pending := e.pairPending
	done := e.pairDone
	e.pairMu.Unlock()
	if !pending {
		return
	}
	timer := newPairWaitTimer(e.linkDialTimeout())
	defer timer.Stop()
	select {
	case <-done:
	case <-ctx.Done():
	case <-timer.C:
	}
}

// linkDialTimeout returns the current link.dial_timeout value, or the fallback
// when it cannot be read or is not positive.
func (e *Embedded) linkDialTimeout() time.Duration {
	if e.cfg != nil {
		if v, err := e.cfg.Get("link.dial_timeout"); err == nil && v.Duration > 0 {
			return v.Duration
		}
	}
	return headlessPairWaitFallback
}

// headlessPairInProgressNotice is the notice carried while the headless pairing
// with the Broker at address is pending.
func headlessPairInProgressNotice(address string) string {
	return fmt.Sprintf("peers: pairing with the Broker at %s from PEERS_PAIR_ADDRESS is still in progress; its outcome comes with a later tool result", address)
}

// notAttemptedPairNotice is the notice carried when problem kept the headless
// pairing from being attempted.
func notAttemptedPairNotice(problem string) string {
	return fmt.Sprintf("peers: no pairing was attempted from PEERS_PAIR_ADDRESS and PEERS_PAIR_KEY: %s", problem)
}

// startHeadlessPairing runs the headless pairing in its own goroutine once the
// startup has succeeded. It does nothing when pair is nil.
func (e *Embedded) startHeadlessPairing(lifeCtx context.Context, pair *EmbeddedPair, pairing PairingOps, logger *slog.Logger) {
	if pair == nil {
		return
	}
	e.pairWG.Add(1)
	go func() {
		defer e.pairWG.Done()
		defer e.finishHeadlessPairing()
		e.runHeadlessPairing(lifeCtx, pair, pairing, logger)
	}()
}

func (e *Embedded) setPairNotice(text string) {
	// Setting the notice and ending the in-progress state share one hold of
	// pairMu so no reader sees neither.
	e.pairMu.Lock()
	e.pairNotice = text
	e.pairNoticeOK = true
	e.finishHeadlessPairingLocked()
	e.pairMu.Unlock()
}

// finishHeadlessPairing ends the in-progress state of an attempt that has
// ended, with or without a notice.
func (e *Embedded) finishHeadlessPairing() {
	e.pairMu.Lock()
	e.finishHeadlessPairingLocked()
	e.pairMu.Unlock()
}

func (e *Embedded) finishHeadlessPairingLocked() {
	e.pairPending = false
	e.pairPendingText = ""
	if e.pairDone != nil {
		close(e.pairDone)
		e.pairDone = nil
	}
}

// runHeadlessPairing makes the one pairing attempt the startup's environment
// asks for, or reports why none was made. Stopping the Broker ends it without a
// notice.
func (e *Embedded) runHeadlessPairing(lifeCtx context.Context, pair *EmbeddedPair, pairing PairingOps, logger *slog.Logger) {
	if lifeCtx.Err() != nil {
		return
	}
	if pair.Problem != "" {
		logger.Info(EvEmbeddedBrokerPairing, "outcome", "skipped", "address", pair.Address, "error", pair.Problem)
		return
	}
	if !e.keepsRecordsInMemory() && pairing != nil {
		if peer, ok := pairing.PeerAtPairingAddress(pair.Address); ok {
			alias := displayPeerAlias(peer)
			fingerprint := peer.Fingerprint.String()
			logger.Info(EvEmbeddedBrokerPairing, "outcome", "skipped", "address", pair.Address, "fingerprint", fingerprint)
			e.setPairNotice(fmt.Sprintf("peers: this Broker is already paired at %s with %s (%s), so the pairing key in PEERS_PAIR_KEY was not used",
				pair.Address, alias, fingerprint))
			return
		}
	}
	if !holdHeadlessPairing(lifeCtx) {
		return
	}

	ctx, cancel := context.WithTimeout(lifeCtx, headlessPairTimeout)
	defer cancel()
	resp, err := e.headlessConnect(ctx, pair.Address, pair.Key)
	if lifeCtx.Err() != nil {
		return
	}
	if err != nil {
		description := status.Convert(err).Message()
		logger.Warn(EvEmbeddedBrokerPairing, "outcome", "failed", "address", pair.Address, "error", description)
		e.setPairNotice(fmt.Sprintf("peers: not paired with the Broker at %s from PEERS_PAIR_ADDRESS: %s", pair.Address, description))
		return
	}
	fingerprint := hex.EncodeToString(resp.GetFingerprint())
	notice := fmt.Sprintf("peers: paired with %s (%s) at %s from PEERS_PAIR_ADDRESS; %s",
		resp.GetAlias(), fingerprint, pair.Address, headlessLinkOutcomeLine(resp))
	logger.Info(EvEmbeddedBrokerPairing, "outcome", "paired", "address", pair.Address, "fingerprint", fingerprint)
	e.setPairNotice(notice)
}

// keepsRecordsInMemory reports whether the configuration keeps every record
// in memory, in which case the peer lookup is not consulted.
func (e *Embedded) keepsRecordsInMemory() bool {
	return e.cfg != nil && e.cfg.Paths().InMemory
}

// headlessConnect makes the headless pairing's Connect call over the embedded
// Broker's in-process local interface, so the call carries this process's
// caller identity and its audit record names this process's account.
func (e *Embedded) headlessConnect(ctx context.Context, address, key string) (*localpb.ConnectResponse, error) {
	cc, err := grpc.NewClient("passthrough:///embedded",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return e.DialLocal(ctx)
		}))
	if err != nil {
		return nil, err
	}
	defer func() { _ = cc.Close() }()
	return localpb.NewLocalClient(cc).Connect(ctx, &localpb.ConnectRequest{
		Address: address,
		Key:     key,
	})
}

// headlessLinkOutcomeLine returns the link outcome line termcmd.WritePairingResult
// writes for resp, including its final period, or "" when resp carries no link
// outcome. broker cannot import termcmd, so the words and the sanitizing rule
// are repeated here; the tests pin them to the same literals.
func headlessLinkOutcomeLine(resp *localpb.ConnectResponse) string {
	switch resp.GetLinkOutcome() {
	case localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_ESTABLISHED:
		if resp.GetLinkPath() == localpb.LinkPath_LINK_PATH_RELAYED {
			return fmt.Sprintf("Link established through relay %s.", headlessCell(relayaddr.Display(resp.GetRelayAddress())))
		}
		return "Link established, direct."
	case localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_FAILED:
		if detail := headlessSanitize(resp.GetStatusDetail()); detail != "" {
			return fmt.Sprintf("Link failed: %s.", detail)
		}
		return "Link failed."
	case localpb.ConnectLinkOutcome_CONNECT_LINK_OUTCOME_NOT_ESTABLISHED:
		if detail := headlessSanitize(resp.GetStatusDetail()); detail != "" {
			return fmt.Sprintf("Link not established yet: %s; this Broker keeps trying, and peers broker list shows when it is up.", detail)
		}
		return "Link not established yet; this Broker keeps trying, and peers broker list shows when it is up."
	default:
		return ""
	}
}

// headlessCell renders a value for a line, or "-" when it is empty, as
// termcmd writes cells.
func headlessCell(v string) string {
	if v == "" {
		return "-"
	}
	return headlessSanitize(v)
}

// headlessSanitize renders text as one line: a tab, line break, line separator
// or paragraph separator becomes a space, and any other control or Unicode
// format character is shown as an escape by its code point.
func headlessSanitize(s string) string {
	var b []byte
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			b = append(b, fmt.Sprintf(`\x%02x`, s[i])...)
			i++
			continue
		}
		switch {
		case r == '\t' || r == '\n' || r == '\r' || r == 0x2028 || r == 0x2029:
			b = append(b, ' ')
		case unicode.IsControl(r) || unicode.Is(unicode.Cf, r):
			switch {
			case r < 0x100:
				b = append(b, fmt.Sprintf(`\x%02x`, r)...)
			case r <= 0xFFFF:
				b = append(b, fmt.Sprintf(`\u%04x`, r)...)
			default:
				b = append(b, fmt.Sprintf(`\U%08x`, r)...)
			}
		default:
			b = append(b, s[i:i+size]...)
		}
		i += size
	}
	return string(b)
}
