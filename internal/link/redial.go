package link

import (
	"time"

	"github.com/wangzw/peers/internal/pairing"
)

// Redial makes this side dial peer at once, whichever its role. As the dialer it
// begins a new redial window of link.redial_for, with no reconnect grace period,
// with a round at once, from any state other than established, the stopped and
// rejected states included; as the acceptor it runs 3 rounds at the times of the
// startup dial, and then waits again. Neither applies the startup test. It
// returns ErrNoCandidates when no candidate address of peer is known,
// ErrEstablished when the link is established, and ErrNoRecord when peer has no
// link record.
func (l *Link) Redial(peer Fingerprint) error {
	for {
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			return ErrNoRecord
		}
		rec := l.records[peer]
		if rec == nil {
			l.mu.Unlock()
			return ErrNoRecord
		}
		if rec.phase == PhaseEstablished {
			l.mu.Unlock()
			return ErrEstablished
		}
		role := rec.role
		l.mu.Unlock()

		addresses, _, last := l.peers.Candidates(peer)
		noCandidates := len(addresses) == 0 && last == ""
		var later [2]time.Duration
		if role == pairing.RoleAcceptor && !noCandidates {
			later = l.acceptorLaterOffsets()
		}
		now := l.clock.Now()
		var cfg windowConfig
		if role == pairing.RoleDialer {
			cfg = l.readWindowConfig()
		}

		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			return ErrNoRecord
		}
		if l.records[peer] != rec {
			l.mu.Unlock()
			continue
		}
		if rec.phase == PhaseEstablished {
			l.mu.Unlock()
			return ErrEstablished
		}
		if noCandidates {
			l.mu.Unlock()
			return ErrNoCandidates
		}
		switch rec.role {
		case pairing.RoleDialer:
			select {
			case <-rec.kick:
			default:
			}
			inFlight := rec.roundInProgress
			if inFlight {
				if rec.startupTest {
					rec.redialDuringStartupRound = true
				}
				l.beginWindowLocked(rec, now, windowRedial, cfg)
				// The round in progress finishes; no kick may make the loop
				// start the next round without its backoff wait.
				select {
				case <-rec.kick:
				default:
				}
				l.mu.Unlock()
				return nil
			}
			rec.redialDuringStartupRound = false
			if rec.cancelLoop != nil {
				rec.cancelLoop()
				rec.cancelLoop = nil
			}
			l.beginWindowLocked(rec, now, windowRedial, cfg)
			if rec.phase != PhaseDialing && rec.phase != PhaseHandshaking && rec.phase != PhaseBackoff {
				rec.phase = PhaseDialing
			}
			l.mu.Unlock()
			return nil
		case pairing.RoleAcceptor:
			inFlight := rec.roundInProgress && rec.acceptorActive
			due := acceptorRoundTimes(now, 0, later)
			if inFlight {
				if rec.startupTest {
					rec.redialDuringStartupRound = true
				}
				// The round in progress counts as the first round of the restarted
				// schedule; the later rounds are due 30 seconds and 2 minutes after
				// the call.
				rec.acceptorDue[1] = due[1]
				rec.acceptorDue[2] = due[2]
				rec.acceptorNext = 1
				rec.startupTest = false
				l.mu.Unlock()
				return nil
			}
			rec.redialDuringStartupRound = false
			l.beginAcceptorRoundsLocked(rec, due, false)
			l.mu.Unlock()
			return nil
		default:
			l.mu.Unlock()
			return ErrNoRecord
		}
	}
}
