package localclient

import (
	"context"
	"errors"
)

var errNoSystemBroker = errors.New(textNoSystemBroker)

var errNoUserBrokerSystemRunning = errors.New(textNoUserBrokerSystemRunning)

// FindForLevel returns the target of the running Broker at the selected level.
// It never starts a Broker and never falls through to the other level. explicit
// reports whether a level option was given rather than resolved from the calling
// account. When no Broker is found, system returns errNoSystemBroker, a
// defaulted user selection over a running system Broker returns
// errNoUserBrokerSystemRunning and names --system, and any other selection
// returns ErrNoBroker.
func FindForLevel(ctx context.Context, system, explicit bool) (Target, error) {
	return productionSelector().findForLevel(ctx, system, explicit)
}

func (s *selector) findForLevel(ctx context.Context, system, explicit bool) (Target, error) {
	t, found, err := s.findAtLevel(ctx, system)
	if err != nil {
		return Target{}, err
	}
	if found {
		return t, nil
	}
	if system {
		return Target{}, errNoSystemBroker
	}
	if !explicit && s.systemSocket != s.userSocket {
		if s.probePath(ctx, s.systemSocket, KindSystem).Outcome == probeOK {
			return Target{}, errNoUserBrokerSystemRunning
		}
	}
	return Target{}, ErrNoBroker
}

func (s *selector) findAtLevel(ctx context.Context, system bool) (Target, bool, error) {
	if t, found, err := s.findNamedSocket(ctx); err != nil || found {
		return t, found, err
	}
	if !system {
		return s.findUserSocket(ctx)
	}

	if s.systemSocket == s.userSocket {
		switch r := s.probePath(ctx, s.systemSocket, KindSystem); r.Outcome {
		case probeOK:
			return Target{Path: s.systemSocket, Kind: KindSystem}, true, nil
		case probeWrongPeer:
			return Target{}, false, peerMismatchError(s.systemSocket, KindSystem, r.PeerUID)
		}
		return Target{}, false, nil
	}

	switch r := s.probePath(ctx, s.systemSocket, KindSystem); r.Outcome {
	case probeOK:
		return Target{Path: s.systemSocket, Kind: KindSystem}, true, nil
	case probeWrongPeer:
		return Target{}, false, peerMismatchError(s.systemSocket, KindSystem, r.PeerUID)
	case probeRefused:
		ok, err := s.probeSystemWithRetry(ctx)
		if err != nil {
			return Target{}, false, err
		}
		if ok {
			return Target{Path: s.systemSocket, Kind: KindSystem}, true, nil
		}
	}
	return Target{}, false, nil
}
