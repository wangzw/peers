package service

import "github.com/wangzw/peers/internal/progname"

// Kind selects the service a command acts on.
type Kind int

const (
	// KindBroker is the Broker service. It is the zero value, so an Options
	// literal without Kind acts on the Broker.
	KindBroker Kind = iota
	// KindRelay is the relay service.
	KindRelay
)

// String returns the word every output line uses for the kind.
func (k Kind) String() string {
	if k == KindRelay {
		return "relay"
	}
	return "Broker"
}

// Program returns the program name that serves k.
func (k Kind) Program() string {
	if k == KindRelay {
		return progname.Relay
	}
	return progname.Broker
}

const (
	// RelayUnitName is the systemd unit name shared by the user and system relay
	// units.
	RelayUnitName = "peers-relay.service"
	// RelayLabel is the launchd label shared by the per-user relay agent and the
	// system relay daemon.
	RelayLabel = "io.github.wangzw.peers.relay"
)

// DefinitionName returns the unit name, or the launchd label on darwin, of
// opts.Kind's slot.
func DefinitionName(opts Options) string {
	if opts.GOOS == "darwin" {
		if opts.Kind == KindRelay {
			return RelayLabel
		}
		return Label
	}
	if opts.Kind == KindRelay {
		return RelayUnitName
	}
	return UnitName
}
