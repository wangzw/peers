package localclient

import (
	"errors"
	"fmt"
	"os"

	"google.golang.org/grpc/status"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// Texts shown to a caller. The local-state texts are format strings; the rest
// are used verbatim.
const (
	// textUnavailable is the whole sentence for a failed attempt at a user or
	// test-named Broker, with the original error substituted.
	textUnavailable = "the Broker is unavailable: %s; retrying in the background."
	// textBrokerRefusedConnection replaces the unavailable text when the socket
	// answered but the Broker closed the handshake.
	textBrokerRefusedConnection = "the Broker is running but refused this connection; this account or the whole host may have reached its connection limit, so retry shortly."
	textNoBroker                = "no Broker is available for this account; if a system Broker is installed on this host, ask the administrator to start it. Otherwise start a user Broker with `peers service install`, or run `peers service run` in a terminal outside the Claude Code session (a Broker started inside the session exits with code 6)"
)

// The text for an empty system selection depends on whether the account is
// root.
const (
	textNoSystemBrokerNonRoot = "the system Broker is unavailable; ask the administrator to start it"
	textNoSystemBrokerRoot    = "the system Broker is unavailable; start it with `peers service start`"
)

func systemBrokerText(isRoot bool) string {
	if isRoot {
		return textNoSystemBrokerRoot
	}
	return textNoSystemBrokerNonRoot
}

var textNoSystemBroker = systemBrokerText(os.Geteuid() == 0)

// textSystemBrokerUnresponsive replaces the no-Broker text when the system
// Broker's socket answered but the attempt still failed.
const textSystemBrokerUnresponsive = "the system Broker is running but is not answering: %s; this session retries in the background, and if this persists, ask the administrator to check it."

// textSystemBrokerUnreachable replaces the unresponsive text when the probe
// could not reach the system Broker's socket at all.
const textSystemBrokerUnreachable = "cannot reach the system Broker at %s: %s; this session retries in the background."

// The embedded target's texts; none names a way to start or install a Broker.
const (
	// textEmbeddedStarting is the whole sentence while the embedded Broker's
	// startup is still running.
	textEmbeddedStarting = "the embedded Broker is still starting; retry shortly"
	// textEmbeddedFailedPrefix begins the sentence for a failed startup, which
	// the cause follows.
	textEmbeddedFailedPrefix = "the embedded Broker did not start: "
	// textEmbeddedStopping is the whole sentence for a started Broker that is
	// stopping or cannot answer.
	textEmbeddedStopping = "the embedded Broker is stopping"
)

// The lost-connection text and the version-mismatch remedies name what to
// restart, by the selected target's kind.
const (
	loopLostText = "the connection to the Broker was lost; reconnecting"

	loopRemedyUser   = "restart the Broker of this account with the same peers version as this MCP server, either with `peers service install` or by running `peers service run` in a terminal outside the session; this session reconnects by itself"
	loopRemedySystem = "ask the administrator to restart the Broker system service with the same peers version as this MCP server; this session reconnects by itself"
	loopRemedyTest   = "restart the Broker at %s with the same peers version as this MCP server; this session reconnects by itself"
)

// The same texts when a non-MCP calling program is named: the caller's name
// replaces "this session" and "this MCP server", and the clauses about the
// Claude Code session are dropped.
const (
	textNoBrokerCaller = "no Broker is available for this account; if a system Broker is installed on this host, ask the administrator to start it. Otherwise start a user Broker with `peers service install`, or run `peers service run` in a terminal."

	textSystemBrokerUnresponsiveCaller = "the system Broker is running but is not answering: %s; %s retries in the background, and if this persists, ask the administrator to check it."
	textSystemBrokerUnreachableCaller  = "cannot reach the system Broker at %s: %s; %s retries in the background."

	loopRemedyUserCaller   = "restart the Broker of this account with the same peers version as %s, either with `peers service install` or by running `peers service run` in a terminal; %s reconnects by itself"
	loopRemedySystemCaller = "ask the administrator to restart the Broker system service with the same peers version as %s; %s reconnects by itself"
	loopRemedyTestCaller   = "restart the Broker at %s with the same peers version as %s; %s reconnects by itself"

	versionMismatchDetailCaller    = "the running Broker speaks local protocol version %d; %s speaks version %d"
	versionMismatchNoVersionCaller = "the running Broker speaks a different local protocol version; %s speaks version %d"
)

// callerTexts builds the texts that name the calling program. The empty caller
// returns every text byte for byte.
type callerTexts struct{ caller string }

func (t callerTexts) noBroker() string {
	if t.caller == "" {
		return textNoBroker
	}
	return textNoBrokerCaller
}

func (t callerTexts) selectionMismatch(m *PeerMismatchError) string {
	if m.kind != KindSystem {
		return m.Error()
	}
	return m.Error() + "; " + t.noBroker()
}

func (t callerTexts) systemBrokerUnresponsive(reason string) string {
	if t.caller == "" {
		return systemBrokerUnresponsiveText(reason)
	}
	return fmt.Sprintf(textSystemBrokerUnresponsiveCaller, reason, t.caller)
}

func (t callerTexts) systemBrokerUnreachable(path, reason string) string {
	if t.caller == "" {
		return systemBrokerUnreachableText(path, reason)
	}
	return fmt.Sprintf(textSystemBrokerUnreachableCaller, path, reason, t.caller)
}

func (t callerTexts) loopRemedy(target Target) string {
	if t.caller == "" {
		return loopRemedy(target)
	}
	switch target.Kind {
	case KindSystem:
		return fmt.Sprintf(loopRemedySystemCaller, t.caller, t.caller)
	case kindTest:
		return fmt.Sprintf(loopRemedyTestCaller, target.Path, t.caller, t.caller)
	default:
		return fmt.Sprintf(loopRemedyUserCaller, t.caller, t.caller)
	}
}

func (t callerTexts) versionMismatchDetail(brokerVersion, version uint32) string {
	if t.caller == "" {
		return versionMismatchDetail(brokerVersion, version)
	}
	if brokerVersion != 0 {
		return fmt.Sprintf(versionMismatchDetailCaller, brokerVersion, t.caller, version)
	}
	return fmt.Sprintf(versionMismatchNoVersionCaller, t.caller, version)
}

func unavailableText(reason string) string {
	return fmt.Sprintf(textUnavailable, reason)
}

func systemBrokerUnresponsiveText(reason string) string {
	return fmt.Sprintf(textSystemBrokerUnresponsive, reason)
}

func systemBrokerUnreachableText(path, reason string) string {
	return fmt.Sprintf(textSystemBrokerUnreachable, path, reason)
}

// ErrNoBroker reports that no Broker answers for the calling account.
var ErrNoBroker = errors.New(textNoBroker)

func errorDetail(err error) *localpb.ErrorDetail {
	s, _ := status.FromError(err)
	if s == nil {
		return nil
	}
	for _, detail := range s.Details() {
		if d, ok := detail.(*localpb.ErrorDetail); ok {
			return d
		}
	}
	return nil
}
