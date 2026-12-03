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
	textBrokerRefusedConnection   = "the Broker is running but refused this connection; this account or the whole host may have reached its connection limit, so retry shortly."
	textNoBroker                  = "no Broker is available for this account; if a system Broker is installed on this host, ask the administrator to start it. Otherwise start a user Broker with `peers service install`, or run `peers service run` in a terminal outside the Claude Code session (a Broker started inside the session exits with code 6)"
	textNoUserBrokerSystemRunning = "no user Broker is running for this account; a system Broker is running, so retry with `--system`"
)

// The text for an empty system selection depends on whether the account is
// root.
const (
	textNoSystemBrokerNonRoot = "the system Broker is unavailable; ask the administrator to start it"
	textNoSystemBrokerRoot    = "the system Broker is unavailable; start it with `peers service start --system`"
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

// The lost-connection text and the version-mismatch remedies name what to
// restart, by the selected target's kind.
const (
	loopLostText = "the connection to the Broker was lost; reconnecting"

	loopRemedyUser   = "restart the Broker of this account with the same peers version as this MCP server, either with `peers service install` or by running `peers service run` in a terminal outside the session; this session reconnects by itself"
	loopRemedySystem = "ask the administrator to restart the Broker system service with the same peers version as this MCP server; this session reconnects by itself"
	loopRemedyTest   = "restart the Broker at %s with the same peers version as this MCP server; this session reconnects by itself"
)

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
