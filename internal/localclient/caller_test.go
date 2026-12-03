package localclient

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/testkit/fakelocal"
)

const testCaller = "peers chat"

// callerNoBrokerText is the no-Broker text with testCaller named, written out
// so a change to its wording fails the test that shows the Caller form.
const callerNoBrokerText = "no Broker is available for this account; if a system Broker is installed on this host, ask the administrator to start it. Otherwise start a user Broker with `peers service install`, or run `peers service run` in a terminal."

func callerAt(path string, kind Kind) *Connector {
	return NewConnectorWith(ConnectorOptions{
		Target: &Target{Path: path, Kind: kind},
		Caller: testCaller,
	})
}

// TestCallerNoBrokerText checks the no-Broker text a Connector returns for a
// user and a system target when the caller is named.
func TestCallerNoBrokerText(t *testing.T) {
	t.Run("user target claims no Claude Code session", func(t *testing.T) {
		c := NewConnectorWith(ConnectorOptions{Caller: testCaller})
		c.find = func(context.Context) (Target, error) { return Target{}, ErrNoBroker }
		_, err := c.Connect(context.Background())
		wantUnavailable(t, err, PhaseNoBroker, callerNoBrokerText, "")
		if strings.Contains(err.Error(), "Claude Code session") {
			t.Fatalf("error = %q, want no Claude Code session clause", err)
		}
	})

	t.Run("user target whose socket is missing", func(t *testing.T) {
		c := callerAt("/run/peers/broker.sock", KindUser)
		c.dial = func(Target) (*grpc.ClientConn, localpb.LocalClient, error) {
			return nil, nil, errors.New("dial failed")
		}
		c.probe = func(context.Context, string) probeInfo {
			return probeInfo{Outcome: probeMissing, PeerKnown: true}
		}
		_, err := c.Connect(context.Background())
		wantUnavailable(t, err, PhaseNoBroker, callerNoBrokerText, "")
	})

	t.Run("system target keeps its text", func(t *testing.T) {
		c := callerAt("/run/peers/broker.sock", KindSystem)
		c.dial = func(Target) (*grpc.ClientConn, localpb.LocalClient, error) {
			return nil, nil, errors.New("dial failed")
		}
		c.probe = func(context.Context, string) probeInfo {
			return probeInfo{Outcome: probeMissing, PeerKnown: true}
		}
		_, err := c.Connect(context.Background())
		wantUnavailable(t, err, PhaseNoBroker, textNoSystemBroker, "")
	})
}

// TestCallerSystemBrokerText checks that the system Broker texts name the
// caller.
func TestCallerSystemBrokerText(t *testing.T) {
	const (
		path     = "/run/peers/broker.sock"
		dialErr  = "dial failed"
		unwanted = "this session"
	)
	t.Run("unresponsive", func(t *testing.T) {
		c := callerAt(path, KindSystem)
		c.dial = func(Target) (*grpc.ClientConn, localpb.LocalClient, error) {
			return nil, nil, errors.New(dialErr)
		}
		c.probe = func(context.Context, string) probeInfo {
			return probeInfo{Outcome: probeOK, PeerKnown: true}
		}
		_, err := c.Connect(context.Background())
		want := fmt.Sprintf("the system Broker is running but is not answering: %s; %s retries in the background, and if this persists, ask the administrator to check it.", dialErr, testCaller)
		wantUnavailable(t, err, PhaseUnavailable, want, "")
		if strings.Contains(err.Error(), unwanted) {
			t.Fatalf("error = %q, want the caller's name instead of %q", err, unwanted)
		}
	})

	for _, outcome := range []struct {
		name   string
		result probeResult
	}{
		{"denied", probeDenied},
		{"other", probeOther},
	} {
		t.Run("unreachable when "+outcome.name, func(t *testing.T) {
			c := callerAt(path, KindSystem)
			c.dial = func(Target) (*grpc.ClientConn, localpb.LocalClient, error) {
				return nil, nil, errors.New(dialErr)
			}
			c.probe = func(context.Context, string) probeInfo {
				return probeInfo{Outcome: outcome.result, PeerKnown: true}
			}
			_, err := c.Connect(context.Background())
			want := fmt.Sprintf("cannot reach the system Broker at %s: %s; %s retries in the background.", path, dialErr, testCaller)
			wantUnavailable(t, err, PhaseUnavailable, want, "")
			if strings.Contains(err.Error(), unwanted) {
				t.Fatalf("error = %q, want the caller's name instead of %q", err, unwanted)
			}
		})
	}
}

// TestCallerVersionMismatchText checks the detail and remedy of a version
// mismatch for a user, system and test target when the caller is named.
func TestCallerVersionMismatchText(t *testing.T) {
	cases := []struct {
		name   string
		kind   Kind
		remedy func(path string) string
	}{
		{"user", KindUser, func(string) string {
			return fmt.Sprintf("restart the Broker of this account with the same peers version as %s, either with `peers service install` or by running `peers service run` in a terminal; %s reconnects by itself", testCaller, testCaller)
		}},
		{"system", KindSystem, func(string) string {
			return fmt.Sprintf("ask the administrator to restart the Broker system service with the same peers version as %s; %s reconnects by itself", testCaller, testCaller)
		}},
		{"test", kindTest, func(path string) string {
			return fmt.Sprintf("restart the Broker at %s with the same peers version as %s; %s reconnects by itself", path, testCaller, testCaller)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := fakelocal.SocketPath(t)
			fakelocal.Start(t, path, fakelocal.Handlers{
				Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
					return &localpb.HelloResponse{ProtocolVersion: 2}, nil
				},
			})
			c := callerAt(path, tc.kind)
			t.Cleanup(func() { closeMismatch(t, c) })

			_, err := c.Connect(context.Background())
			want := fmt.Sprintf("the running Broker speaks local protocol version %d; %s speaks version %d", 2, testCaller, localpb.ProtocolVersion)
			wantUnavailable(t, err, PhaseVersionMismatch, want, tc.remedy(path))
			if strings.Contains(err.Error(), "this MCP server") || strings.Contains(err.Error(), "this session") {
				t.Fatalf("error = %q, want the caller's name", err)
			}
			if tc.kind == KindUser && strings.Contains(tc.remedy(path), "outside the session") {
				t.Fatalf("remedy = %q, want no outside-the-session clause", tc.remedy(path))
			}
		})
	}
}

// TestCallerVersionMismatchWithoutBrokerVersion checks the detail when the
// Broker's refusal names no version.
func TestCallerVersionMismatchWithoutBrokerVersion(t *testing.T) {
	path := fakelocal.SocketPath(t)
	fakelocal.Start(t, path, fakelocal.Handlers{
		Hello: func(context.Context, *localpb.HelloRequest) (*localpb.HelloResponse, error) {
			return nil, fakelocal.ErrorStatus(codes.FailedPrecondition, &localpb.ErrorDetail{
				Code:    localpb.ErrorCode_ERROR_CODE_VERSION_MISMATCH,
				Message: "protocol version mismatch",
			})
		},
	})
	c := callerAt(path, KindUser)
	t.Cleanup(func() { closeMismatch(t, c) })

	_, err := c.Connect(context.Background())
	want := fmt.Sprintf("the running Broker speaks a different local protocol version; %s speaks version %d", testCaller, localpb.ProtocolVersion)
	wantRemedy := fmt.Sprintf("restart the Broker of this account with the same peers version as %s, either with `peers service install` or by running `peers service run` in a terminal; %s reconnects by itself", testCaller, testCaller)
	wantUnavailable(t, err, PhaseVersionMismatch, want, wantRemedy)
	if strings.Contains(err.Error(), "version 0") {
		t.Fatalf("error = %q, must not name version 0", err)
	}
}
