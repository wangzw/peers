package main

import (
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/testkit/socktest"
)

// probeTopics is the least TopicTable a Broker needs to answer Status.
type probeTopics struct{}

func (probeTopics) Join(broker.AgentID, string) error          { return nil }
func (probeTopics) Leave(broker.AgentID, string) error         { return nil }
func (probeTopics) LeaveAll(broker.AgentID)                    {}
func (probeTopics) TopicsOf(broker.AgentID) []string           { return nil }
func (probeTopics) AgentChanged(broker.AgentID, broker.Member) {}
func (probeTopics) Visible(broker.AgentID, broker.VisibleAgent) ([]string, bool) {
	return nil, false
}
func (probeTopics) VisibleAgents(broker.AgentID) []broker.VisibleAgent { return nil }
func (probeTopics) RemoteMembers([32]byte) []broker.Member             { return nil }

var _ broker.TopicTable = probeTopics{}

// foreignProtocolVersion is a local protocol version that differs from any
// version this binary speaks.
const foreignProtocolVersion = 1 << 16

// startBrokerForeignProtocol starts a real Broker on socket that runs version
// and whose local interface uses foreignProtocolVersion. The Broker reads its
// configuration through the package source without a load, so Status reports no
// offline value and its read failure goes to a discarded logger.
func startBrokerForeignProtocol(t *testing.T, socket, version string) {
	t.Helper()
	b, err := broker.New(broker.Deps{
		Config:               broker.PackageConfig(),
		Topics:               probeTopics{},
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
		Version:              version,
		LocalProtocolVersion: foreignProtocolVersion,
	})
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listen on %s: %v", socket, err)
	}
	go func() { _ = b.Serve(ln) }()
	t.Cleanup(b.Stop)
}

// TestUpdateProbeReadsARestartedBrokerOfAnotherProtocolVersion checks that the
// update's status probe reads the version of a Broker whose local protocol
// version differs from this binary's, as the restarted Broker of an update can.
func TestUpdateProbeReadsARestartedBrokerOfAnotherProtocolVersion(t *testing.T) {
	socket := socktest.Path(t, "broker.sock")
	startBrokerForeignProtocol(t, socket, "0.7.2")

	report, err := updateProbeStatus(socket)
	if err != nil {
		t.Fatalf("update probe against a Broker one protocol version ahead: %v", err)
	}
	if report.CurrentVersion != "0.7.2" {
		t.Errorf("CurrentVersion = %q, want %q", report.CurrentVersion, "0.7.2")
	}
	if report.Degraded {
		t.Error("Degraded = true for a normally running Broker")
	}
}

// TestServiceStatusProbeStillReportsAProtocolVersionMismatch checks that the
// probe peers service status uses keeps greeting the Broker and reporting the
// mismatch.
func TestServiceStatusProbeStillReportsAProtocolVersionMismatch(t *testing.T) {
	socket := socktest.Path(t, "broker.sock")
	startBrokerForeignProtocol(t, socket, "0.7.2")

	_, err := termcmd.ProbeStatus(socket)
	if err == nil || !strings.Contains(err.Error(), "not supported by this Broker") {
		t.Fatalf("ProbeStatus error = %v, want the version mismatch", err)
	}
}
