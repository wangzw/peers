package termcmd

import (
	"context"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/localclient"
)

const statusProbeTimeout = 2 * time.Second

// DegradedStatus is the degraded state a Broker reports through Status, as the
// service commands print it.
type DegradedStatus struct {
	// Level is the degraded degree: local only or diagnostics only.
	Level localpb.DegradedLevel
	// Step names the startup step that failed.
	Step string
	// Reason is why the step failed.
	Reason string
	// Fix tells the operator how to fix the failure.
	Fix string
}

// StatusReport is the Broker's answer to the status probe: the version it runs
// and its degraded state.
type StatusReport struct {
	// CurrentVersion is the version the Broker runs, without the v prefix.
	CurrentVersion string
	// Degraded reports whether the Broker runs degraded.
	Degraded bool
	// Status is the degraded state; it is the zero value when Degraded is false.
	Status DegradedStatus
}

// ProbeStatus dials the Broker's local socket at socketPath, checks the peer by
// localclient.Dial's rule (this process's account or root, whatever the level),
// sends Hello with localpb.ProtocolVersion, then Status, and reports the version
// the Broker runs and its degraded state.
func ProbeStatus(socketPath string) (StatusReport, error) {
	ctx, cancel := context.WithTimeout(context.Background(), statusProbeTimeout)
	defer cancel()

	conn, client, err := localclient.Dial(localclient.Target{Path: socketPath})
	if err != nil {
		return StatusReport{}, err
	}
	defer func() { _ = conn.Close() }()

	if _, err := client.Hello(ctx, &localpb.HelloRequest{ProtocolVersion: localpb.ProtocolVersion}); err != nil {
		return StatusReport{}, err
	}
	resp, err := client.Status(ctx, &localpb.StatusRequest{})
	if err != nil {
		return StatusReport{}, err
	}
	return statusReport(resp), nil
}

// ProbeStatusNoHello dials the Broker's local socket at socketPath, checks the
// peer by localclient.Dial's rule (this process's account or root, whatever the
// level), calls Status without a preceding Hello, and reports the version the
// Broker runs and its degraded state. The update procedure reads a restarted
// Broker this way, because the running binary may speak another local protocol
// version and a Hello would be refused.
func ProbeStatusNoHello(socketPath string) (StatusReport, error) {
	ctx, cancel := context.WithTimeout(context.Background(), statusProbeTimeout)
	defer cancel()

	conn, client, err := localclient.Dial(localclient.Target{Path: socketPath})
	if err != nil {
		return StatusReport{}, err
	}
	defer func() { _ = conn.Close() }()

	resp, err := client.Status(ctx, &localpb.StatusRequest{})
	if err != nil {
		return StatusReport{}, err
	}
	return statusReport(resp), nil
}

// statusReport turns a Status reply into the probe's report.
func statusReport(resp *localpb.StatusResponse) StatusReport {
	report := StatusReport{CurrentVersion: strings.TrimPrefix(resp.GetCurrentVersion(), "v")}
	if d := resp.GetDegraded(); d != nil {
		report.Degraded = true
		report.Status = DegradedStatus{
			Level:  d.GetLevel(),
			Step:   d.GetStep(),
			Reason: d.GetReason(),
			Fix:    d.GetFix(),
		}
	}
	return report
}

// ProbeDegraded dials the Broker's local socket at socketPath, checks the peer by
// localclient.Dial's rule (this process's account or root, whatever the level),
// sends Hello with localpb.ProtocolVersion, then Status, and reports the degraded
// state; degraded is false when Status carries none.
func ProbeDegraded(socketPath string, system bool) (status DegradedStatus, degraded bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), statusProbeTimeout)
	defer cancel()

	kind := localclient.KindUser
	if system {
		kind = localclient.KindSystem
	}
	conn, client, err := localclient.Dial(localclient.Target{Path: socketPath, Kind: kind})
	if err != nil {
		return DegradedStatus{}, false, err
	}
	defer func() { _ = conn.Close() }()

	if _, err := client.Hello(ctx, &localpb.HelloRequest{ProtocolVersion: localpb.ProtocolVersion}); err != nil {
		return DegradedStatus{}, false, err
	}
	resp, err := client.Status(ctx, &localpb.StatusRequest{})
	if err != nil {
		return DegradedStatus{}, false, err
	}
	d := resp.GetDegraded()
	if d == nil {
		return DegradedStatus{}, false, nil
	}
	return DegradedStatus{
		Level:  d.GetLevel(),
		Step:   d.GetStep(),
		Reason: d.GetReason(),
		Fix:    d.GetFix(),
	}, true, nil
}
