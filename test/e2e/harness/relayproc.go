package harness

import (
	"context"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// relayProcControlSlack keeps a control request alive longer than the wait it
// carries, so a wait that reaches its bound is answered instead of cancelled
// as the answer is written.
const relayProcControlSlack = 5 * time.Second

// relayProcKillWait mirrors the node agent's wait for a relay it killed to
// exit, which the request must outlive.
const relayProcKillWait = 2 * time.Second

// relayProcStartContext bounds a start request by the readiness bound plus the
// agent's kill wait and the control slack. A zero bound uses the agent's
// 20-second default.
func relayProcStartContext(bound time.Duration) (context.Context, context.CancelFunc) {
	if bound <= 0 {
		bound = 20 * time.Second
	}
	return context.WithTimeout(context.Background(), bound+relayProcKillWait+relayProcControlSlack)
}

// RelayProcSpec describes the product relay process to start on a node.
type RelayProcSpec struct {
	// Args follow "service run --relay" on the command line.
	Args []string
	// Env adds variables to the relay environment, on top of the node's base
	// environment.
	Env map[string]string
	// StatusFile is the absolute path of the status record whose pid proves the
	// relay is ready. It is required.
	StatusFile string
	// Bound bounds the readiness wait. Zero uses the agent's 20-second bound.
	Bound time.Duration
}

// RelayProcStart reports how a relay start ended.
type RelayProcStart struct {
	// Running reports whether the relay wrote a status record naming its own pid.
	Running bool
	// PID is the relay's pid.
	PID int
	// ExitCode is the relay's exit code when it exited before becoming ready.
	ExitCode int
	// StderrLast is the last relay failure line from its log, without the prefix.
	StderrLast string
}

// StartRelayProc starts the product relay process on node and waits for it to
// become ready or exit.
func (c *Cluster) StartRelayProc(t testing.TB, node string, spec RelayProcSpec) RelayProcStart {
	t.Helper()
	ctx, cancel := relayProcStartContext(spec.Bound)
	defer cancel()
	res, err := c.control(node).StartRelayProc(ctx, ctl.RelayProcStartRequest{
		Args:       spec.Args,
		Env:        spec.Env,
		StatusFile: spec.StatusFile,
		BoundMS:    spec.Bound.Milliseconds(),
	})
	if err != nil {
		t.Fatalf("harness: node %s: starting relay process: %v", node, err)
		return RelayProcStart{}
	}
	return RelayProcStart{
		Running:    res.Running,
		PID:        res.PID,
		ExitCode:   res.ExitCode,
		StderrLast: res.StderrLast,
	}
}

// SignalRelayProc sends sig to the current relay process on node.
func (c *Cluster) SignalRelayProc(t testing.TB, node string, sig syscall.Signal) {
	t.Helper()
	if err := c.control(node).SignalRelayProc(context.Background(), ctl.RelayProcSignalRequest{
		Signal: strconv.Itoa(int(sig)),
	}); err != nil {
		t.Fatalf("harness: node %s: signalling the relay process: %v", node, err)
	}
}

// WaitRelayProc waits up to bound for the current relay process on node to exit
// and returns its exit code. A non-positive bound uses the relay's 20-second
// readiness bound.
func (c *Cluster) WaitRelayProc(t testing.TB, node string, bound time.Duration) int {
	t.Helper()
	if bound <= 0 {
		bound = 20 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), bound+relayProcControlSlack)
	defer cancel()
	res, err := c.control(node).WaitRelayProc(ctx, ctl.RelayProcWaitRequest{
		BoundMS: bound.Milliseconds(),
	})
	if err != nil {
		t.Fatalf("harness: node %s: waiting for the relay process: %v", node, err)
		return -1
	}
	return res.ExitCode
}

// RelayProcLog returns every relay process log on node in start order, so
// records written before a restart stay readable.
func (c *Cluster) RelayProcLog(t testing.TB, node string) []byte {
	t.Helper()
	res, err := c.control(node).RelayProcLog(context.Background(), ctl.RelayProcLogRequest{All: true})
	if err != nil {
		t.Fatalf("harness: node %s: reading the relay process log: %v", node, err)
		return nil
	}
	return res.Data
}
