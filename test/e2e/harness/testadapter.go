package harness

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/node"
)

// The node library's test adapter types, exposed under the harness names so a
// scenario keeps one vocabulary whether the adapter runs here or in a
// container.
type AdapterAgentSpec = node.AdapterAgentSpec

// DeliveryMode is how a handle answers each delivery.
type DeliveryMode = node.DeliveryMode

// AdapterState is a handle's state as the runtime reported it.
type AdapterState = node.AdapterState

// AdapterStateMatch selects the states a wait accepts.
type AdapterStateMatch = node.AdapterStateMatch

// AdapterDelivery is one delivery a handle recorded.
type AdapterDelivery = node.AdapterDelivery

// AdapterCallResult is the outcome of one operation on a handle.
type AdapterCallResult = node.AdapterCallResult

// adapterControlSlack keeps the control call that carries a wait alive past
// the wait's own bound.
const adapterControlSlack = 10 * time.Second

// testAdapterBackend is the node library or control connection behind a
// TestAdapter.
type testAdapterBackend interface {
	open(spec AdapterAgentSpec) (string, error)
	state(handle string) (AdapterState, error)
	waitState(handle string, want AdapterStateMatch, timeout time.Duration) (AdapterState, bool, error)
	setMode(handle string, mode DeliveryMode) error
	release(handle string) (bool, error)
	deliveries(handle string, waitN int, timeout time.Duration) (node.AdapterDeliveries, error)
	reportName(handle, name string) error
	reportStatus(handle, status string) error
	join(handle, topic string, public bool, description string) (AdapterCallResult, error)
	leave(handle, topic string) (AdapterCallResult, error)
	listTopics(handle string) (AdapterCallResult, error)
	send(handle, to, text string) (AdapterCallResult, error)
	closeHandle(handle string) error
	stop() error
}

// TestAdapter is one test adapter a node runs.
type TestAdapter struct {
	impl testAdapterBackend
}

// Open opens one registration handle and returns it without waiting for
// registration.
func (a *TestAdapter) Open(t testing.TB, spec AdapterAgentSpec) *AdapterAgent {
	t.Helper()
	handle, err := a.impl.open(spec)
	if err != nil {
		t.Fatalf("harness: test adapter: opening %q: %v", spec.Name, err)
		return nil
	}
	return &AdapterAgent{adapter: a, handle: handle}
}

// Stop ends every registration of this adapter, as ending its process does.
func (a *TestAdapter) Stop(t testing.TB) {
	t.Helper()
	if err := a.impl.stop(); err != nil {
		t.Fatalf("harness: test adapter: stopping: %v", err)
	}
}

// ControlTestAdapter starts a test adapter through a control connection whose
// server serves the /v1/adapter/ endpoints.
func ControlTestAdapter(t testing.TB, client *ctl.Client, spec node.TestAdapterSpec) *TestAdapter {
	t.Helper()
	res, err := client.StartAdapter(context.Background(), spec)
	if err != nil {
		t.Fatalf("harness: starting a test adapter through %s: %v", spec.BrokerSocket, err)
		return nil
	}
	return &TestAdapter{impl: &remoteTestAdapter{client: client, id: res.ID}}
}

// AdapterAgent is one registration handle of a test adapter.
type AdapterAgent struct {
	adapter *TestAdapter
	handle  string
}

// State returns the handle's latest state.
func (g *AdapterAgent) State(t testing.TB) AdapterState {
	t.Helper()
	state, err := g.adapter.impl.state(g.handle)
	if err != nil {
		t.Fatalf("harness: test adapter handle %s: reading the state: %v", g.handle, err)
		return AdapterState{}
	}
	return state
}

// WaitState waits for the handle's state to match want and fails the test at
// bound, naming the latest state.
func (g *AdapterAgent) WaitState(t testing.TB, want AdapterStateMatch, bound time.Duration) AdapterState {
	t.Helper()
	state, ok, err := g.adapter.impl.waitState(g.handle, want, bound)
	if err != nil {
		t.Fatalf("harness: test adapter handle %s: waiting for %+v: %v", g.handle, want, err)
		return AdapterState{}
	}
	if !ok {
		t.Fatalf("harness: test adapter handle %s: state did not match %+v within %s; latest state %+v",
			g.handle, want, bound, state)
	}
	return state
}

// SetMode replaces the mode applied to deliveries that arrive from now on.
func (g *AdapterAgent) SetMode(t testing.TB, mode DeliveryMode) {
	t.Helper()
	if err := g.adapter.impl.setMode(g.handle, mode); err != nil {
		t.Fatalf("harness: test adapter handle %s: setting the delivery mode: %v", g.handle, err)
	}
}

// Release ends the oldest hold and reports whether one was held.
func (g *AdapterAgent) Release(t testing.TB) bool {
	t.Helper()
	held, err := g.adapter.impl.release(g.handle)
	if err != nil {
		t.Fatalf("harness: test adapter handle %s: releasing a delivery: %v", g.handle, err)
		return false
	}
	return held
}

// Deliveries returns the handle's deliveries without waiting.
func (g *AdapterAgent) Deliveries(t testing.TB) []AdapterDelivery {
	t.Helper()
	got, err := g.adapter.impl.deliveries(g.handle, 0, 0)
	if err != nil {
		t.Fatalf("harness: test adapter handle %s: reading the deliveries: %v", g.handle, err)
		return nil
	}
	return got.Deliveries
}

// WaitDeliveries waits for n deliveries and fails the test at bound.
func (g *AdapterAgent) WaitDeliveries(t testing.TB, n int, bound time.Duration) []AdapterDelivery {
	t.Helper()
	got, err := g.adapter.impl.deliveries(g.handle, n, bound)
	if err != nil {
		t.Fatalf("harness: test adapter handle %s: waiting for %d deliveries: %v", g.handle, n, err)
		return nil
	}
	if !got.OK {
		t.Fatalf("harness: test adapter handle %s: only %d deliveries within %s: %+v", g.handle, len(got.Deliveries), bound, got.Deliveries)
	}
	return got.Deliveries
}

// ReportName reports a new name on the handle's stream.
func (g *AdapterAgent) ReportName(t testing.TB, name string) {
	t.Helper()
	if err := g.adapter.impl.reportName(g.handle, name); err != nil {
		t.Fatalf("harness: test adapter handle %s: reporting the name %q: %v", g.handle, name, err)
	}
}

// ReportStatus reports a new status on the handle's stream.
func (g *AdapterAgent) ReportStatus(t testing.TB, status string) {
	t.Helper()
	if err := g.adapter.impl.reportStatus(g.handle, status); err != nil {
		t.Fatalf("harness: test adapter handle %s: reporting the status %q: %v", g.handle, status, err)
	}
}

// Join joins one topic through the handle's registration.
func (g *AdapterAgent) Join(t testing.TB, topic string) AdapterCallResult {
	t.Helper()
	result, err := g.adapter.impl.join(g.handle, topic, false, "")
	return g.callResult(t, "joining "+topic, result, err)
}

// Leave leaves one topic through the handle's registration.
func (g *AdapterAgent) Leave(t testing.TB, topic string) AdapterCallResult {
	t.Helper()
	result, err := g.adapter.impl.leave(g.handle, topic)
	return g.callResult(t, "leaving "+topic, result, err)
}

// ListTopics returns the topics the handle's agent has joined.
func (g *AdapterAgent) ListTopics(t testing.TB) AdapterCallResult {
	t.Helper()
	result, err := g.adapter.impl.listTopics(g.handle)
	return g.callResult(t, "listing the topics", result, err)
}

// Send sends one message as the handle's agent.
func (g *AdapterAgent) Send(t testing.TB, to, text string) AdapterCallResult {
	t.Helper()
	result, err := g.adapter.impl.send(g.handle, to, text)
	return g.callResult(t, "sending to "+to, result, err)
}

// Close closes the handle's registration.
func (g *AdapterAgent) Close(t testing.TB) {
	t.Helper()
	if err := g.adapter.impl.closeHandle(g.handle); err != nil {
		t.Fatalf("harness: test adapter handle %s: closing: %v", g.handle, err)
	}
}

func (g *AdapterAgent) callResult(t testing.TB, what string, result AdapterCallResult, err error) AdapterCallResult {
	t.Helper()
	if err != nil {
		t.Fatalf("harness: test adapter handle %s: %s: %v", g.handle, what, err)
		return AdapterCallResult{}
	}
	return result
}

// localTestAdapter drives a test adapter that runs in this process.
type localTestAdapter struct {
	set     *node.TestAdapters
	id      string
	adapter *node.TestAdapter
}

func (l *localTestAdapter) open(spec AdapterAgentSpec) (string, error) {
	return l.adapter.Open(spec)
}

func (l *localTestAdapter) state(handle string) (AdapterState, error) {
	return l.adapter.State(handle)
}

func (l *localTestAdapter) waitState(handle string, want AdapterStateMatch, timeout time.Duration) (AdapterState, bool, error) {
	return l.adapter.WaitState(handle, want, timeout)
}

func (l *localTestAdapter) setMode(handle string, mode DeliveryMode) error {
	return l.adapter.SetMode(handle, mode)
}

func (l *localTestAdapter) release(handle string) (bool, error) {
	return l.adapter.Release(handle)
}

func (l *localTestAdapter) deliveries(handle string, waitN int, timeout time.Duration) (node.AdapterDeliveries, error) {
	return l.adapter.Deliveries(handle, waitN, timeout)
}

func (l *localTestAdapter) reportName(handle, name string) error {
	return l.adapter.ReportName(handle, name)
}

func (l *localTestAdapter) reportStatus(handle, status string) error {
	return l.adapter.ReportStatus(handle, status)
}

func (l *localTestAdapter) join(handle, topic string, public bool, description string) (AdapterCallResult, error) {
	return l.adapter.Join(handle, topic, public, description)
}

func (l *localTestAdapter) leave(handle, topic string) (AdapterCallResult, error) {
	return l.adapter.Leave(handle, topic)
}

func (l *localTestAdapter) listTopics(handle string) (AdapterCallResult, error) {
	return l.adapter.ListTopics(handle)
}

func (l *localTestAdapter) send(handle, to, text string) (AdapterCallResult, error) {
	return l.adapter.Send(handle, to, text)
}

func (l *localTestAdapter) closeHandle(handle string) error {
	return l.adapter.Close(handle)
}

func (l *localTestAdapter) stop() error {
	return l.set.Stop(l.id)
}

// remoteTestAdapter drives a test adapter inside a node agent over its control
// socket.
type remoteTestAdapter struct {
	client *ctl.Client
	id     string
}

// context bounds one control call that carries the given wait; the call
// outlives the wait by adapterControlSlack.
func (r *remoteTestAdapter) context(timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return context.WithTimeout(context.Background(), testWaitBound)
	}
	return context.WithTimeout(context.Background(), timeout+adapterControlSlack)
}

func (r *remoteTestAdapter) open(spec AdapterAgentSpec) (string, error) {
	res, err := r.client.OpenAdapterHandle(context.Background(), ctl.AdapterOpenRequest{Adapter: r.id, Spec: spec})
	return res.Handle, err
}

func (r *remoteTestAdapter) state(handle string) (AdapterState, error) {
	return r.client.AdapterState(context.Background(), ctl.AdapterHandleRequest{Adapter: r.id, Handle: handle})
}

func (r *remoteTestAdapter) waitState(handle string, want AdapterStateMatch, timeout time.Duration) (AdapterState, bool, error) {
	ctx, cancel := r.context(timeout)
	defer cancel()
	res, err := r.client.WaitAdapterState(ctx, ctl.AdapterWaitStateRequest{
		Adapter:   r.id,
		Handle:    handle,
		Want:      want,
		TimeoutMS: timeout.Milliseconds(),
	})
	if err != nil {
		return AdapterState{}, false, err
	}
	return res.State, res.OK, nil
}

func (r *remoteTestAdapter) setMode(handle string, mode DeliveryMode) error {
	return r.client.SetAdapterMode(context.Background(), ctl.AdapterSetModeRequest{Adapter: r.id, Handle: handle, Mode: mode})
}

func (r *remoteTestAdapter) release(handle string) (bool, error) {
	res, err := r.client.ReleaseAdapter(context.Background(), ctl.AdapterHandleRequest{Adapter: r.id, Handle: handle})
	return res.Held, err
}

func (r *remoteTestAdapter) deliveries(handle string, waitN int, timeout time.Duration) (node.AdapterDeliveries, error) {
	ctx, cancel := r.context(timeout)
	defer cancel()
	return r.client.AdapterDeliveries(ctx, ctl.AdapterDeliveriesRequest{
		Adapter:   r.id,
		Handle:    handle,
		WaitN:     waitN,
		TimeoutMS: timeout.Milliseconds(),
	})
}

func (r *remoteTestAdapter) reportName(handle, name string) error {
	return r.client.ReportAdapterName(context.Background(), ctl.AdapterReportNameRequest{Adapter: r.id, Handle: handle, Name: name})
}

func (r *remoteTestAdapter) reportStatus(handle, status string) error {
	return r.client.ReportAdapterStatus(context.Background(), ctl.AdapterReportStatusRequest{Adapter: r.id, Handle: handle, Status: status})
}

func (r *remoteTestAdapter) join(handle, topic string, public bool, description string) (AdapterCallResult, error) {
	return r.client.JoinAdapterTopic(context.Background(), ctl.AdapterTopicRequest{
		Adapter:     r.id,
		Handle:      handle,
		Topic:       topic,
		Public:      public,
		Description: description,
	})
}

func (r *remoteTestAdapter) leave(handle, topic string) (AdapterCallResult, error) {
	return r.client.LeaveAdapterTopic(context.Background(), ctl.AdapterTopicRequest{Adapter: r.id, Handle: handle, Topic: topic})
}

func (r *remoteTestAdapter) listTopics(handle string) (AdapterCallResult, error) {
	return r.client.AdapterListTopics(context.Background(), ctl.AdapterHandleRequest{Adapter: r.id, Handle: handle})
}

func (r *remoteTestAdapter) send(handle, to, text string) (AdapterCallResult, error) {
	return r.client.SendAdapterMessage(context.Background(), ctl.AdapterSendRequest{Adapter: r.id, Handle: handle, To: to, Text: text})
}

func (r *remoteTestAdapter) closeHandle(handle string) error {
	return r.client.CloseAdapterHandle(context.Background(), ctl.AdapterHandleRequest{Adapter: r.id, Handle: handle})
}

func (r *remoteTestAdapter) stop() error {
	return r.client.StopAdapter(context.Background(), ctl.AdapterIDRequest{ID: r.id})
}
