//go:build e2e

package e2e

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	adTopic = "t"

	// adHoldWindow is a deliberate negative observation: it is long enough for a
	// send that returned early to surface, so shortening it can only miss a
	// violation and never fail a correct send.
	adHoldWindow = 500 * time.Millisecond

	adSendLimit = 10 * time.Second
)

// TestAdapterDelivery checks what a send to an agent held by a test adapter
// reports on one Broker: the delivery itself, an uncertain outcome, acceptance
// before success, an invisible target and a refused delivery.
func TestAdapterDelivery(t *testing.T) {
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "adapter-delivery"})
	adStartBroker(t, host, adConfig("broker:\n  listen: "+host.FreeAddr(t)))

	t.Run("REQ-agent-messaging-058 local delivery to an adapter", func(t *testing.T) {
		sender, senderOut := adSender(t, host, "sender")
		defer sender.End(t)

		agent, state := adAdapterAgent(t, host, harness.AdapterAgentSpec{Name: "echo", StableID: "stable-058"}, adTopic)

		marker := adMark("local-")
		r := sender.Call(t, "send_message", map[string]any{"to": state.Address, "message": marker})
		r.MustOK(t)

		deliveries := agent.WaitDeliveries(t, 1, adWaitBound)
		got := deliveries[0]
		if got.Sender != senderOut.Self {
			t.Fatalf("the adapter recorded the sender %q, want the sender's address %q", got.Sender, senderOut.Self)
		}
		if got.Text != marker {
			t.Fatalf("the adapter recorded the text %.80q, want %.80q", got.Text, marker)
		}
	})

	t.Run("REQ-agent-messaging-065 uncertain delivery", func(t *testing.T) {
		sender, _ := adSender(t, host, "sender")
		defer sender.End(t)

		agent, state := adAdapterAgent(t, host, harness.AdapterAgentSpec{
			Name:     "uncertain",
			StableID: "stable-065",
			Mode:     harness.DeliveryMode{Outcome: "uncertain"},
		}, adTopic)

		r := sender.Call(t, "send_message", map[string]any{"to": state.Address, "message": adMark("uncertain-")})
		r.MustCode(t, "delivery_unknown")
		if !r.HasPrefix("Delivery unknown") {
			t.Fatalf("the error is %q, want it to start with Delivery unknown", r.Text)
		}

		agent.WaitDeliveries(t, 1, adWaitBound)
	})

	t.Run("REQ-agent-messaging-066 accepted before the return", func(t *testing.T) {
		sender, _ := adSender(t, host, "sender")
		defer sender.End(t)

		agent, state := adAdapterAgent(t, host, harness.AdapterAgentSpec{
			Name:     "held",
			StableID: "stable-066",
			Mode:     harness.DeliveryMode{Hold: true},
		}, adTopic)

		ch := adSendAsync(t, sender, state.Address, adMark("held-"))
		agent.WaitDeliveries(t, 1, adWaitBound)
		harness.Consistently(t, adHoldWindow, "the send waits for the adapter's acceptance", func() (bool, string) {
			select {
			case result, open := <-ch:
				if !open {
					return false, "the send call ended without a result"
				}
				if result.err != nil {
					return false, fmt.Sprintf("the send failed before the adapter reported: %v", result.err)
				}
				return false, fmt.Sprintf("the send returned before the adapter reported: is_error=%v text=%s", result.res.IsError, result.res.Text)
			default:
				return true, ""
			}
		})

		if !agent.Release(t) {
			t.Fatal("Release reported no held delivery")
		}
		adAwait(t, ch, adWaitBound, "the send after the adapter accepted").MustOK(t)
	})

	t.Run("REQ-agent-messaging-076 not visible", func(t *testing.T) {
		sender, _ := adSender(t, host, "sender")
		defer sender.End(t)

		agent, state := adAdapterAgent(t, host, harness.AdapterAgentSpec{Name: "hidden", StableID: "stable-076"}, "")

		r := sender.Call(t, "send_message", map[string]any{"to": state.Address, "message": adMark("hidden-")})
		r.MustCode(t, "not_visible")
		if !r.HasPrefix("Not sent") {
			t.Fatalf("the not-visible error is %q, want it to start with Not sent", r.Text)
		}
		if got := len(agent.Deliveries(t)); got != 0 {
			t.Fatalf("the adapter recorded %d deliveries for an invisible target, want none", got)
		}
	})

	t.Run("REQ-agent-messaging-089 not accepted", func(t *testing.T) {
		sender, _ := adSender(t, host, "sender")
		defer sender.End(t)

		agent, state := adAdapterAgent(t, host, harness.AdapterAgentSpec{
			Name:     "rejecting",
			StableID: "stable-089",
			Mode:     harness.DeliveryMode{Outcome: "not_accepted"},
		}, adTopic)

		// This defer is registered after sender.End, so it runs first, while the
		// session still answers.
		old := adSetSendTimeout(t, sender, adSendLimit.String())
		defer adSetSendTimeout(t, sender, old)

		start := time.Now()
		r, err := sender.CallErrWithin(adSendLimit+adWaitBound, "send_message", map[string]any{"to": state.Address, "message": adMark("rejected-")})
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("send_message: %v", err)
		}
		r.MustCode(t, "inbox_unwritable")
		if !r.HasPrefix("Not sent") {
			t.Fatalf("the not-accepted error is %q, want it to start with Not sent", r.Text)
		}
		if elapsed > adSendLimit+srSendMargin {
			t.Fatalf("the send returned after %s, want at most %s (configured send.request_timeout %s + measurement margin %s)",
				elapsed, adSendLimit+srSendMargin, adSendLimit, srSendMargin)
		}
		if got := len(agent.Deliveries(t)); got <= 1 {
			t.Fatalf("the adapter recorded %d deliveries, want more than one attempt after the Broker's retries", got)
		}
	})
}

func adSender(t *testing.T, host *harness.Node, name string) (*harness.Session, mcpserver.ListAgentsOut) {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true})
	out := adWaitRegistered(t, s, name)
	adJoin(t, s, adTopic)
	return s, out
}

func adAdapterAgent(t *testing.T, host *harness.Node, spec harness.AdapterAgentSpec, topic string) (*harness.AdapterAgent, harness.AdapterState) {
	t.Helper()
	adapter := host.StartTestAdapter(t)
	agent := adapter.Open(t, spec)
	state := agent.WaitState(t, harness.AdapterStateMatch{Phase: "registered"}, adWaitBound)
	if topic != "" {
		if result := agent.Join(t, topic); result.Code != "" {
			t.Fatalf("joining the topic %q: %s: %s", topic, result.Code, result.Message)
		}
	}
	return agent, state
}

func adWaitRegistered(t *testing.T, s *harness.Session, name string) mcpserver.ListAgentsOut {
	t.Helper()
	var out mcpserver.ListAgentsOut
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the session "+name+" is registered", func(deadline time.Time) (bool, string) {
		var state string
		out, state = pollDecode[mcpserver.ListAgentsOut](t, deadline, s, "list_agents", nil)
		if state != "" {
			return false, state
		}
		if got, _, _ := adSplitAddress(out.Self); got != name {
			return false, "self_address is " + out.Self
		}
		return true, ""
	})
	return out
}

func adJoin(t *testing.T, s *harness.Session, topic string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.TopicCallWaitBound, "join_topic "+topic, func(deadline time.Time) (bool, string) {
		r, err := s.PollCallWithin(t, deadline, harness.TopicCallPollBound, "join_topic", map[string]any{"name": topic})
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		return true, ""
	})
}

func adSetSendTimeout(t *testing.T, s *harness.Session, value string) string {
	t.Helper()
	r := s.Call(t, "set_config", map[string]any{"key": "send.request_timeout", "value": value})
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.SetConfigOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding set_config send.request_timeout: %v", err)
	}
	return out.Old
}

func adSplitAddress(address string) (name, ref, alias string) {
	at := strings.LastIndexByte(address, '@')
	if at < 0 {
		return strings.TrimSpace(address), "", ""
	}
	name, alias = address[:at], address[at+1:]
	if open := strings.LastIndexByte(name, '['); open >= 0 && strings.HasSuffix(name, "]") {
		ref = name[open+1 : len(name)-1]
		name = name[:open]
	}
	return strings.TrimSpace(name), strings.TrimSpace(ref), strings.TrimSpace(alias)
}

type adAsyncResult struct {
	res harness.Result
	err error
}

// adSendAsync runs the call in a goroutine that must not call testing.T, so it
// hands any error to adAwait on the test goroutine.
func adSendAsync(t *testing.T, s *harness.Session, to, message string) <-chan adAsyncResult {
	t.Helper()
	ch := make(chan adAsyncResult, 1)
	go func() {
		defer close(ch)
		res, err := s.CallErr("send_message", map[string]any{"to": to, "message": message})
		ch <- adAsyncResult{res: res, err: err}
	}()
	return ch
}

func adAwait(t *testing.T, ch <-chan adAsyncResult, bound time.Duration, what string) harness.Result {
	t.Helper()
	select {
	case result, open := <-ch:
		if !open {
			t.Fatalf("%s: the asynchronous call ended without a result", what)
		}
		if result.err != nil {
			t.Fatalf("%s: %v", what, result.err)
		}
		return result.res
	case <-time.After(bound):
		t.Fatalf("%s: no result within %s", what, bound)
		return harness.Result{}
	}
}

func adMark(prefix string) string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("adapter_delivery_test: reading random bytes: %v", err))
	}
	return prefix + hex.EncodeToString(b[:])
}
