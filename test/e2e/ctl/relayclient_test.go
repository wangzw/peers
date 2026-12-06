package ctl_test

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// TestCtlRelayClient drives every kind of leg through the control client and
// checks its answer, events, stats and closure.
func TestCtlRelayClient(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()
	addr := startCtlFaultyRelayTLS(t, client)

	identity, err := client.RelayClientIdentity(ctx, ctl.RelayClientIdentityRequest{Name: "ctl"})
	if err != nil {
		t.Fatalf("RelayClientIdentity: %v", err)
	}
	if len(identity.Fingerprint) != 64 {
		t.Fatalf("identity fingerprint = %q, want 64 hexadecimal characters", identity.Fingerprint)
	}

	// A request leg sends a request the caller describes.
	answered := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "request", BoundMS: 5000,
		Request: &ctl.RelayClientRequest{
			Method: "GET", Path: "/v2/me",
			Header: map[string]string{"Authorization": "Bearer " + ctlKeyA},
		},
	})
	if answered.Answer.Kind != "answered" || answered.Answer.Status != 200 {
		t.Fatalf("request answer = %+v, want answered 200", answered.Answer)
	}

	// A request leg writes raw bytes as given.
	rawRequest := "GET /v2/info HTTP/1.1\r\nHost: ctl\r\nConnection: close\r\n\r\n"
	raw := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "request", BoundMS: 5000,
		Request: &ctl.RelayClientRequest{Raw: []byte(rawRequest)},
	})
	if raw.Answer.Kind != "answered" || raw.Answer.Status != 200 {
		t.Fatalf("raw request answer = %+v, want answered 200", raw.Answer)
	}

	// A registration receives a dial event and auto-accepts it.
	target := openCtlRegister(t, client, addr, ctlTargetID)
	dial := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: ctlTargetID, BoundMS: 5000,
	})
	if dial.Answer.Kind != "joined" || dial.Answer.Status != 101 {
		t.Fatalf("dial answer = %+v, want joined 101", dial.Answer)
	}
	event := waitCtlEvent(t, client, target.Leg, "dial")
	if event.DialID == "" || event.DialerTag == "" {
		t.Fatalf("dial event = %+v, want a dial id and a dialer tag", event)
	}
	if event.AcceptLeg == "" || event.AcceptErr != "" {
		t.Fatalf("dial event = %+v, want an accepted leg", event)
	}

	if err := client.RelayClientPump(ctx, ctl.RelayClientPumpRequest{Leg: dial.Leg, DurationMS: 50}); err != nil {
		t.Fatalf("RelayClientPump: %v", err)
	}
	stats, err := client.RelayClientStats(ctx, ctl.RelayClientStatsRequest{Leg: dial.Leg})
	if err != nil {
		t.Fatalf("RelayClientStats: %v", err)
	}
	if stats.BytesWritten == 0 {
		t.Fatalf("stats = %+v, want bytes written on a joined leg", stats)
	}

	if err := client.RelayClientClose(ctx, ctl.RelayClientCloseRequest{Leg: dial.Leg}); err != nil {
		t.Fatalf("RelayClientClose: %v", err)
	}
	waitCtlClosed(t, client, dial.Leg)

	// An accept leg answers a dial the test reads from the registration first.
	acceptTarget := openCtlRegisterWithoutAccept(t, client, addr, ctlAliasID)
	type openResult struct {
		opened ctl.RelayClientOpenResult
		err    error
	}
	dialCh := make(chan openResult, 1)
	go func() {
		opened, err := client.RelayClientOpen(context.Background(), ctl.RelayClientOpenRequest{
			Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: ctlAliasID, BoundMS: 15000,
		})
		dialCh <- openResult{opened, err}
	}()
	dialEvent := waitCtlEvent(t, client, acceptTarget.Leg, "dial")
	accepted := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "accept", APIKey: ctlKeyA, AcceptID: dialEvent.DialID, BoundMS: 5000,
	})
	if accepted.Answer.Kind != "joined" {
		t.Fatalf("accept answer = %+v, want joined", accepted.Answer)
	}
	result := <-dialCh
	if result.err != nil {
		t.Fatalf("RelayClientOpen(dial): %v", result.err)
	}
	if result.opened.Answer.Kind != "joined" {
		t.Fatalf("dial answer after the accept = %+v, want joined", result.opened.Answer)
	}

	// A none leg sends nothing and ends at its bound.
	none := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "none", BoundMS: 1000,
	})
	if none.Answer.Kind != "none" {
		t.Fatalf("none leg answer = %+v, want none", none.Answer)
	}

	if _, err := client.RelayClientEvents(ctx, ctl.RelayClientEventsRequest{Leg: "missing"}); err == nil {
		t.Fatal("RelayClientEvents accepted an unknown leg")
	}
}

// openCtlRegisterWithoutAccept registers id without auto-accepting dials.
func openCtlRegisterWithoutAccept(t *testing.T, client *ctl.Client, addr, id string) ctl.RelayClientOpenResult {
	t.Helper()
	opened := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Identity: "ctl", Addr: addr, Kind: "register", APIKey: ctlKeyA,
		ClaimedID: id, BoundMS: 5000,
	})
	if opened.Answer.Kind != "registered" {
		t.Fatalf("registration answer = %+v, want registered", opened.Answer)
	}
	return opened
}

// waitCtlClosed waits until the leg reports itself closed.
func waitCtlClosed(t *testing.T, client *ctl.Client, leg string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if ctlLegEvents(t, client, leg).Closed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("leg %s did not close within 5s", leg)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
