package ctl_test

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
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
	event := waitCtlAcceptedDial(t, client, target.Leg)
	if event.DialID == "" || event.DialerTag == "" {
		t.Fatalf("dial event = %+v, want a dial id and a dialer tag", event)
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

// TestCtlRelayClientOperations drives the scripted relay client operations the
// relay scenarios need through the control client.
func TestCtlRelayClientOperations(t *testing.T) {
	_, client := newTestAgent(t)
	ctx := context.Background()
	addr := startCtlFaultyRelayTLS(t, client)

	// A request leg reports the answer's headers and body and can keep its
	// connection open.
	kept := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "request", BoundMS: 5000,
		Request: &ctl.RelayClientRequest{
			Method: "GET", Path: "/v2/me",
			Header:   map[string]string{"Authorization": "Bearer " + ctlKeyA},
			KeepOpen: true,
		},
	})
	if kept.Answer.Kind != "answered" || kept.Answer.Status != 200 {
		t.Fatalf("request answer = %+v, want answered 200", kept.Answer)
	}
	if got := kept.Answer.Header["Cache-Control"]; len(got) == 0 || got[0] != "no-store" {
		t.Errorf("answer header Cache-Control = %v, want [no-store]", got)
	}
	if len(kept.Answer.Body) == 0 {
		t.Error("the request answer carried no body")
	}
	if ctlLegEvents(t, client, kept.Leg).Closed {
		t.Error("the kept request leg closed")
	}
	if err := client.RelayClientClose(ctx, ctl.RelayClientCloseRequest{Leg: kept.Leg}); err != nil {
		t.Fatalf("RelayClientClose: %v", err)
	}

	// A nonce leg reports the nonce it obtained, and the leg remembers it.
	nonce := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "nonce", APIKey: ctlKeyA, BoundMS: 5000,
	})
	if nonce.Answer.Kind != "answered" || nonce.Answer.Status != 201 || nonce.Answer.Nonce == "" {
		t.Fatalf("nonce answer = %+v, want answered 201 with a nonce", nonce.Answer)
	}
	secrets, err := client.RelayClientSecrets(ctx, ctl.RelayClientSecretsRequest{Leg: nonce.Leg})
	if err != nil {
		t.Fatalf("RelayClientSecrets: %v", err)
	}
	if len(secrets.Nonces) != 1 || secrets.Nonces[0] != nonce.Answer.Nonce {
		t.Errorf("secrets nonces = %v, want the reported nonce %q", secrets.Nonces, nonce.Answer.Nonce)
	}

	// A registration sends the key and nonce it is given and records its
	// request; a replay leg posts that request again.
	if _, err := client.RelayClientIdentity(ctx, ctl.RelayClientIdentityRequest{Name: "given"}); err != nil {
		t.Fatalf("RelayClientIdentity: %v", err)
	}
	registration := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Identity: "given", Addr: addr, Kind: "register", APIKey: ctlKeyA,
		ClaimedID: ctlTargetID, PublicKey: make([]byte, 32), Nonce: nonce.Answer.Nonce,
		RecordRegistration: true, BoundMS: 5000,
	})
	if registration.Answer.Kind != "registered" {
		t.Fatalf("registration answer = %+v, want registered", registration.Answer)
	}
	recorded, err := client.RelayClientRegistration(ctx, ctl.RelayClientRegistrationRequest{Leg: registration.Leg})
	if err != nil {
		t.Fatalf("RelayClientRegistration: %v", err)
	}
	var recordedRequest map[string]any
	if err := json.Unmarshal(recorded.Data, &recordedRequest); err != nil {
		t.Fatalf("decoding the recorded registration %q: %v", recorded.Data, err)
	}
	if recordedRequest["nonce"] != nonce.Answer.Nonce {
		t.Errorf("recorded nonce = %v, want %q", recordedRequest["nonce"], nonce.Answer.Nonce)
	}
	replayed := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "replay", APIKey: ctlKeyA, Replay: recorded.Data, BoundMS: 5000,
	})
	if replayed.Answer.Kind != "registered" {
		t.Fatalf("replay answer = %+v, want registered", replayed.Answer)
	}

	// A joined pair carries the data-plane operations.
	target := openCtlRegister(t, client, addr, strings.Repeat("t", relayaddr.IDLength))
	dial := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: strings.Repeat("t", relayaddr.IDLength), BoundMS: 5000,
	})
	if dial.Answer.Kind != "joined" {
		t.Fatalf("dial answer = %+v, want joined", dial.Answer)
	}
	sent, err := client.RelayClientSend(ctx, ctl.RelayClientSendRequest{Leg: dial.Leg, Total: 100, FrameSize: 10})
	if err != nil {
		t.Fatalf("RelayClientSend: %v", err)
	}
	if sent.Written != 100 {
		t.Errorf("RelayClientSend wrote %d bytes, want 100", sent.Written)
	}
	if err := client.RelayClientFlood(ctx, ctl.RelayClientFloodRequest{Leg: dial.Leg, PayloadSize: 1, DurationMS: 30}); err != nil {
		t.Fatalf("RelayClientFlood: %v", err)
	}
	if stats, err := client.RelayClientStats(ctx, ctl.RelayClientStatsRequest{Leg: dial.Leg}); err != nil {
		t.Fatalf("RelayClientStats: %v", err)
	} else if stats.BytesWritten <= 100 {
		t.Errorf("stats = %+v, want more than the 100 bytes sent", stats)
	}
	if err := client.RelayClientPing(ctx, ctl.RelayClientPingRequest{Leg: dial.Leg, IntervalMS: 10, Count: 3}); err != nil {
		t.Fatalf("RelayClientPing: %v", err)
	}
	pongs := waitCtlPongs(t, client, dial.Leg, 3)
	if pongs < 3 {
		t.Errorf("RelayClientPongs = %d, want 3", pongs)
	}
	if err := client.RelayClientWrite(ctx, ctl.RelayClientWriteRequest{Leg: dial.Leg, Payload: []byte("x")}); err != nil {
		t.Fatalf("RelayClientWrite: %v", err)
	}
	if err := client.RelayClientSetKeepalive(ctx, ctl.RelayClientKeepaliveRequest{Leg: target.Leg, IntervalMS: 30}); err != nil {
		t.Fatalf("RelayClientSetKeepalive: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		result, err := client.RelayClientStats(ctx, ctl.RelayClientStatsRequest{Leg: target.Leg})
		if err != nil {
			t.Fatalf("RelayClientStats: %v", err)
		}
		if result.Keepalives > 0 && result.LastKeepaliveStatus == http.StatusNoContent {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("keepalive stats = %+v, want accepted keepalives", result)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := client.RelayClientSetKeepalive(ctx, ctl.RelayClientKeepaliveRequest{Leg: target.Leg}); err != nil {
		t.Fatalf("RelayClientSetKeepalive(stop): %v", err)
	}
	if err := client.RelayClientFragment(ctx, ctl.RelayClientFragmentRequest{Leg: dial.Leg, Parts: [][]byte{[]byte("ab"), []byte("cd")}}); err != nil {
		t.Fatalf("RelayClientFragment: %v", err)
	}
	if err := client.RelayClientFragmentsEndless(ctx, ctl.RelayClientFragmentsEndlessRequest{Leg: dial.Leg, DurationMS: 30}); err != nil {
		t.Fatalf("RelayClientFragmentsEndless: %v", err)
	}

	// A dial without the data connection reports its token; a connect leg joins
	// with it, and a connect leg without it is refused.
	targetID := strings.Repeat("c", relayaddr.IDLength)
	openCtlRegister(t, client, addr, targetID)
	noData := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: targetID, NoData: true, BoundMS: 5000,
	})
	if noData.Answer.Kind != "dialed" || noData.Answer.Token == "" || len(noData.Answer.Endpoints) == 0 {
		t.Fatalf("no-data dial answer = %+v, want dialed with a token and endpoints", noData.Answer)
	}
	endpoint := noData.Answer.Endpoints[0].URL
	missing := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "connect", EndpointURL: endpoint, BoundMS: 5000,
	})
	if missing.Answer.Kind != "refused" {
		t.Errorf("a connect leg without a token answered %+v, want refused", missing.Answer)
	}
	joined := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "connect", EndpointURL: endpoint, Token: noData.Answer.Token, BoundMS: 5000,
	})
	if joined.Answer.Kind != "joined" {
		t.Fatalf("connect answer = %+v, want joined", joined.Answer)
	}

	// A decline leg answers a dial with its reason.
	declineID := strings.Repeat("d", relayaddr.IDLength)
	declinedTarget := openCtlRegisterWithoutAccept(t, client, addr, declineID)
	type openResult struct {
		opened ctl.RelayClientOpenResult
		err    error
	}
	dialed := make(chan openResult, 1)
	go func() {
		opened, err := client.RelayClientOpen(context.Background(), ctl.RelayClientOpenRequest{
			Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: declineID, BoundMS: 10000,
		})
		dialed <- openResult{opened, err}
	}()
	event := waitCtlEvent(t, client, declinedTarget.Leg, "dial")
	declined := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "decline", APIKey: ctlKeyA, AcceptID: event.DialID, DeclineReason: "busy", BoundMS: 5000,
	})
	if declined.Answer.Kind != "answered" || declined.Answer.Status != 204 {
		t.Fatalf("decline answer = %+v, want answered 204", declined.Answer)
	}
	select {
	case result := <-dialed:
		if result.err != nil {
			t.Fatalf("RelayClientOpen(dial): %v", result.err)
		}
		if result.opened.Answer.Kind != "refused" || result.opened.Answer.Cause != "declined" {
			t.Errorf("dial answer = %+v, want refused with cause declined", result.opened.Answer)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the dial leg did not answer the decline")
	}
}

// waitCtlPongs waits until a leg reports at least want Pongs.
func waitCtlPongs(t *testing.T, client *ctl.Client, leg string, want int) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		result, err := client.RelayClientPongs(context.Background(), ctl.RelayClientPongsRequest{Leg: leg})
		if err != nil {
			t.Fatalf("RelayClientPongs: %v", err)
		}
		if result.Count >= want {
			return result.Count
		}
		if time.Now().After(deadline) {
			return result.Count
		}
		time.Sleep(10 * time.Millisecond)
	}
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

// TestCtlRelayClientPurpose checks that a dial's connection type reaches the
// relay and comes back in the target's recorded dial event, and that a dial
// without a type leaves purpose out of its request and is refused as invalid.
func TestCtlRelayClientPurpose(t *testing.T) {
	_, client := newTestAgent(t)
	addr := startCtlFaultyRelayTLS(t, client)
	target := openCtlRegister(t, client, addr, ctlTargetID)
	dial := openCtlLeg(t, client, ctl.RelayClientOpenRequest{
		Addr: addr, Kind: "dial", APIKey: ctlKeyB, DialID: ctlTargetID, Purpose: "file", BoundMS: 5000,
	})
	if dial.Answer.Kind != "joined" {
		t.Fatalf("dial answer = %+v, want joined", dial.Answer)
	}
	event := waitCtlAcceptedDial(t, client, target.Leg)
	if event.Purpose != "file" {
		t.Fatalf("the target's recorded dial names purpose %q, want file", event.Purpose)
	}

	standInAddr, bodies := startCtlDialStandIn(t)
	for _, tc := range []struct {
		name      string
		req       ctl.RelayClientOpenRequest
		wantHave  bool
		wantValue string
	}{
		{"declared file", ctl.RelayClientOpenRequest{Purpose: "file"}, true, `"file"`},
		{"omitted type", ctl.RelayClientOpenRequest{NoPurpose: true}, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := tc.req
			req.Addr = standInAddr
			req.Kind = "dial"
			req.APIKey = ctlKeyB
			req.DialID = ctlTargetID
			req.BoundMS = 5000
			opened := openCtlLeg(t, client, req)
			if opened.Answer.Kind != "refused" || opened.Answer.Reason != string(relayproto.CodeBadRequest) {
				t.Fatalf("answer = %+v, want refused bad_request", opened.Answer)
			}
			var body map[string]json.RawMessage
			select {
			case body = <-bodies:
			case <-time.After(5 * time.Second):
				t.Fatal("the dial stand-in recorded no request")
			}
			raw, ok := body["purpose"]
			if ok != tc.wantHave {
				t.Fatalf("the dial request has purpose %t, want %t: %s", ok, tc.wantHave, body)
			}
			if ok && string(raw) != tc.wantValue {
				t.Fatalf("the dial request declares purpose %s, want %s", raw, tc.wantValue)
			}
		})
	}
}

// startCtlDialStandIn starts a TLS stand-in that records each dial request body
// and refuses it as bad_request.
func startCtlDialStandIn(t *testing.T) (string, chan map[string]json.RawMessage) {
	t.Helper()
	certPEM, keyPEM := faultyRelayPEM(t)
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("parsing the stand-in certificate: %v", err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"http/1.1"},
	})
	if err != nil {
		t.Fatalf("listening for the dial stand-in: %v", err)
	}
	bodies := make(chan map[string]json.RawMessage, 4)
	mux := http.NewServeMux()
	mux.HandleFunc(relayproto.PathDials, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		bodies <- body
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeBadRequest}})
	})
	server := &http.Server{Handler: mux}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return listener.Addr().(*net.TCPAddr).String(), bodies
}
