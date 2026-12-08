//go:build relayloadmanual

package main

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/testkit/relaytest"
	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// TestRelayLoadAgainstRelaytest is a manual harness, not part of the normal
// gates. It builds the tool and runs it against a self-signed fake relay so a
// person can read the registration output the submission reports:
//
//	go test -tags relayloadmanual -run TestRelayLoadAgainstRelaytest -v ./scripts/relay-load/
func TestRelayLoadAgainstRelaytest(t *testing.T) {
	r := relaytest.New(t, relaytest.Options{SelfSigned: true})
	// Refuse one registration so the run also shows the backoff between
	// attempts, not only the clients that registered on the first one.
	r.RefuseNext("/v2/registrations", relayproto.ErrorBody{Error: relayproto.ErrorObject{
		Code: relayproto.CodeRateLimited,
	}})
	bin := t.TempDir() + "/relay-load"
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build the tool: %v\n%s", err, out)
	}
	key := "prk_" + strings.Repeat("0", 52)
	cmd := exec.Command(bin,
		"-relay", r.Addr(),
		"-trust-self-signed",
		"-apikey", key,
		"-count", "3",
		"-duration", "2s",
		"-interval", "500ms",
		"-poll", "100ms",
		"-timeout", "20s",
		"-raise-nofile=false",
	)
	out, err := cmd.CombinedOutput()
	t.Logf("relay-load output against %s:\n%s", r.Addr(), out)
	if err != nil {
		t.Fatalf("relay-load: %v", err)
	}
	if !strings.Contains(string(out), "registered") {
		t.Fatalf("the output does not show a registration:\n%s", out)
	}
}
