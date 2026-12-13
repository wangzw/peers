//go:build conformance

package conformance

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/peers"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localclient"
	"github.com/wangzw/peers/pkg/peers/peerstest"
)

type nameVector struct {
	Name  string `json:"name"`
	Error string `json:"error"`
}

type stableIDVector struct {
	StableID string `json:"stable_id"`
	OK       bool   `json:"ok"`
}

type noticeVector struct {
	Name      string `json:"name"`
	InputHex  string `json:"input_hex"`
	Max       int    `json:"max"`
	OutputHex string `json:"output_hex"`
}

// TestConformanceVectors checks the shared vectors against the Go rules: every
// name against envelope.CheckName's text, every stable identifier against
// Register's local refusal, and every notice case against
// envelope.QuoteUntrustedMax, so the vectors and the Go rule cannot disagree.
func TestConformanceVectors(t *testing.T) {
	t.Run("names", testNameVectors)
	t.Run("stable_ids", testStableIDVectors)
	t.Run("notice_quoting", testNoticeQuotingVectors)
}

func testNoticeQuotingVectors(t *testing.T) {
	vectors := readVectors[noticeVector](t, "testdata/notice-quoting.json")
	for _, v := range vectors {
		in, err := hex.DecodeString(v.InputHex)
		if err != nil {
			t.Errorf("%s: input_hex %q: %v", v.Name, v.InputHex, err)
			continue
		}
		want, err := hex.DecodeString(v.OutputHex)
		if err != nil {
			t.Errorf("%s: output_hex %q: %v", v.Name, v.OutputHex, err)
			continue
		}
		if got := envelope.QuoteUntrustedMax(string(in), v.Max); got != string(want) {
			t.Errorf("QuoteUntrustedMax(%s, %d) = %x, want %x", v.InputHex, v.Max, []byte(got), want)
		}
	}
}

func testNameVectors(t *testing.T) {
	vectors := readVectors[nameVector](t, "testdata/names.json")
	seen := map[string]bool{}
	for _, v := range vectors {
		err := envelope.CheckName(v.Name)
		if v.Error == "" {
			if err != nil {
				t.Errorf("CheckName(%q) = %v, want a compliant name", v.Name, err)
			}
			continue
		}
		seen[v.Error] = true
		if err == nil {
			t.Errorf("CheckName(%q) accepted a name the vectors refuse with %q", v.Name, v.Error)
			continue
		}
		if err.Error() != v.Error {
			t.Errorf("CheckName(%q) = %q, want %q", v.Name, err.Error(), v.Error)
		}
	}
	// Rules 1 to 8 of the name rule; rule 9 is a residue no input reaches.
	for _, want := range []string{
		"the name is empty",
		"the name is longer than 128 bytes",
		"the name contains a control or format character",
		"the name contains whitespace",
		"the name contains an uppercase letter",
		`the name contains "@"`,
		`the name contains "*"`,
		"the name has no character a receiver can read",
	} {
		if !seen[want] {
			t.Errorf("no name vector covers the refusal %q", want)
		}
	}
}

func testStableIDVectors(t *testing.T) {
	vectors := readVectors[stableIDVector](t, "testdata/stable_ids.json")

	sock := peerstest.SocketPath(t)
	srv := peerstest.Start(t, sock, peerstest.Handlers{})
	client := peers.NewClient(peers.ClientOptions{Connector: localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: sock, Kind: localclient.KindUser},
		Caller: "this program",
	})})
	t.Cleanup(func() { _ = client.Close() })
	handler := peers.HandlerFunc(func(context.Context, peers.Message) peers.Outcome { return peers.Accepted })

	// Every refused identifier is refused before anything reaches the Broker, so
	// no RegisterAgent call arrives while the refused vectors run.
	for _, v := range vectors {
		if v.OK {
			continue
		}
		before := registerAgentCalls(srv)
		_, err := client.Register(peers.AgentOptions{Name: "worker", StableID: v.StableID}, handler)
		if err == nil {
			t.Errorf("Register accepted the stable identifier %q, want a refusal", v.StableID)
			continue
		}
		if !errors.Is(err, peers.ErrInvalidArgument) {
			t.Errorf("Register(%q) = %v, want an invalid_argument error", v.StableID, err)
		}
		if !strings.Contains(err.Error(), "the stable identifier string must be") {
			t.Errorf("Register(%q) = %q, want the stable identifier rule's text", v.StableID, err.Error())
		}
		if after := registerAgentCalls(srv); after != before {
			t.Errorf("the refusal of %q reached the Broker: RegisterAgent calls went from %d to %d", v.StableID, before, after)
		}
	}

	for _, v := range vectors {
		if !v.OK {
			continue
		}
		inst, err := client.Register(peers.AgentOptions{Name: "worker", StableID: v.StableID}, handler)
		if err != nil {
			t.Errorf("Register refused the stable identifier %q: %v", v.StableID, err)
			continue
		}
		inst.Close()
	}
}

func registerAgentCalls(srv *peerstest.Server) int {
	count := 0
	for _, call := range srv.Calls() {
		if call.Method == "RegisterAgent" {
			count++
		}
	}
	return count
}

func readVectors[T any](t *testing.T, path string) []T {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var out []T
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("decoding %s: %v", path, err)
	}
	if len(out) == 0 {
		t.Fatalf("%s holds no vectors", path)
	}
	return out
}
