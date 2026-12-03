package broker

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/broker/localpb"
)

const (
	stableIDErrorText  = "the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters"
	inboxPathErrorText = `the inbox socket path must be absolute, contain no "..", and equal the stable identifier string`
)

// requireStatementRefusal checks that err is an invalid_argument refusal with
// exactly the wanted text.
func requireStatementRefusal(t *testing.T, err *Error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("checkStatement returned no error, want %q", want)
	}
	if err.Code != localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT {
		t.Errorf("code = %v, want invalid_argument", err.Code)
	}
	if err.Message != want {
		t.Errorf("message = %q, want %q", err.Message, want)
	}
}

// TestCheckStatementRefusesBadStableID checks each broken stable identifier
// string rule with its exact refusal text.
func TestCheckStatementRefusesBadStableID(t *testing.T) {
	cases := []struct {
		name     string
		stableID string
	}{
		{"empty", ""},
		{"513-bytes", strings.Repeat("a", 513)},
		{"invalid-utf8", "\xff"},
		{"control-character", "a\x07b"},
		{"del", "a\x7fb"},
		{"c1-control", "a\u0085b"},
		{"format-character", "a\u200bb"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id, socketPath, err := checkStatement(1000, "agent", tc.stableID, "")
			requireStatementRefusal(t, err, stableIDErrorText)
			if id != "" || socketPath != "" {
				t.Errorf("derived (%q, %q), want empty values on a refusal", id, socketPath)
			}
		})
	}
}

// TestCheckStatementRefusesBadInboxSocketPath checks each broken inbox socket
// path rule with its exact refusal text.
func TestCheckStatementRefusesBadInboxSocketPath(t *testing.T) {
	cases := []struct {
		name     string
		path     string
		stableID string
	}{
		{"relative", "relative.sock", "relative.sock"},
		{"dot-dot", "/tmp/../s.sock", "/tmp/../s.sock"},
		{"differs", "/tmp/s.sock", "/tmp/other.sock"},
		{"differs-after-cleaning", "/tmp//s.sock", "/tmp/s.sock"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id, socketPath, err := checkStatement(1000, "agent", tc.stableID, tc.path)
			requireStatementRefusal(t, err, inboxPathErrorText)
			if id != "" || socketPath != "" {
				t.Errorf("derived (%q, %q), want empty values on a refusal", id, socketPath)
			}
		})
	}
}

// TestCheckStatementRefusesBadName checks that each non-compliant name is
// refused with its envelope rule and that the text never echoes the name.
func TestCheckStatementRefusesBadName(t *testing.T) {
	cases := []struct {
		name string
		in   string
		rule string
	}{
		{"empty", "", "is empty"},
		{"longer-than-128-bytes", strings.Repeat("a", 129), "is longer than 128 bytes"},
		{"control-character", "a\x07b", "contains a control or format character"},
		{"format-character", "a\u200bb", "contains a control or format character"},
		{"space-inside", "a b", "contains whitespace"},
		{"uppercase", "abC", "contains an uppercase letter"},
		{"at-sign", "a@b", `contains "@"`},
		{"asterisk", "a*b", `contains "*"`},
		{"backslash", `\`, "has no character a receiver can read"},
		{"quote", `"`, "has no character a receiver can read"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := checkStatement(1000, tc.in, "stable-id", "")
			requireStatementRefusal(t, err, "the name "+tc.rule)
			if tc.in != "" && strings.Contains(err.Message, tc.in) {
				t.Errorf("message %q echoes the name %q", err.Message, tc.in)
			}
		})
	}
}

// TestCheckStatementReportsEarlierStep checks that a statement breaking
// several rules reports the earliest step.
func TestCheckStatementReportsEarlierStep(t *testing.T) {
	_, _, err := checkStatement(1000, "", "", "/tmp/s.sock")
	requireStatementRefusal(t, err, stableIDErrorText)

	_, _, err = checkStatement(1000, "", "relative.sock", "relative.sock")
	requireStatementRefusal(t, err, inboxPathErrorText)

	_, _, err = checkStatement(1000, "", "/tmp/s.sock", "/tmp/../s.sock")
	requireStatementRefusal(t, err, inboxPathErrorText)

	_, _, err = checkStatement(1000, "", "/tmp/s.sock", "/tmp/s.sock")
	requireStatementRefusal(t, err, "the name is empty")
}

// TestCheckStatementAccepts512ByteStableID checks that a 512-byte stable
// identifier string is the longest accepted one.
func TestCheckStatementAccepts512ByteStableID(t *testing.T) {
	id, socketPath, err := checkStatement(1000, "agent", strings.Repeat("b", 512), "")
	if err != nil {
		t.Fatalf("checkStatement(512-byte stable id) = %v, want nil", err)
	}
	if socketPath != "" {
		t.Errorf("socketPath = %q, want empty in the plain form", socketPath)
	}
	if len(id) != 64 {
		t.Errorf("id length = %d, want 64", len(id))
	}
}

// TestCheckStatementPlainID checks the plain form's identifier input and that
// the account and the string both take part in the ID.
func TestCheckStatementPlainID(t *testing.T) {
	const uid = uint32(1000)
	const stableID = "my-agent"

	wantInput := "session:acct/1000/my-agent"
	sum := sha256.Sum256([]byte(wantInput))
	want := AgentID(hex.EncodeToString(sum[:]))

	id, socketPath, err := checkStatement(uid, "agent", stableID, "")
	if err != nil {
		t.Fatalf("checkStatement: %v", err)
	}
	if id != want {
		t.Errorf("id = %q, want the SHA-256 of %q", id, wantInput)
	}
	if socketPath != "" {
		t.Errorf("socketPath = %q, want empty in the plain form", socketPath)
	}

	again, _, err := checkStatement(uid, "other-name", stableID, "")
	if err != nil {
		t.Fatalf("checkStatement again: %v", err)
	}
	if again != id {
		t.Errorf("same account and string gave %q and %q, want one ID", id, again)
	}

	otherUID, _, err := checkStatement(uid+1, "agent", stableID, "")
	if err != nil {
		t.Fatalf("checkStatement with another account: %v", err)
	}
	if otherUID == id {
		t.Errorf("another account gave the same ID %q", id)
	}

	otherString, _, err := checkStatement(uid, "agent", "my-agent-2", "")
	if err != nil {
		t.Fatalf("checkStatement with another string: %v", err)
	}
	if otherString == id {
		t.Errorf("another string gave the same ID %q", id)
	}
}

// TestCheckStatementSocketID checks that the socket form uses AgentIDFor and
// returns the cleaned path.
func TestCheckStatementSocketID(t *testing.T) {
	const path = "/tmp/cc//s.sock"

	wantID, wantPath, err := AgentIDFor(path)
	if err != nil {
		t.Fatalf("AgentIDFor(%q): %v", path, err)
	}
	if wantPath != "/tmp/cc/s.sock" {
		t.Fatalf("AgentIDFor cleaned path = %q, want %q", wantPath, "/tmp/cc/s.sock")
	}

	id, socketPath, checkErr := checkStatement(1000, "agent", path, path)
	if checkErr != nil {
		t.Fatalf("checkStatement: %v", checkErr)
	}
	if id != wantID {
		t.Errorf("id = %q, want AgentIDFor's %q", id, wantID)
	}
	if socketPath != wantPath {
		t.Errorf("socketPath = %q, want the cleaned path %q", socketPath, wantPath)
	}
}

// TestCheckStatementFormsNeverShareID checks that the plain and socket forms
// derive different IDs even from the same stated string.
func TestCheckStatementFormsNeverShareID(t *testing.T) {
	const stated = "/tmp/s.sock"

	plain, plainPath, err := checkStatement(1000, "agent", stated, "")
	if err != nil {
		t.Fatalf("checkStatement plain: %v", err)
	}
	socket, socketPath, err := checkStatement(1000, "agent", stated, stated)
	if err != nil {
		t.Fatalf("checkStatement socket: %v", err)
	}
	if plain == socket {
		t.Errorf("plain and socket forms both gave %q", plain)
	}
	if plainPath != "" {
		t.Errorf("plain socketPath = %q, want empty", plainPath)
	}
	if socketPath != stated {
		t.Errorf("socket socketPath = %q, want %q", socketPath, stated)
	}
}
