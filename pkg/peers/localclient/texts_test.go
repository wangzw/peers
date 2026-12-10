package localclient

import (
	"strings"
	"testing"
)

// TestNoSystemBrokerTextNamesTheRightActor checks which actor each empty
// system-Broker text names, and the full preflight error the model sees.
func TestNoSystemBrokerTextNamesTheRightActor(t *testing.T) {
	cases := []struct {
		name    string
		root    bool
		text    string
		wantErr string
	}{
		{
			name:    "non-root asks the administrator",
			text:    textNoSystemBrokerNonRoot,
			wantErr: "list_agents failed: the system Broker is unavailable; ask the administrator to start it (code: internal)",
		},
		{
			name:    "root runs the command",
			root:    true,
			text:    textNoSystemBrokerRoot,
			wantErr: "list_agents failed: the system Broker is unavailable; start it with `peers-broker start` (code: internal)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := systemBrokerText(tc.root); got != tc.text {
				t.Fatalf("systemBrokerText(%t) = %q, want %q", tc.root, got, tc.text)
			}
			errText := "list_agents failed: " + tc.text + " (code: internal)"
			if errText != tc.wantErr {
				t.Fatalf("preflight error = %q, want %q", errText, tc.wantErr)
			}
			for _, unwanted := range []string{"peers service", "peers-broker install", "peers-broker run"} {
				if strings.Contains(errText, unwanted) {
					t.Fatalf("error = %q, must not mention %q", errText, unwanted)
				}
			}
			if tc.root && !strings.Contains(errText, "peers-broker start") {
				t.Fatalf("error = %q, want it to name the command root runs", errText)
			}
			if !tc.root && !strings.Contains(errText, "ask the administrator") {
				t.Fatalf("error = %q, want it to name the administrator", errText)
			}
		})
	}
}

// TestEmbeddedTextsNameNoRemedy checks the embedded target's two texts and that
// neither names a way to start or install a Broker.
func TestEmbeddedTextsNameNoRemedy(t *testing.T) {
	if textEmbeddedStarting != "the embedded Broker is still starting; retry shortly" {
		t.Fatalf("textEmbeddedStarting = %q", textEmbeddedStarting)
	}
	for _, text := range []string{
		textEmbeddedStarting,
		textEmbeddedFailedPrefix + "the persistence directory is in use",
	} {
		for _, unwanted := range []string{"peers service", "install", "start a Broker"} {
			if strings.Contains(text, unwanted) {
				t.Fatalf("embedded text %q must not mention %q", text, unwanted)
			}
		}
	}
}
