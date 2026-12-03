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
			wantErr: "list_agents failed: the system Broker is unavailable; start it with `peers service start --system` (code: internal)",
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
			for _, unwanted := range []string{"peers service install", "peers service run"} {
				if strings.Contains(errText, unwanted) {
					t.Fatalf("error = %q, must not mention %q", errText, unwanted)
				}
			}
			if tc.root && !strings.Contains(errText, "peers service start --system") {
				t.Fatalf("error = %q, want it to name the command root runs", errText)
			}
			if !tc.root && !strings.Contains(errText, "ask the administrator") {
				t.Fatalf("error = %q, want it to name the administrator", errText)
			}
		})
	}
}
