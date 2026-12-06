package relayclient

import (
	"io"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/config"
)

// TestFixedBrokerSentencesSurviveExtra checks that the Broker's own fixed
// sentences reach the error text instead of extra()'s generic fallback.
func TestFixedBrokerSentencesSurviveExtra(t *testing.T) {
	entry := config.RelayEntry{Name: "home", Address: "relay.example.test:443"}
	cases := []struct {
		name string
		err  *Error
		want string
	}{
		{"silent registration", lostRegistrationError(entry), "no event arrived on the registration stream"},
		{"stream closed", streamReadError(entry, io.EOF), "the registration stream closed"},
	}
	for _, tc := range cases {
		if !strings.Contains(tc.err.Error(), tc.want) {
			t.Errorf("%s text = %q, want %q", tc.name, tc.err.Error(), tc.want)
		}
	}
}
