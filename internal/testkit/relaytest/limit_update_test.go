package relaytest

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/wangzw/peers/pkg/relay/relayproto"
)

// TestSetUsersUpdatesLimits checks that limits changed through SetUsers reach a
// running engine: GET /v2/me reports the new value for the relay user.
func TestSetUsersUpdatesLimits(t *testing.T) {
	key := "prk_" + strings.Repeat("0", 52)
	user := User{Name: "home", Keys: []Key{{ID: "aaaaaaaa", Secret: key}}, Limits: Limits{Registrations: 2}}
	r := New(t, Options{Users: []User{user}})
	c := client(t, r)
	if got := registrationsLimit(t, c, r, key); got != 2 {
		t.Fatalf("registrations limit = %d, want 2", got)
	}
	user.Limits.Registrations = 7
	r.SetUsers(user)
	if got := registrationsLimit(t, c, r, key); got != 7 {
		t.Fatalf("registrations limit = %d after SetUsers, want 7", got)
	}
}

// registrationsLimit returns the registration limit GET /v2/me reports.
func registrationsLimit(t *testing.T, c *http.Client, r *Relay, key string) int64 {
	t.Helper()
	status, body := get(t, c, "https://"+r.Addr()+relayproto.PathMe, key)
	if status != http.StatusOK {
		t.Fatalf("GET /v2/me: status %d: %s", status, body)
	}
	var me relayproto.MeResponse
	if err := json.Unmarshal(body, &me); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	return me.Limits.Registrations
}
