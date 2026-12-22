package directory

import (
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// TestConfigSettingsDefaultsWhenNotLoaded checks the value every setting returns before the config is loaded.
func TestConfigSettingsDefaultsWhenNotLoaded(t *testing.T) {
	s := configSettings{}

	if s.Public() {
		t.Error("Public() = true, want false before Load")
	}
	if got := s.Alias(); got != "" {
		t.Errorf("Alias() = %q, want empty before Load", got)
	}
	if got := s.Advertised(); len(got) != 0 {
		t.Errorf("Advertised() = %v, want empty before Load", got)
	}
	if got, err := s.StateDir(); err == nil || got != "" {
		t.Errorf("StateDir() = %q, %v, want an error and an empty path before Load", got, err)
	}
	if got := s.ReconcileInterval(); got != 10*time.Minute {
		t.Errorf("ReconcileInterval() = %v, want 10m", got)
	}
	if got := s.MaxRecords(); got != 1000 {
		t.Errorf("MaxRecords() = %d, want 1000", got)
	}
	if got := s.MaxRecordsPerLink(); got != 250 {
		t.Errorf("MaxRecordsPerLink() = %d, want 250", got)
	}
	if got := s.MaxTopicsPerPublisher(); got != 16 {
		t.Errorf("MaxTopicsPerPublisher() = %d, want 16", got)
	}
	if s.HasRelayKey("relay.example:17443") {
		t.Error("HasRelayKey() = true, want false before Load")
	}
}

// TestConfigSettingsStateDirInMemory checks that an in-memory path set reports
// an empty state directory with a nil error, while an empty path set without it
// is still an error.
func TestConfigSettingsStateDirInMemory(t *testing.T) {
	inMemory := configSettings{paths: func() config.PathSet { return config.PathSet{InMemory: true} }}
	if dir, err := inMemory.StateDir(); err != nil || dir != "" {
		t.Errorf("StateDir() = %q, %v, want an empty path and a nil error for an in-memory path set", dir, err)
	}

	empty := configSettings{paths: func() config.PathSet { return config.PathSet{} }}
	if dir, err := empty.StateDir(); err == nil || dir != "" {
		t.Errorf("StateDir() = %q, %v, want an error and an empty path for an empty path set without InMemory", dir, err)
	}
}

// TestConfigSettingsHasRelayKeyDefaultsToConfig checks that without a hook
// HasRelayKey answers config.HasRelayKey, which is false in this test binary
// because the config is not loaded.
func TestConfigSettingsHasRelayKeyDefaultsToConfig(t *testing.T) {
	const relay = "relay.example:17443"
	s := configSettings{}

	if got, want := s.HasRelayKey(relay), config.HasRelayKey(relay); got != want {
		t.Errorf("HasRelayKey(%q) without a hook = %v, want config.HasRelayKey = %v", relay, got, want)
	}
	if s.HasRelayKey(relay) {
		t.Error("HasRelayKey() without a hook = true, want false before Load")
	}
}

// TestConfigSettingsHasRelayKeyReachesHook checks that HasRelayKey forwards the
// relay to its hook.
func TestConfigSettingsHasRelayKeyReachesHook(t *testing.T) {
	var asked string
	s := configSettings{hasRelayKey: func(relay string) bool {
		asked = relay
		return true
	}}

	if !s.HasRelayKey("relay.example:17443") {
		t.Error("HasRelayKey() = false, want the hook's true")
	}
	if asked != "relay.example:17443" {
		t.Errorf("HasRelayKey() asked for %q, want relay.example:17443", asked)
	}
	if (configSettings{}).HasRelayKey("relay.example:17443") {
		t.Error("HasRelayKey() without a hook = true, want false")
	}
}

// TestConfigSettingsAuditForwards checks that Audit passes the event through to
// the configured audit function.
func TestConfigSettingsAuditForwards(t *testing.T) {
	var got config.Event
	s := configSettings{audit: func(e config.Event) { got = e }}
	want := config.Event{Event: config.EventAddressListRefused, Detail: "advertised address list exceeds 8 direct or 4 relay items"}

	s.Audit(want)

	if got.Event != want.Event || got.Detail != want.Detail {
		t.Errorf("Audit() forwarded %+v, want %+v", got, want)
	}
}

// TestConfigSettingsReadsLiveValues checks that each call reads the current value through the seam.
func TestConfigSettingsReadsLiveValues(t *testing.T) {
	values := map[string]config.Value{
		"broker.public":         {Kind: config.KindBool, Bool: true},
		"directory.max_records": {Kind: config.KindInt, Int: 3},
	}
	get := func(key string) (config.Value, error) {
		v, ok := values[key]
		if !ok {
			return config.Value{}, config.ErrUnknownKey
		}
		return v, nil
	}
	addrs := []config.AdvertisedAddr{{Kind: config.AdvertisedKindDirect, Addr: "198.51.100.4:17443"}}
	s := configSettings{
		get: get,
		advertised: func() []config.AdvertisedAddr {
			return addrs
		},
	}

	if !s.Public() {
		t.Error("Public() = false, want true")
	}
	if got := s.MaxRecords(); got != 3 {
		t.Errorf("MaxRecords() = %d, want 3", got)
	}

	values["directory.max_records"] = config.Value{Kind: config.KindInt, Int: 5}
	if got := s.MaxRecords(); got != 5 {
		t.Errorf("MaxRecords() after change = %d, want 5", got)
	}

	got := s.Advertised()
	if len(got) != 1 || got[0].Addr != addrs[0].Addr {
		t.Errorf("Advertised() = %v, want %v", got, addrs)
	}
	addrs[0].Addr = "203.0.113.9:17443"
	got[0].Addr = "mutated"
	if again := s.Advertised(); again[0].Addr != "203.0.113.9:17443" {
		t.Errorf("Advertised() aliases the source slice: got %q", again[0].Addr)
	}

	emptyPaths := configSettings{paths: func() config.PathSet { return config.PathSet{} }}
	if _, err := emptyPaths.StateDir(); err == nil {
		t.Error("StateDir() with an empty StateDir path = nil error, want an error")
	}

	withDir := configSettings{paths: func() config.PathSet { return config.PathSet{StateDir: "/var/lib/peers/state"} }}
	if dir, err := withDir.StateDir(); err != nil || dir != "/var/lib/peers/state" {
		t.Errorf("StateDir() = %q, %v, want /var/lib/peers/state", dir, err)
	}
}
