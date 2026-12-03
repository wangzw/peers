package service

import (
	"strings"
	"testing"
)

// TestKindBrokerIsZero checks that an Options literal without Kind acts on the Broker.
func TestKindBrokerIsZero(t *testing.T) {
	var k Kind
	if k != KindBroker {
		t.Errorf("zero Kind = %v, want KindBroker", k)
	}
}

// TestKindString checks the word each kind contributes to output lines.
func TestKindString(t *testing.T) {
	if got, want := KindBroker.String(), "Broker"; got != want {
		t.Errorf("KindBroker.String() = %q, want %q", got, want)
	}
	if got, want := KindRelay.String(), "relay"; got != want {
		t.Errorf("KindRelay.String() = %q, want %q", got, want)
	}
}

// TestDefinitionName checks the unit name or launchd label each kind's slot has on both platforms.
func TestDefinitionName(t *testing.T) {
	cases := []struct {
		name string
		opts Options
		want string
	}{
		{"linux Broker", Options{GOOS: "linux", Kind: KindBroker}, "peers.service"},
		{"darwin Broker", Options{GOOS: "darwin", Kind: KindBroker}, "io.github.wangzw.peers"},
		{"linux relay", Options{GOOS: "linux", Kind: KindRelay}, "peers-relay.service"},
		{"darwin relay", Options{GOOS: "darwin", Kind: KindRelay}, "io.github.wangzw.peers.relay"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DefinitionName(tc.opts); got != tc.want {
				t.Errorf("DefinitionName(%+v) = %q, want %q", tc.opts, got, tc.want)
			}
		})
	}
}

// TestNotInstalledErrorRelayText checks the relay form of every not-installed text.
func TestNotInstalledErrorRelayText(t *testing.T) {
	cases := []struct {
		name string
		err  *NotInstalledError
		want string
	}{
		{
			name: "user level",
			err:  &NotInstalledError{Command: "start", Kind: KindRelay, Level: LevelUser},
			want: "no relay service is installed at the user level; install it with peers service install --relay",
		},
		{
			name: "system level",
			err:  &NotInstalledError{Command: "restart", Kind: KindRelay, Level: LevelSystem},
			want: "no relay service is installed at the system level; install it with sudo peers service install --relay",
		},
		{
			name: "system level has one",
			err:  &NotInstalledError{Command: "stop", Kind: KindRelay, Level: LevelUser, AtSystemLevel: true},
			want: "no relay service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service stop --relay",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.err.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestDescribeRelayNotImplemented checks that DescribeRelay reports the missing implementation.
func TestDescribeRelayNotImplemented(t *testing.T) {
	view, err := DescribeRelay(Options{Kind: KindRelay})
	if err == nil {
		t.Fatalf("DescribeRelay returned %+v and no error, want an error", view)
	}
	if !strings.Contains(err.Error(), "not implemented") {
		t.Errorf("DescribeRelay error = %q, want it to say not implemented", err)
	}
}
