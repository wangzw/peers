package service

import (
	"errors"
	"testing"
)

func TestLevelOf(t *testing.T) {
	cases := []struct {
		euid int
		want Level
	}{
		{0, LevelSystem},
		{1, LevelUser},
		{501, LevelUser},
	}
	for _, tc := range cases {
		if got := LevelOf(tc.euid); got != tc.want {
			t.Errorf("LevelOf(%d) = %v, want %v", tc.euid, got, tc.want)
		}
	}
}

func TestLevelString(t *testing.T) {
	if got, want := LevelUser.String(), "user"; got != want {
		t.Errorf("LevelUser.String() = %q, want %q", got, want)
	}
	if got, want := LevelSystem.String(), "system"; got != want {
		t.Errorf("LevelSystem.String() = %q, want %q", got, want)
	}
}

func TestNotInstalledErrorText(t *testing.T) {
	cases := []struct {
		name string
		err  *NotInstalledError
		want string
	}{
		{
			name: "user level",
			err:  &NotInstalledError{Command: "start", Level: LevelUser},
			want: "no Broker service is installed at the user level; install it with peers service install",
		},
		{
			name: "system level",
			err:  &NotInstalledError{Command: "restart", Level: LevelSystem},
			want: "no Broker service is installed at the system level; install it with sudo peers service install",
		},
		{
			name: "system level has one",
			err:  &NotInstalledError{Command: "stop", Level: LevelUser, AtSystemLevel: true},
			want: "no Broker service is installed at the user level, but one is installed at the system level; run it with sudo: sudo peers service stop",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.err.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
			if !errors.Is(tc.err, ErrNotInstalled) {
				t.Errorf("%v does not match ErrNotInstalled", tc.err)
			}
		})
	}
}
