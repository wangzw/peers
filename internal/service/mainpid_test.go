package service

import "testing"

// TestServiceDomain checks that serviceDomain returns the system domain for a
// system service and gui/<uid> for a user one.
func TestServiceDomain(t *testing.T) {
	if got := serviceDomain(true, 501); got != "system" {
		t.Errorf("serviceDomain(system) = %q, want system", got)
	}
	if got := serviceDomain(false, 501); got != "gui/501" {
		t.Errorf("serviceDomain(user) = %q, want gui/501", got)
	}
}

// TestMainPIDReportsTheServiceManagerPID checks that MainPID asks the service
// manager of the Options' slot and returns its pid, for both domains and both
// platforms.
func TestMainPIDReportsTheServiceManagerPID(t *testing.T) {
	run := func(name string, args ...string) ([]byte, error) {
		switch name {
		case "systemctl":
			for _, arg := range args {
				if arg == "--user" {
					return []byte("4242\n"), nil
				}
			}
			return []byte("5353\n"), nil
		case "launchctl":
			if len(args) > 1 && args[1] == "system/"+Label {
				return []byte("state = running\n\tpid = 5353\n"), nil
			}
			return []byte("state = running\n\tpid = 4242\n"), nil
		}
		return nil, nil
	}
	userLinux := Options{GOOS: "linux", Level: LevelUser, UID: 501, Run: run}
	systemLinux := Options{GOOS: "linux", Level: LevelSystem, UID: 501, Run: run}
	userDarwin := Options{GOOS: "darwin", Level: LevelUser, UID: 501, Run: run}
	systemDarwin := Options{GOOS: "darwin", Level: LevelSystem, UID: 501, Run: run}

	cases := []struct {
		name string
		opts Options
		want int
	}{
		{name: "linux user", opts: userLinux, want: 4242},
		{name: "linux system", opts: systemLinux, want: 5353},
		{name: "darwin user", opts: userDarwin, want: 4242},
		{name: "darwin system", opts: systemDarwin, want: 5353},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if pid, ok := MainPID(tc.opts); !ok || pid != tc.want {
				t.Errorf("MainPID() = %d, %v, want pid %d", pid, ok, tc.want)
			}
		})
	}
}
