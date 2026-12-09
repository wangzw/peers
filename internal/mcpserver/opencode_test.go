package mcpserver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestOpencodeIdentityFromCall checks that a valid session id becomes the
// stable identifier string and that every unusable value is missing.
func TestOpencodeIdentityFromCall(t *testing.T) {
	metaWith := func(v any) map[string]any {
		return map[string]any{opencodeSessionMetaKey: v}
	}

	found := []struct {
		name string
		id   string
	}{
		{"letters and digits", "ses_aB3"},
		{"one-character tail", "ses_a"},
		{"64-character tail", "ses_" + strings.Repeat("Z", 64)},
		{"observed-style hex tail", "ses_da4a05c8f1e2d3c4b5a69788"},
	}
	for _, tc := range found {
		t.Run(tc.name, func(t *testing.T) {
			id, ok := opencodeIdentityFromCall(metaWith(tc.id), typeEnv{})
			if !ok {
				t.Fatalf("opencodeIdentityFromCall(%q) = missing, want an identity", tc.id)
			}
			if want := "opencode:" + tc.id; id.stableID != want {
				t.Fatalf("stableID = %q, want %q", id.stableID, want)
			}
		})
	}

	missing := []struct {
		name string
		meta map[string]any
	}{
		{"missing key", map[string]any{}},
		{"nil meta", nil},
		{"non-string", metaWith(42)},
		{"empty string", metaWith("")},
		{"no prefix", metaWith("da4a05c8")},
		{"ses_ alone", metaWith("ses_")},
		{"65-character tail", metaWith("ses_" + strings.Repeat("a", 65))},
		{"parent path", metaWith("ses_../x")},
		{"slash", metaWith("ses_ab/cd")},
		{"hyphen", metaWith("ses_ab-cd")},
	}
	for _, tc := range missing {
		t.Run(tc.name, func(t *testing.T) {
			if id, ok := opencodeIdentityFromCall(tc.meta, typeEnv{}); ok {
				t.Fatalf("opencodeIdentityFromCall(%v) = (%+v, true), want missing", tc.meta, id)
			}
		})
	}
}

// TestOpencodeName checks that the working directory's base name is normalized
// and checked, and that an unusable one falls back to opencode.
func TestOpencodeName(t *testing.T) {
	cases := []struct {
		name    string
		workDir string
		want    string
	}{
		{"spaces and case", "/work/API Service", "api-service"},
		{"surrounding spaces", "/work/ billing ", "billing"},
		{"at sign", "/work/a@b", "opencode"},
		{"empty base name", "/work/.", "opencode"},
		{"root", "/", "opencode"},
		{"unknown directory", "", "opencode"},
		{"long name", "/work/" + strings.Repeat("a", 200), strings.Repeat("a", 128)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := opencodeName(tc.workDir); got != tc.want {
				t.Fatalf("opencodeName(%q) = %q, want %q", tc.workDir, got, tc.want)
			}
		})
	}

	id, ok := opencodeIdentityFromCall(map[string]any{opencodeSessionMetaKey: "ses_a"}, typeEnv{workDir: "/work/API Service"})
	if !ok {
		t.Fatal("opencodeIdentityFromCall did not find the identity")
	}
	if id.name != "api-service" {
		t.Fatalf("identity name = %q, want the working directory's normalized base name", id.name)
	}
}

// TestValidOpencodeSessionID checks the tail length and character rules.
func TestValidOpencodeSessionID(t *testing.T) {
	cases := []struct {
		name string
		id   string
		want bool
	}{
		{"one character", "ses_a", true},
		{"64 characters", "ses_" + strings.Repeat("a", 64), true},
		{"empty tail", "ses_", false},
		{"65 characters", "ses_" + strings.Repeat("a", 65), false},
		{"non-ASCII letter", "ses_é", false},
		{"underscore in tail", "ses_a_b", false},
		{"dot in tail", "ses_a.b", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := validOpencodeSessionID(tc.id); got != tc.want {
				t.Fatalf("validOpencodeSessionID(%q) = %v, want %v", tc.id, got, tc.want)
			}
		})
	}
}

// opencodeTestPassword stands in for the record's password in every test; a
// failure test checks that no error text carries it.
const opencodeTestPassword = "pw-5ecret"

func opencodeTestRecord(recordURL string, pid int) string {
	return fmt.Sprintf(`{"id":"rec1","version":"2.5.0","url":"%s","pid":%d,"password":"%s"}`,
		recordURL, pid, opencodeTestPassword)
}

func writeOpencodeRecord(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("creating the record's directory: %v", err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing the service record: %v", err)
	}
}

func opencodeTestSource(path string, parent int) serviceRecordSource {
	return serviceRecordSource{
		path:      path,
		parentPID: func() int { return parent },
		readFile:  readOpencodeServiceRecordFile,
	}
}

// TestOpencodeServiceRecordLoad checks the fields load requires, the parent pid
// check, the loopback rule and that no error names the password.
func TestOpencodeServiceRecordLoad(t *testing.T) {
	const parent = 4242

	tests := []struct {
		name    string
		content string
		wantErr string // a substring of the error; "" wants the record to load
		wantIs  error
		wantURL string
	}{
		{"loopback IP", opencodeTestRecord("http://127.0.0.1:49374", parent), "", nil, "http://127.0.0.1:49374"},
		{"IPv6 loopback", opencodeTestRecord("http://[::1]:49374", parent), "", nil, "http://[::1]:49374"},
		{"localhost name", opencodeTestRecord("http://localhost:49374", parent), "loopback http", errServiceNotLoopback, ""},
		{"https", opencodeTestRecord("https://127.0.0.1:49374", parent), "loopback http", errServiceNotLoopback, ""},
		{"non-loopback IP", opencodeTestRecord("http://10.1.2.3:49374", parent), "loopback http", errServiceNotLoopback, ""},
		{"another host name", opencodeTestRecord("http://broker.example:49374", parent), "loopback http", errServiceNotLoopback, ""},
		{"another pid", opencodeTestRecord("http://127.0.0.1:49374", parent+1), "names another process", errServiceNotParent, ""},
		{"missing url", `{"pid":4242,"password":"pw-5ecret"}`, `field "url" is missing`, nil, ""},
		{"url not a string", `{"url":5,"pid":4242,"password":"pw-5ecret"}`, `field "url" is not a string`, nil, ""},
		{"missing pid", `{"url":"http://127.0.0.1:1","password":"pw-5ecret"}`, `field "pid" is missing`, nil, ""},
		{"pid not a number", `{"url":"http://127.0.0.1:1","pid":"4242","password":"pw-5ecret"}`, `field "pid" is not a number`, nil, ""},
		{"pid not an integer", `{"url":"http://127.0.0.1:1","pid":4242.5,"password":"pw-5ecret"}`, `field "pid" is not an integer`, nil, ""},
		{"missing password", `{"url":"http://127.0.0.1:1","pid":4242}`, `field "password" is missing`, nil, ""},
		{"password not a string", `{"url":"http://127.0.0.1:1","pid":4242,"password":7}`, `field "password" is not a string`, nil, ""},
		{"malformed JSON", `{"url":`, "not a JSON object", nil, ""},
		{"array", `[]`, "not a JSON object", nil, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "service.json")
			writeOpencodeRecord(t, path, tt.content)

			svc, err := opencodeTestSource(path, parent).load()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("load returned error %q, want the record", err)
				}
				if svc.URL != tt.wantURL {
					t.Errorf("URL = %q, want %q", svc.URL, tt.wantURL)
				}
				if svc.PID != parent {
					t.Errorf("PID = %d, want %d", svc.PID, parent)
				}
				if svc.Password != opencodeTestPassword {
					t.Errorf("Password = %q, want the record's", svc.Password)
				}
				return
			}
			if err == nil {
				t.Fatal("load accepted the record, want an error")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %q, want it to contain %q", err, tt.wantErr)
			}
			if tt.wantIs != nil && !errors.Is(err, tt.wantIs) {
				t.Errorf("error = %q, want it to wrap %v", err, tt.wantIs)
			}
			if strings.Contains(err.Error(), opencodeTestPassword) {
				t.Errorf("error %q carries the record's password", err)
			}
		})
	}
}

// TestOpencodeServiceRecordUnusableFile checks the files load refuses before
// parsing: missing, not regular, too large, and an unknown state directory.
func TestOpencodeServiceRecordUnusableFile(t *testing.T) {
	const parent = 4242

	t.Run("missing", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "service.json")
		_, err := opencodeTestSource(path, parent).load()
		if !errors.Is(err, errNoServiceRecord) {
			t.Fatalf("load error = %v, want errNoServiceRecord", err)
		}
	})

	t.Run("not a regular file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "service.json")
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatalf("making a directory at the record path: %v", err)
		}
		_, err := opencodeTestSource(path, parent).load()
		if !errors.Is(err, errNoServiceRecord) {
			t.Fatalf("load error = %v, want errNoServiceRecord", err)
		}
	})

	t.Run("over the size limit", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "service.json")
		content := opencodeTestRecord("http://127.0.0.1:1", parent) +
			strings.Repeat(" ", opencodeServiceRecordMaxBytes)
		writeOpencodeRecord(t, path, content)
		_, err := opencodeTestSource(path, parent).load()
		if !errors.Is(err, errNoServiceRecord) {
			t.Fatalf("load error = %v, want errNoServiceRecord", err)
		}
		if strings.Contains(err.Error(), opencodeTestPassword) {
			t.Errorf("error %q carries the record's password", err)
		}
	})

	t.Run("unknown state directory", func(t *testing.T) {
		_, err := opencodeTestSource("", parent).load()
		if !errors.Is(err, errNoServiceRecord) {
			t.Fatalf("load error = %v, want errNoServiceRecord", err)
		}
	})
}

// TestOpencodeServiceRecordPath checks the record's location under
// XDG_STATE_HOME and its fallback to HOME.
func TestOpencodeServiceRecordPath(t *testing.T) {
	const parent = 4242

	t.Run("XDG_STATE_HOME set", func(t *testing.T) {
		stateDir := t.TempDir()
		env := typeEnv{getenv: func(key string) string {
			if key == "XDG_STATE_HOME" {
				return stateDir
			}
			return "unused"
		}}
		want := filepath.Join(stateDir, "opencode", "service.json")
		if got := opencodeServiceRecordPath(env); got != want {
			t.Fatalf("path = %q, want %q", got, want)
		}
		writeOpencodeRecord(t, want, opencodeTestRecord("http://127.0.0.1:49374", parent))

		src := newOpencodeServiceRecordSource(env)
		src.parentPID = func() int { return parent }
		if svc, err := src.load(); err != nil || svc.PID != parent {
			t.Fatalf("load from XDG_STATE_HOME = (%+v, %v), want the record", svc, err)
		}
	})

	for _, tc := range []struct {
		name string
		env  func(home string) typeEnv
	}{
		{
			name: "XDG_STATE_HOME empty",
			env: func(home string) typeEnv {
				return typeEnv{getenv: func(key string) string {
					if key == "HOME" {
						return home
					}
					return ""
				}}
			},
		},
		{
			name: "XDG_STATE_HOME unset with HOME",
			env: func(home string) typeEnv {
				vars := map[string]string{"HOME": home}
				return typeEnv{getenv: func(key string) string { return vars[key] }}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			env := tc.env(home)
			want := filepath.Join(home, ".local", "state", "opencode", "service.json")
			if got := opencodeServiceRecordPath(env); got != want {
				t.Fatalf("path = %q, want %q", got, want)
			}
			writeOpencodeRecord(t, want, opencodeTestRecord("http://127.0.0.1:49374", parent))

			src := newOpencodeServiceRecordSource(env)
			src.parentPID = func() int { return parent }
			if svc, err := src.load(); err != nil || svc.PID != parent {
				t.Fatalf("load from HOME = (%+v, %v), want the record", svc, err)
			}
		})
	}

	t.Run("no state directory", func(t *testing.T) {
		env := typeEnv{getenv: func(string) string { return "" }}
		if got := opencodeServiceRecordPath(env); got != "" {
			t.Fatalf("path = %q, want empty", got)
		}
	})
}

// TestOpencodeReachabilityCheck checks that the check passes for a record this
// process's parent wrote and reports the load error otherwise.
func TestOpencodeReachabilityCheck(t *testing.T) {
	const parent = 4242
	path := filepath.Join(t.TempDir(), "service.json")
	writeOpencodeRecord(t, path, opencodeTestRecord("http://127.0.0.1:49374", parent))

	src := opencodeTestSource(path, parent)
	if err := src.reachabilityCheck()(); err != nil {
		t.Fatalf("reachabilityCheck = %v, want nil", err)
	}

	src.parentPID = func() int { return parent + 1 }
	if err := src.reachabilityCheck()(); !errors.Is(err, errServiceNotParent) {
		t.Fatalf("reachabilityCheck = %v, want errServiceNotParent", err)
	}
}
