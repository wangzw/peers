package mcpserver

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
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
		{"malformed JSON", `{"url":`, "not a JSON object", errNoServiceRecord, ""},
		{"array", `[]`, "not a JSON object", errNoServiceRecord, ""},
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

// newOpencodeTestLookup returns a lookup whose record is the given URL and pid,
// with the record written under a test state directory.
func newOpencodeTestLookup(t *testing.T, recordURL string, parent int) *opencodeSessionLookup {
	t.Helper()
	stateDir := t.TempDir()
	env := typeEnv{getenv: func(key string) string {
		if key == "XDG_STATE_HOME" {
			return stateDir
		}
		return ""
	}}
	path := filepath.Join(stateDir, "opencode", "service.json")
	writeOpencodeRecord(t, path, opencodeTestRecord(recordURL, parent))
	lookup := newOpencodeSessionLookup(env)
	lookup.source.parentPID = func() int { return parent }
	return lookup
}

// TestOpencodeSessionLookup checks the answers of the session lookup, its Basic
// authentication, its per-id cache of definite answers and that no request URL
// or error carries the password.
func TestOpencodeSessionLookup(t *testing.T) {
	const parent = 4242

	var mu sync.Mutex
	hits := map[string]int{}
	var seenURLs []string
	var authUser, authPassword string
	var authOK bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/api/session/")
		user, password, ok := r.BasicAuth()
		mu.Lock()
		hits[id]++
		seenURLs = append(seenURLs, r.URL.String())
		authUser, authPassword, authOK = user, password, ok
		mu.Unlock()
		switch id {
		case "ses_main":
			_, _ = fmt.Fprint(w, `{"data":{"id":"ses_main"}}`)
		case "ses_child":
			_, _ = fmt.Fprint(w, `{"data":{"id":"ses_child","parentID":"ses_main"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	lookup := newOpencodeTestLookup(t, srv.URL, parent)

	if parentID, err := lookup.parent("ses_main"); err != nil || parentID != "" {
		t.Fatalf("parent of the main session = (%q, %v), want (\"\", nil)", parentID, err)
	}

	if parentID, err := lookup.parent("ses_child"); err != nil || parentID != "ses_main" {
		t.Fatalf("parent of the child = (%q, %v), want (ses_main, nil)", parentID, err)
	}

	_, err := lookup.parent("ses_missing")
	if err == nil {
		t.Fatal("parent of a missing session = nil, want a not-reachable error")
	}
	if got := opencodeLookupText(err); got != textOpencodeLookupFailed {
		t.Errorf("missing-session text = %q, want the failed-lookup text", got)
	}
	if strings.Contains(err.Error(), opencodeTestPassword) {
		t.Errorf("error %q carries the password", err)
	}

	mu.Lock()
	user, password, ok := authUser, authPassword, authOK
	for _, raw := range seenURLs {
		if strings.Contains(raw, opencodeTestPassword) {
			t.Errorf("request URL %q carries the password", raw)
		}
	}
	mu.Unlock()
	if !ok || user != opencodeAuthUsername || password != opencodeTestPassword {
		t.Errorf("Basic auth = (%q, %q, %v), want (%q, %q, true)", user, password, ok, opencodeAuthUsername, opencodeTestPassword)
	}

	// A second lookup of a session with a definite answer sends no request: a
	// reported parentID, "" included, is kept for the life of the lookup.
	mu.Lock()
	mainBefore, childBefore := hits["ses_main"], hits["ses_child"]
	mu.Unlock()
	_, _ = lookup.parent("ses_main")
	_, _ = lookup.parent("ses_child")
	mu.Lock()
	mainAfter, childAfter := hits["ses_main"], hits["ses_child"]
	mu.Unlock()
	if mainAfter != mainBefore || childAfter != childBefore {
		t.Errorf("a second lookup of a definite answer sent a request, want the cache to answer")
	}

	// A failed lookup is not kept: the second lookup of the missing session
	// asks again.
	mu.Lock()
	missingBefore := hits["ses_missing"]
	mu.Unlock()
	_, _ = lookup.parent("ses_missing")
	mu.Lock()
	missingAfter := hits["ses_missing"]
	mu.Unlock()
	if missingAfter != missingBefore+1 {
		t.Errorf("a second lookup of a failed session sent %d requests, want it tried again", missingAfter-missingBefore)
	}
}

// TestOpencodeSessionLookupRetriesFailure checks that a failed lookup is not
// cached: the service answers an error on the first call and the session's
// record on the second, and the second call registers the session.
func TestOpencodeSessionLookupRetriesFailure(t *testing.T) {
	const parent = 4242
	var mu sync.Mutex
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		requests++
		n := requests
		mu.Unlock()
		if n == 1 {
			http.Error(w, "temporary failure", http.StatusInternalServerError)
			return
		}
		_, _ = fmt.Fprint(w, `{"data":{"id":"ses_main"}}`)
	}))
	defer srv.Close()

	lookup := newOpencodeTestLookup(t, srv.URL, parent)

	_, err := lookup.parent("ses_main")
	if !errors.Is(err, errOpencodeSessionLookup) {
		t.Fatalf("first parent = %v, want errOpencodeSessionLookup", err)
	}
	if got := opencodeLookupText(err); got != textOpencodeLookupFailed {
		t.Errorf("first lookup text = %q, want the failed-lookup text", got)
	}

	if parentID, err := lookup.parent("ses_main"); err != nil || parentID != "" {
		t.Fatalf("second parent = (%q, %v), want (\"\", nil)", parentID, err)
	}

	mu.Lock()
	got := requests
	mu.Unlock()
	if got != 2 {
		t.Errorf("requests = %d, want 2", got)
	}
}

// TestOpencodeSessionLookupConcurrentIDs checks that a lookup of one session id
// does not hold up the lookup of another: both requests are in flight at once.
func TestOpencodeSessionLookupConcurrentIDs(t *testing.T) {
	const parent = 4242
	arrived := make(chan struct{}, 2)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case arrived <- struct{}{}:
		case <-time.After(5 * time.Second):
		}
		select {
		case <-release:
		case <-time.After(2 * time.Second):
			http.Error(w, "the other lookup did not run at once", http.StatusInternalServerError)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/session/")
		_, _ = fmt.Fprintf(w, `{"data":{"id":%q}}`, id)
	}))
	defer srv.Close()

	lookup := newOpencodeTestLookup(t, srv.URL, parent)

	ids := []string{"ses_one", "ses_two"}
	errs := make([]error, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			_, errs[i] = lookup.parent(id)
		}(i, id)
	}

	for range ids {
		select {
		case <-arrived:
		case <-time.After(5 * time.Second):
			t.Fatal("the two lookups did not run at once")
		}
	}
	close(release)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("lookup of %q = %v, want the session to register", ids[i], err)
		}
	}
}

// TestOpencodeSessionLookupSingleFlight checks that concurrent lookups of one
// session id share one request.
func TestOpencodeSessionLookupSingleFlight(t *testing.T) {
	const parent = 4242
	var mu sync.Mutex
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()
		time.Sleep(100 * time.Millisecond)
		_, _ = fmt.Fprint(w, `{"data":{"id":"ses_main"}}`)
	}))
	defer srv.Close()

	lookup := newOpencodeTestLookup(t, srv.URL, parent)

	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = lookup.parent("ses_main")
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("lookup %d = %v, want the session to register", i, err)
		}
	}
	mu.Lock()
	got := requests
	mu.Unlock()
	if got != 1 {
		t.Errorf("requests = %d, want one shared request", got)
	}
}

// TestOpencodeSessionLookupProbePanicReleasesWaiters checks that a panic in the
// single-flight leader's probe removes the in-flight call and closes its done
// channel, releasing a waiter with a not-reachable answer instead of leaving it
// blocked forever.
func TestOpencodeSessionLookupProbePanicReleasesWaiters(t *testing.T) {
	lookup := newOpencodeTestLookup(t, "http://127.0.0.1:1", 4242)

	var captured *opencodeLookupCall
	lookup.source.readFile = func(string) ([]byte, error) {
		lookup.mu.Lock()
		captured = lookup.calls["ses_main"]
		lookup.mu.Unlock()
		panic("probe panic")
	}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("lookup returned without panicking, want the test's panic to reach it")
			}
		}()
		_, _ = lookup.parent("ses_main")
	}()

	if captured == nil {
		t.Fatal("the in-flight call was not registered, want the test to observe it")
	}
	select {
	case <-captured.done:
	case <-time.After(time.Second):
		t.Fatal("the in-flight call's done channel stayed open, want the leader's panic to close it")
	}
	if captured.err == nil {
		t.Error("the released call carries nil, want a not-reachable answer")
	}
	lookup.mu.Lock()
	_, still := lookup.calls["ses_main"]
	lookup.mu.Unlock()
	if still {
		t.Error("the in-flight call stayed in the map after the panic")
	}
}

// TestOpencodeSessionLookupFailure checks that a record that cannot be loaded
// or a service that does not answer is refused with the failed-lookup text, and
// that no error carries the password.
func TestOpencodeSessionLookupFailure(t *testing.T) {
	const parent = 4242

	t.Run("no record", func(t *testing.T) {
		stateDir := t.TempDir()
		env := typeEnv{getenv: func(string) string { return stateDir }}
		lookup := newOpencodeSessionLookup(env)
		lookup.source.parentPID = func() int { return parent }
		_, err := lookup.parent("ses_main")
		if !errors.Is(err, errNoServiceRecord) {
			t.Fatalf("parent = %v, want errNoServiceRecord", err)
		}
		if got := opencodeLookupText(err); got != textOpencodeLookupFailed {
			t.Errorf("text = %q, want the failed-lookup text", got)
		}
	})

	t.Run("service does not answer", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		recordURL := srv.URL
		srv.Close()
		lookup := newOpencodeTestLookup(t, recordURL, parent)
		_, err := lookup.parent("ses_main")
		if !errors.Is(err, errOpencodeSessionLookup) {
			t.Fatalf("parent = %v, want errOpencodeSessionLookup", err)
		}
		if got := opencodeLookupText(err); got != textOpencodeLookupFailed {
			t.Errorf("text = %q, want the failed-lookup text", got)
		}
		if strings.Contains(err.Error(), opencodeTestPassword) {
			t.Errorf("error %q carries the password", err)
		}
	})

	t.Run("answer names no session", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprint(w, `{"data":null}`)
		}))
		defer srv.Close()
		lookup := newOpencodeTestLookup(t, srv.URL, parent)
		if _, err := lookup.parent("ses_main"); !errors.Is(err, errOpencodeSessionLookup) {
			t.Fatalf("parent = %v, want errOpencodeSessionLookup", err)
		}
	})

	t.Run("another parent pid", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprint(w, `{"data":{"id":"ses_main"}}`)
		}))
		defer srv.Close()
		lookup := newOpencodeTestLookup(t, srv.URL, parent+1)
		lookup.source.parentPID = func() int { return parent }
		_, err := lookup.parent("ses_main")
		if !errors.Is(err, errServiceNotParent) {
			t.Fatalf("parent = %v, want errServiceNotParent", err)
		}
		if got := opencodeLookupText(err); got != textOpencodePrivateServer {
			t.Errorf("text = %q, want the private-server text", got)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		// The handler answers the header at once and then holds the body open
		// until the client gives up, so only the request context bounds the
		// call; with the context timeout in place the 50 ms seam fires.
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-r.Context().Done()
		}))
		defer srv.Close()
		defer srv.CloseClientConnections()
		lookup := newOpencodeTestLookup(t, srv.URL, parent)
		lookup.timeout = 50 * time.Millisecond

		result := make(chan error, 1)
		go func() { _, err := lookup.parent("ses_main"); result <- err }()
		select {
		case err := <-result:
			if !errors.Is(err, errOpencodeSessionLookup) {
				t.Fatalf("lookup = %v, want errOpencodeSessionLookup", err)
			}
			if got := opencodeLookupText(err); got != textOpencodeLookupFailed {
				t.Errorf("text = %q, want the failed-lookup text", got)
			}
		case <-time.After(time.Second):
			t.Fatal("the lookup stayed blocked for a second, want the 50 ms timeout to bound it")
		}
	})

	t.Run("answer too large", func(t *testing.T) {
		// The answer is a valid main-session record, so it parses and reports
		// the session as reachable when the body limit is not enforced.
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			pad := strings.Repeat("x", opencodeSessionBodyMaxBytes)
			_, _ = fmt.Fprintf(w, `{"data":{"id":"ses_main","pad":%q}}`, pad)
		}))
		defer srv.Close()
		lookup := newOpencodeTestLookup(t, srv.URL, parent)
		if _, err := lookup.parent("ses_main"); !errors.Is(err, errOpencodeSessionLookup) {
			t.Fatalf("parent = %v, want errOpencodeSessionLookup", err)
		}
	})

	t.Run("redirect", func(t *testing.T) {
		var mu sync.Mutex
		requests := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			requests++
			mu.Unlock()
			if r.URL.Path == "/elsewhere" {
				_, _ = fmt.Fprint(w, `{"data":{"id":"ses_main"}}`)
				return
			}
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
		}))
		defer srv.Close()
		lookup := newOpencodeTestLookup(t, srv.URL, parent)
		if _, err := lookup.parent("ses_main"); !errors.Is(err, errOpencodeSessionLookup) {
			t.Fatalf("parent = %v, want errOpencodeSessionLookup", err)
		}
		mu.Lock()
		got := requests
		mu.Unlock()
		if got != 1 {
			t.Errorf("the server saw %d requests, want exactly one: the redirect is not followed", got)
		}
	})
}

// TestOpencodeLookupText checks the text chosen for a lookup result.
func TestOpencodeLookupText(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"registers", nil, ""},
		{"lookup failed", errOpencodeSessionLookup, textOpencodeLookupFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := opencodeLookupText(tc.err); got != tc.want {
				t.Fatalf("opencodeLookupText(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}

// TestOpencodeLookupTextUnreportedRoot checks that every root lookup failure
// the background service did not answer with the session's root renders the
// text that says so, not the private-server text.
func TestOpencodeLookupTextUnreportedRoot(t *testing.T) {
	const want = textOpencodeLookupFailed
	cases := []struct {
		name string
		err  error
	}{
		{"request failed", fmt.Errorf("%w: the service answered 500", errOpencodeSessionLookup)},
		{"record missing", fmt.Errorf("%w: no file", errNoServiceRecord)},
		{"record not loopback", fmt.Errorf("%w: 10.1.2.3", errServiceNotLoopback)},
		{"chain refused", fmt.Errorf("%w: longer than %d steps", errOpencodeSessionChain, opencodeMaxAncestors)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := opencodeLookupText(tc.err); got != want {
				t.Fatalf("opencodeLookupText(%v) = %q, want %q", tc.err, got, want)
			}
		})
	}
}

// TestOpencodeLookupTextPrivateServer checks that a record naming another
// process as the service, which is how a private server shows, keeps the
// private-server text.
func TestOpencodeLookupTextPrivateServer(t *testing.T) {
	const want = textOpencodePrivateServer
	err := fmt.Errorf("%w: the record names pid 1, this process's parent is %d", errServiceNotParent, 4242)
	if got := opencodeLookupText(err); got != want {
		t.Fatalf("opencodeLookupText(%v) = %q, want %q", err, got, want)
	}
}

// TestOpencodeSessionID checks the session id derived from a stable identifier
// string.
func TestOpencodeSessionID(t *testing.T) {
	cases := []struct {
		stableID string
		want     string
	}{
		{"opencode:ses_a", "ses_a"},
		{"opencode:", ""},
		{"other:ses_a", "other:ses_a"},
	}
	for _, tc := range cases {
		if got := opencodeSessionID(tc.stableID); got != tc.want {
			t.Errorf("opencodeSessionID(%q) = %q, want %q", tc.stableID, got, tc.want)
		}
	}
}

// opencodeRootService answers GET /api/session/<id> from sessions, a session id
// to its parent id ("" for none), with 404 for an id it does not hold and Basic
// authentication with the test password. The returned function reports how many
// requests an id received.
func opencodeRootService(t *testing.T, sessions map[string]string) (*httptest.Server, func(string) int) {
	t.Helper()
	var mu sync.Mutex
	hits := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, password, ok := r.BasicAuth(); !ok || user != opencodeAuthUsername || password != opencodeTestPassword {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/session/")
		mu.Lock()
		hits[id]++
		mu.Unlock()
		parentID, ok := sessions[id]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if parentID == "" {
			_, _ = fmt.Fprintf(w, `{"data":{"id":%q}}`, id)
			return
		}
		_, _ = fmt.Fprintf(w, `{"data":{"id":%q,"parentID":%q}}`, id, parentID)
	}))
	t.Cleanup(srv.Close)
	return srv, func(id string) int {
		mu.Lock()
		defer mu.Unlock()
		return hits[id]
	}
}

// opencodeRootCallBackstop bounds a root call in a test, so a walk that lost
// both its cycle and step checks fails at this bound rather than at go test's
// timeout.
const opencodeRootCallBackstop = 5 * time.Second

// opencodeRootCall returns what lookup.root answers within
// opencodeRootCallBackstop and fails the test when it answers later.
func opencodeRootCall(t *testing.T, lookup *opencodeSessionLookup, sessionID string) (string, error) {
	t.Helper()
	type answer struct {
		root string
		err  error
	}
	done := make(chan answer, 1)
	go func() {
		root, err := lookup.root(sessionID)
		done <- answer{root, err}
	}()
	select {
	case got := <-done:
		return got.root, got.err
	case <-time.After(opencodeRootCallBackstop):
		t.Fatalf("root(%q) did not answer within %s; the walk neither refuses a cycle nor stops at the bound", sessionID, opencodeRootCallBackstop)
		return "", nil
	}
}

// TestOpencodeRootResolvesMainSession checks that a session the service reports
// without a parentID is its own root.
func TestOpencodeRootResolvesMainSession(t *testing.T) {
	srv, hits := opencodeRootService(t, map[string]string{"ses_main": ""})
	lookup := newOpencodeTestLookup(t, srv.URL, 4242)

	got, err := lookup.root("ses_main")
	if err != nil {
		t.Fatalf("root = %v, want no error", err)
	}
	if got != "ses_main" {
		t.Fatalf("root = %q, want ses_main", got)
	}
	if n := hits("ses_main"); n != 1 {
		t.Errorf("requests for the main session = %d, want 1", n)
	}
}

// TestOpencodeRootResolvesChild checks that a child resolves to its parent.
func TestOpencodeRootResolvesChild(t *testing.T) {
	srv, hits := opencodeRootService(t, map[string]string{
		"ses_main":  "",
		"ses_child": "ses_main",
	})
	lookup := newOpencodeTestLookup(t, srv.URL, 4242)

	got, err := lookup.root("ses_child")
	if err != nil {
		t.Fatalf("root = %v, want no error", err)
	}
	if got != "ses_main" {
		t.Fatalf("root = %q, want ses_main", got)
	}
	if n := hits("ses_child"); n != 1 {
		t.Errorf("requests for the child = %d, want 1", n)
	}
}

// TestOpencodeRootResolvesGrandchild checks that a grandchild resolves to the
// root through the two requests of its own chain, with the root's answer cached
// from an earlier lookup, and that a second call makes no request.
func TestOpencodeRootResolvesGrandchild(t *testing.T) {
	srv, hits := opencodeRootService(t, map[string]string{
		"ses_root":       "",
		"ses_child":      "ses_root",
		"ses_grandchild": "ses_child",
	})
	lookup := newOpencodeTestLookup(t, srv.URL, 4242)

	// Cache the root first, so the grandchild's chain needs only its own lookup
	// and its parent's.
	if got, err := lookup.root("ses_root"); err != nil || got != "ses_root" {
		t.Fatalf("root of ses_root = (%q, %v), want (ses_root, nil)", got, err)
	}
	grandchildBefore := hits("ses_grandchild")
	childBefore := hits("ses_child")
	rootBefore := hits("ses_root")

	got, err := lookup.root("ses_grandchild")
	if err != nil {
		t.Fatalf("root = %v, want no error", err)
	}
	if got != "ses_root" {
		t.Fatalf("root = %q, want ses_root", got)
	}
	if d := hits("ses_grandchild") - grandchildBefore; d != 1 {
		t.Errorf("requests for the grandchild = %d, want 1", d)
	}
	if d := hits("ses_child") - childBefore; d != 1 {
		t.Errorf("requests for the child = %d, want 1", d)
	}
	if d := hits("ses_root") - rootBefore; d != 0 {
		t.Errorf("requests for the cached root = %d, want 0", d)
	}

	// A second call for the grandchild is answered from the cache.
	before := hits("ses_grandchild")
	if _, err := lookup.root("ses_grandchild"); err != nil {
		t.Fatalf("second root = %v, want no error", err)
	}
	if d := hits("ses_grandchild") - before; d != 0 {
		t.Errorf("a second call sent %d requests for the grandchild, want 0", d)
	}
}

// TestOpencodeRootRetriesFailedAncestor checks that a failed ancestor lookup
// returns the error and is not cached, and that the next call asks only the
// failed ancestor again and succeeds.
func TestOpencodeRootRetriesFailedAncestor(t *testing.T) {
	var mu sync.Mutex
	hits := map[string]int{}
	answers := map[string]string{
		"ses_root":       "",
		"ses_child":      "ses_root",
		"ses_grandchild": "ses_child",
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, password, ok := r.BasicAuth(); !ok || user != opencodeAuthUsername || password != opencodeTestPassword {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/session/")
		mu.Lock()
		hits[id]++
		n := hits[id]
		mu.Unlock()
		if id == "ses_child" && n == 1 {
			http.Error(w, "temporary failure", http.StatusInternalServerError)
			return
		}
		parentID, ok := answers[id]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if parentID == "" {
			_, _ = fmt.Fprintf(w, `{"data":{"id":%q}}`, id)
			return
		}
		_, _ = fmt.Fprintf(w, `{"data":{"id":%q,"parentID":%q}}`, id, parentID)
	}))
	defer srv.Close()
	lookup := newOpencodeTestLookup(t, srv.URL, 4242)

	// Cache the root so the retry's only request is the failed ancestor's.
	if got, err := lookup.root("ses_root"); err != nil || got != "ses_root" {
		t.Fatalf("root of ses_root = (%q, %v), want (ses_root, nil)", got, err)
	}

	_, err := lookup.root("ses_grandchild")
	if !errors.Is(err, errOpencodeSessionLookup) {
		t.Fatalf("first root = %v, want errOpencodeSessionLookup", err)
	}
	if strings.Contains(err.Error(), opencodeTestPassword) {
		t.Errorf("error %q carries the password", err)
	}

	mu.Lock()
	childBefore := hits["ses_child"]
	grandchildBefore := hits["ses_grandchild"]
	mu.Unlock()

	got, err := lookup.root("ses_grandchild")
	if err != nil {
		t.Fatalf("second root = %v, want no error", err)
	}
	if got != "ses_root" {
		t.Fatalf("second root = %q, want ses_root", got)
	}
	mu.Lock()
	childDelta := hits["ses_child"] - childBefore
	grandchildDelta := hits["ses_grandchild"] - grandchildBefore
	rootTotal := hits["ses_root"]
	mu.Unlock()
	if childDelta != 1 {
		t.Errorf("the retry sent %d requests for the failed ancestor, want exactly 1", childDelta)
	}
	if grandchildDelta != 0 {
		t.Errorf("the retry sent %d requests for the grandchild, want 0", grandchildDelta)
	}
	if rootTotal != 1 {
		t.Errorf("requests for the cached root = %d, want 1", rootTotal)
	}
}

// TestOpencodeRootRefusesCycle checks that a parentID cycle ends at the step
// bound with the bound's error instead of being walked forever.
func TestOpencodeRootRefusesCycle(t *testing.T) {
	srv, hits := opencodeRootService(t, map[string]string{
		"ses_a": "ses_b",
		"ses_b": "ses_a",
	})
	lookup := newOpencodeTestLookup(t, srv.URL, 4242)

	_, err := opencodeRootCall(t, lookup, "ses_a")
	if !errors.Is(err, errOpencodeSessionChain) {
		t.Fatalf("root = %v, want errOpencodeSessionChain", err)
	}
	if want := fmt.Sprintf("longer than %d steps", opencodeMaxAncestors); !strings.Contains(err.Error(), want) {
		t.Errorf("error = %q, want the step bound's %q", err, want)
	}
	// The cache answers a repeated session without a request, so the two-session
	// cycle costs one request per session however many steps the bound allows.
	if total := hits("ses_a") + hits("ses_b"); total != 2 {
		t.Errorf("the cycle walk sent %d requests, want 2", total)
	}
}

// TestOpencodeRootChainLimit checks the step bound: a chain of 17 parents is
// refused, and one of 16 parents resolves to its root.
func TestOpencodeRootChainLimit(t *testing.T) {
	// chain returns sessions S0..Sn where Si's parent is S(i+1) and Sn is the
	// root.
	chain := func(n int) map[string]string {
		sessions := make(map[string]string, n+1)
		for i := 0; i < n; i++ {
			sessions[fmt.Sprintf("ses_%02d", i)] = fmt.Sprintf("ses_%02d", i+1)
		}
		sessions[fmt.Sprintf("ses_%02d", n)] = ""
		return sessions
	}

	t.Run("17 parents are refused", func(t *testing.T) {
		srv, hits := opencodeRootService(t, chain(opencodeMaxAncestors+1))
		lookup := newOpencodeTestLookup(t, srv.URL, 4242)

		if _, err := lookup.root("ses_00"); !errors.Is(err, errOpencodeSessionChain) {
			t.Fatalf("root = %v, want errOpencodeSessionChain", err)
		}
		total := 0
		for i := 0; i <= opencodeMaxAncestors; i++ {
			total += hits(fmt.Sprintf("ses_%02d", i))
		}
		if total > opencodeMaxAncestors+1 {
			t.Errorf("the walk sent %d requests, want at most %d", total, opencodeMaxAncestors+1)
		}
		rootID := fmt.Sprintf("ses_%02d", opencodeMaxAncestors+1)
		if n := hits(rootID); n != 0 {
			t.Errorf("the walk asked for the root %q %d times, want it stopped before", rootID, n)
		}
	})

	t.Run("16 parents resolve", func(t *testing.T) {
		srv, _ := opencodeRootService(t, chain(opencodeMaxAncestors))
		lookup := newOpencodeTestLookup(t, srv.URL, 4242)

		got, err := lookup.root("ses_00")
		if err != nil {
			t.Fatalf("root = %v, want no error", err)
		}
		if want := fmt.Sprintf("ses_%02d", opencodeMaxAncestors); got != want {
			t.Fatalf("root = %q, want %q", got, want)
		}
	})
}

// TestOpencodeRootRefusesInvalidParent checks that a parentID that
// validOpencodeSessionID refuses is rejected without a request for it.
func TestOpencodeRootRefusesInvalidParent(t *testing.T) {
	srv, hits := opencodeRootService(t, map[string]string{
		"ses_child": "ses_bad/parent",
	})
	lookup := newOpencodeTestLookup(t, srv.URL, 4242)

	if _, err := lookup.root("ses_child"); !errors.Is(err, errOpencodeSessionChain) {
		t.Fatalf("root = %v, want errOpencodeSessionChain", err)
	}
	if n := hits("ses_bad/parent"); n != 0 {
		t.Errorf("the walk asked for the invalid parent %d times, want 0", n)
	}
}

// TestOpencodeActingIdentity checks that a subagent's identity acts as its
// root's, keeping the name, and that a failed lookup refuses the call with the
// failed-lookup text.
func TestOpencodeActingIdentity(t *testing.T) {
	t.Run("root session", func(t *testing.T) {
		srv, _ := opencodeRootService(t, map[string]string{
			"ses_root":  "",
			"ses_child": "ses_root",
		})
		lookup := newOpencodeTestLookup(t, srv.URL, 4242)

		env := typeEnv{workDir: "/work/API Service"}
		status := localpb.AgentStatus_AGENT_STATUS_BUSY
		id := identity{
			name:            "api-service",
			stableID:        "opencode:ses_child",
			inboxSocketPath: "/run/peers/api-service.sock",
			status:          &status,
		}
		acted, err := lookup.actingIdentity(env, id)
		if err != nil {
			t.Fatalf("actingIdentity = %v, want no error", err)
		}
		want := id
		want.stableID = "opencode:ses_root"
		if acted != want {
			t.Errorf("acting identity = %+v, want the call's identity with only stableID replaced by %q, %+v", acted, want.stableID, want)
		}
	})

	t.Run("failed lookup", func(t *testing.T) {
		srv, _ := opencodeRootService(t, map[string]string{})
		lookup := newOpencodeTestLookup(t, srv.URL, 4242)

		env := typeEnv{workDir: "/work/API Service"}
		id := identity{name: "api-service", stableID: "opencode:ses_missing"}
		acted, err := lookup.actingIdentity(env, id)
		if !errors.Is(err, errOpencodeSessionLookup) {
			t.Fatalf("actingIdentity = (%+v, %v), want errOpencodeSessionLookup", acted, err)
		}
		if got := opencodeLookupText(err); got != textOpencodeLookupFailed {
			t.Errorf("text = %q, want the failed-lookup text", got)
		}
		if strings.Contains(err.Error(), opencodeTestPassword) {
			t.Errorf("error %q carries the password", err)
		}
	})
}
