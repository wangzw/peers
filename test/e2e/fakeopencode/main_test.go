//go:build e2e

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestSessionAnswerTakesScriptedDelay checks that a GET answer entry's delay_ms
// applies to the session route's own 200 answer, as it does to the synthetic
// route's.
func TestSessionAnswerTakesScriptedDelay(t *testing.T) {
	scriptPath := filepath.Join(t.TempDir(), "script.json")
	data, err := json.Marshal(script{Answers: []answer{{Method: http.MethodGet, DelayMS: 300}}})
	if err != nil {
		t.Fatalf("encoding the script: %v", err)
	}
	if err := os.WriteFile(scriptPath, data, 0o600); err != nil {
		t.Fatalf("writing the script: %v", err)
	}
	t.Setenv(scriptEnv, scriptPath)

	f := &fake{
		scriptPath: scriptPath,
		password:   "test-password",
		sessions:   map[string]string{"ses_child": "ses_root", "ses_root": ""},
		items:      make(map[string]map[string]item),
		owner:      make(map[string]string),
	}
	srv := httptest.NewServer(f)
	defer srv.Close()

	req, err := http.NewRequest(http.MethodGet, srv.URL+syntheticPathPre+"ses_child", nil)
	if err != nil {
		t.Fatalf("building the request: %v", err)
	}
	req.SetBasicAuth(basicUser, "test-password")
	start := time.Now()
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET the session: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	elapsed := time.Since(start)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var body struct {
		Data struct {
			ID       string `json:"id"`
			ParentID string `json:"parentID"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decoding the answer: %v", err)
	}
	if body.Data.ID != "ses_child" || body.Data.ParentID != "ses_root" {
		t.Fatalf("answer = %+v, want ses_child with parent ses_root", body.Data)
	}
	if elapsed < 250*time.Millisecond {
		t.Fatalf("the session answer took %s, want the scripted 300ms delay", elapsed)
	}
}
