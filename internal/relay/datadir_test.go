package relay

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestDataDirKey checks that relay.data_dir accepts an absolute path, is
// cleaned, and refuses empty, relative and tilde values naming the key and
// line.
func TestDataDirKey(t *testing.T) {
	cfg, err := LoadConfig(writeRelayConfig(t, `relay:
  address: relay.example.test:17444
  data_dir: /srv/peers-relay/./data
`))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	dir, set := cfg.DataDir()
	if !set || dir != "/srv/peers-relay/data" {
		t.Fatalf("DataDir() = %q, %v; want /srv/peers-relay/data, true", dir, set)
	}
	for _, value := range []string{`""`, `relative/path`, `"~/data"`} {
		path := writeRelayConfig(t, "relay:\n  address: relay.example.test:17444\n  data_dir: "+value+"\n")
		if _, err := LoadConfig(path); err == nil {
			t.Fatalf("data_dir %s was accepted", value)
		} else if text := err.Error(); !strings.Contains(text, "relay.data_dir") || !strings.Contains(text, "line 3") || !strings.Contains(text, "must be an absolute path") {
			t.Fatalf("data_dir %s refusal = %q, want the key, the line and the reason", value, err)
		}
	}
}

// TestDataDirInFile checks the reader used by the purge and the status
// command: a missing file sets nothing, unset leaves it unset, set returns the
// directory, and an unreadable or invalid file is an error.
func TestDataDirInFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	if dir, set, err := DataDirInFile(missing); err != nil || set || dir != "" {
		t.Fatalf("DataDirInFile(missing) = %q, %v, %v; want \"\", false, nil", dir, set, err)
	}
	unset := writeRelayConfig(t, "relay:\n  address: relay.example.test:17444\n")
	if dir, set, err := DataDirInFile(unset); err != nil || set || dir != "" {
		t.Fatalf("DataDirInFile(unset) = %q, %v, %v", dir, set, err)
	}
	set := writeRelayConfig(t, "relay:\n  data_dir: /srv/relay-data\n")
	if dir, got, err := DataDirInFile(set); err != nil || !got || dir != "/srv/relay-data" {
		t.Fatalf("DataDirInFile(set) = %q, %v, %v", dir, got, err)
	}
	invalid := writeRelayConfig(t, "relay:\n  data_dir: relative\n")
	if _, _, err := DataDirInFile(invalid); err == nil {
		t.Fatal("DataDirInFile(invalid) = nil error")
	}
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode-0000 file; the unreadable case needs an ordinary account")
	}
	unreadable := filepath.Join(t.TempDir(), "unreadable.yaml")
	if err := os.WriteFile(unreadable, []byte("relay:\n  data_dir: /x\n"), 0o000); err != nil {
		t.Fatal(err)
	}
	if _, _, err := DataDirInFile(unreadable); err == nil {
		t.Fatal("DataDirInFile(unreadable) = nil error")
	}
}
