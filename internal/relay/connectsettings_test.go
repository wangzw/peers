package relay

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestReadConnectSettings(t *testing.T) {
	t.Run("address with tls unset", func(t *testing.T) {
		settings, err := ReadConnectSettings(writeRelayConfig(t, "relay:\n  address: relay.example.test:17444\n"))
		if err != nil {
			t.Fatalf("ReadConnectSettings: %v", err)
		}
		want := ConnectSettings{Address: "relay.example.test:17444", SelfSigned: true}
		if settings != want {
			t.Errorf("settings = %+v, want %+v", settings, want)
		}
	})

	t.Run("address without a port", func(t *testing.T) {
		settings, err := ReadConnectSettings(writeRelayConfig(t, "relay:\n  address: relay.example.test\n"))
		if err != nil {
			t.Fatalf("ReadConnectSettings: %v", err)
		}
		want := ConnectSettings{Address: "relay.example.test:443", SelfSigned: true}
		if settings != want {
			t.Errorf("settings = %+v, want %+v", settings, want)
		}
	})

	t.Run("tls self_signed", func(t *testing.T) {
		settings, err := ReadConnectSettings(writeRelayConfig(t,
			"relay:\n  address: relay.example.test:17444\n  tls: self_signed\n"))
		if err != nil {
			t.Fatalf("ReadConnectSettings: %v", err)
		}
		want := ConnectSettings{Address: "relay.example.test:17444", SelfSigned: true}
		if settings != want {
			t.Errorf("settings = %+v, want %+v", settings, want)
		}
	})

	t.Run("tls off", func(t *testing.T) {
		settings, err := ReadConnectSettings(writeRelayConfig(t,
			"relay:\n  address: relay.example.test:17444\n  tls: off\n"))
		if err != nil {
			t.Fatalf("ReadConnectSettings: %v", err)
		}
		want := ConnectSettings{Address: "relay.example.test:17444", SelfSigned: false}
		if settings != want {
			t.Errorf("settings = %+v, want %+v", settings, want)
		}
	})

	t.Run("no relay.address", func(t *testing.T) {
		settings, err := ReadConnectSettings(writeRelayConfig(t, "limits:\n  registrations: 64\n"))
		if err != nil {
			t.Fatalf("ReadConnectSettings: %v", err)
		}
		want := ConnectSettings{SelfSigned: true}
		if settings != want {
			t.Errorf("settings = %+v, want %+v", settings, want)
		}
	})

	t.Run("empty file", func(t *testing.T) {
		settings, err := ReadConnectSettings(writeRelayConfig(t, ""))
		if err != nil {
			t.Fatalf("ReadConnectSettings: %v", err)
		}
		want := ConnectSettings{SelfSigned: true}
		if settings != want {
			t.Errorf("settings = %+v, want %+v", settings, want)
		}
	})

	t.Run("another key invalid", func(t *testing.T) {
		content := "relay:\n  address: relay.example.test:17444\n  max_connections: 0\n  bogus: 1\nbogus_section:\n  x: 1\n"
		settings, err := ReadConnectSettings(writeRelayConfig(t, content))
		if err != nil {
			t.Fatalf("ReadConnectSettings: %v", err)
		}
		want := ConnectSettings{Address: "relay.example.test:17444", SelfSigned: true}
		if settings != want {
			t.Errorf("settings = %+v, want %+v", settings, want)
		}
	})

	t.Run("missing file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "absent.yaml")
		_, err := ReadConnectSettings(path)
		if err == nil {
			t.Fatal("ReadConnectSettings succeeded, want a missing-file error")
		}
		if err.Error() != "no such file or directory" {
			t.Errorf("error = %v, want the missing-file cause", err)
		}
		if strings.Contains(err.Error(), path) {
			t.Errorf("error text %q names the path", err)
		}
	})

	t.Run("directory as the path", func(t *testing.T) {
		path := t.TempDir()
		_, err := ReadConnectSettings(path)
		if err == nil {
			t.Fatal("ReadConnectSettings succeeded, want a read error")
		}
		if strings.Contains(err.Error(), path) {
			t.Errorf("error text %q names the path", err)
		}
	})

	t.Run("parse error", func(t *testing.T) {
		_, err := ReadConnectSettings(writeRelayConfig(t, "relay: [\n"))
		if err == nil || !strings.HasPrefix(err.Error(), "parse error: ") {
			t.Fatalf("ReadConnectSettings error = %v, want a parse error", err)
		}
	})

	t.Run("invalid relay.address", func(t *testing.T) {
		_, err := ReadConnectSettings(writeRelayConfig(t, "relay:\n  address: bad host\n"))
		if err == nil || !strings.HasPrefix(err.Error(), "relay.address at line 2: ") {
			t.Fatalf("ReadConnectSettings error = %v, want relay.address at line 2", err)
		}
	})

	t.Run("invalid relay.tls", func(t *testing.T) {
		_, err := ReadConnectSettings(writeRelayConfig(t, "relay:\n  tls: tls\n"))
		want := "relay.tls at line 2: must be self_signed or off"
		if err == nil || err.Error() != want {
			t.Fatalf("ReadConnectSettings error = %v, want %q", err, want)
		}
	})

	t.Run("file too large", func(t *testing.T) {
		_, err := ReadConnectSettings(writeRelayConfig(t, strings.Repeat("a", maxRelayConfigFileBytes+1)))
		want := "the file is larger than 1 MiB"
		if err == nil || err.Error() != want {
			t.Fatalf("ReadConnectSettings error = %v, want %q", err, want)
		}
	})
}
