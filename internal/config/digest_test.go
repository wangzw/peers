package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

// digestOf returns the digest ConfigDigest reports for data.
func digestOf(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// TestConfigDigestBeforeLoadAndAfterClose checks that the digest is empty in the
// unloaded state and after Close.
func TestConfigDigestBeforeLoadAndAfterClose(t *testing.T) {
	installCoreForTest(t, nil)
	if got := ConfigDigest(); got != "" {
		t.Fatalf("ConfigDigest() before Load = %q, want empty", got)
	}

	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)
	if got := ConfigDigest(); got != digestOf(readConfigBytes(t, path)) {
		t.Fatalf("ConfigDigest() after Load = %q, want the file's digest", got)
	}

	Close()
	if got := ConfigDigest(); got != "" {
		t.Fatalf("ConfigDigest() after Close = %q, want empty", got)
	}
}

// TestConfigDigestAfterLoad checks that Load reports the digest of the bytes it
// read, and the empty input's digest when the file is missing.
func TestConfigDigestAfterLoad(t *testing.T) {
	t.Run("file present", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		want := digestOf(readConfigBytes(t, path))
		got := ConfigDigest()
		if got != want {
			t.Fatalf("ConfigDigest() = %q, want %q", got, want)
		}
		if !strings.HasPrefix(got, "sha256:") || len(got) != len("sha256:")+64 {
			t.Fatalf("ConfigDigest() = %q, not sha256: and 64 hex digits", got)
		}
	})

	t.Run("file missing", func(t *testing.T) {
		c, path := newRelayLoadCore(t, relaySetBody)
		if err := os.Remove(path); err != nil {
			t.Fatalf("remove config file: %v", err)
		}
		if err := c.load(ModeUser, ""); err != nil {
			t.Fatalf("load with a missing file: %v", err)
		}
		installCoreForTest(t, c)
		want := digestOf(nil)
		if got := ConfigDigest(); got != want {
			t.Fatalf("ConfigDigest() = %q, want the empty input's digest %q", got, want)
		}
	})
}

// TestConfigDigestAfterSet checks that a successful Set reports the digest of
// the bytes it wrote.
func TestConfigDigestAfterSet(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)

	if _, err := Set(Actor{}, "broker.alias", stringValue("other")); err != nil {
		t.Fatalf("Set(broker.alias): %v", err)
	}
	ncDrain(t, c)

	want := digestOf(readConfigBytes(t, path))
	if got := ConfigDigest(); got != want {
		t.Fatalf("ConfigDigest() after Set = %q, want the written bytes' digest %q", got, want)
	}
}

// TestConfigDigestAfterValidReload checks that a reload whose relays section is
// adopted reports the digest of the bytes it read.
func TestConfigDigestAfterValidReload(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)

	next := strings.Replace(relaySetBody, "extra:\n", "  office:\n    address: office.example.net:17447\n    api_key: "+relayTestSecret+"\n    register: false\nextra:\n", 1)
	ncWriteConfig(t, path, next)
	c.rescanOnce()
	ncDrain(t, c)

	want := digestOf(readConfigBytes(t, path))
	if got := ConfigDigest(); got != want {
		t.Fatalf("ConfigDigest() after reload = %q, want %q", got, want)
	}
}

// TestConfigDigestKeptAfterEmptyFile checks that an empty file seen by a reload,
// the truncation window of an in-place rewrite, keeps the adopted digest.
func TestConfigDigestKeptAfterEmptyFile(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)
	before := ConfigDigest()

	ncWriteConfig(t, path, "")
	c.rescanOnce()
	ncDrain(t, c)

	if got := ConfigDigest(); got != before {
		t.Fatalf("ConfigDigest() after an empty file = %q, want the previous %q", got, before)
	}
}

// TestConfigDigestKeptWhenReloadNotAdopted checks that an invalid relays
// section, an unparsable file and a failed write leave the digest as it was.
func TestConfigDigestKeptWhenReloadNotAdopted(t *testing.T) {
	t.Run("invalid relays section", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		before := ConfigDigest()

		ncWriteConfig(t, path, strings.Replace(relaySetBody, "api_key: "+relayTestSecret, "api_key: not-a-key", 1))
		c.rescanOnce()
		ncDrain(t, c)

		if got := ConfigDigest(); got != before {
			t.Fatalf("ConfigDigest() after an invalid relays section = %q, want the previous %q", got, before)
		}
	})

	t.Run("unparsable file", func(t *testing.T) {
		c, path := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		before := ConfigDigest()

		ncWriteConfig(t, path, "relays: [unterminated\n")
		c.rescanOnce()
		ncDrain(t, c)

		if got := ConfigDigest(); got != before {
			t.Fatalf("ConfigDigest() after an unparsable file = %q, want the previous %q", got, before)
		}
	})

	t.Run("failed write", func(t *testing.T) {
		c, _ := newRelayCore(t, relaySetBody)
		installCoreForTest(t, c)
		before := ConfigDigest()

		c.writeFile = func(string, []byte, Mode) error { return errors.New("write failed") }
		if _, err := Set(Actor{}, "broker.alias", stringValue("other")); err == nil {
			t.Fatal("Set succeeded with a failing write")
		}
		ncDrain(t, c)

		if got := ConfigDigest(); got != before {
			t.Fatalf("ConfigDigest() after a failed write = %q, want the previous %q", got, before)
		}
	})
}

// TestConfigDigestVisibleAfterRelaySubscriber checks that a new digest is not
// visible while a relay subscriber of the same adoption is still running.
func TestConfigDigestVisibleAfterRelaySubscriber(t *testing.T) {
	c, path := newRelayCore(t, relaySetBody)
	installCoreForTest(t, c)
	before := ConfigDigest()

	started := make(chan struct{})
	release := make(chan struct{})
	SubscribeRelays(func(old, new []RelayEntry) {
		close(started)
		<-release
	})

	next := strings.Replace(relaySetBody, "address: Relay.Example.Net.:17444 # the relay host\n", "address: Relay.Example.Net.:17444 # the relay host\n    register: false\n", 1)
	ncWriteConfig(t, path, next)
	c.rescanOnce()

	select {
	case <-started:
	case <-time.After(eventTimeout):
		t.Fatal("the relay subscriber did not run")
	}
	if got := ConfigDigest(); got != before {
		t.Errorf("ConfigDigest() while the relay subscriber runs = %q, want the previous %q", got, before)
	}
	close(release)
	ncDrain(t, c)

	if got, want := ConfigDigest(), digestOf(readConfigBytes(t, path)); got != want {
		t.Fatalf("ConfigDigest() after the relay subscriber returns = %q, want %q", got, want)
	}
}
