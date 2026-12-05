package relayaddr

import "testing"

// FuzzCanonical checks that Canonical never panics on any input.
func FuzzCanonical(f *testing.F) {
	for _, seed := range []string{
		"relay.example.net:17444",
		"RELAY.Example.NET.:0017444",
		"[2001:db8::1]:443",
		"[::ffff:192.0.2.1]:80",
		"",
		":80",
		"bad host:80",
		"[fe80::1%eth0]:80",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, hostport string) {
		_, _ = Canonical(hostport)
	})
}

// FuzzParse checks that Parse and Matches never panic on any input.
func FuzzParse(f *testing.F) {
	for _, seed := range []string{
		"relay://relay.example.net:17444/" + sampleID,
		"RELAY://Relay.Example.NET.:017444/" + sampleID,
		"relay://[2001:db8::1]:443/" + sampleID,
		"",
		Scheme,
		"relay://relay.example.net:17444",
		"relay://relay.example.net:17444/" + sampleID + "/x",
	} {
		f.Add(seed)
	}
	fp := testFingerprint()
	f.Fuzz(func(t *testing.T, address string) {
		_, _, _ = Parse(address)
		_ = Matches(address, fp)
	})
}
