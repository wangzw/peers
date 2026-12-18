package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
)

var (
	addressLocalBytes = bytes.Repeat([]byte{0xcd}, 32)
	addressPeerBBytes = bytes.Repeat([]byte{0xab}, 32)
	addressPeerCBytes = bytes.Repeat([]byte{0xef}, 32)
)

func addressFP(b []byte) [32]byte {
	var fp [32]byte
	copy(fp[:], b)
	return fp
}

func addressHex(fp [32]byte) string {
	return hex.EncodeToString(fp[:])
}

type addressStub struct {
	localCalls   int
	localResult  termcmd.AddressBroker
	localErr     error
	pairedCalls  int
	pairedResult []termcmd.AddressBroker
	pairedErr    error
}

func (s *addressStub) deps() deps {
	return deps{
		localAddressBroker: func(context.Context) (termcmd.AddressBroker, error) {
			s.localCalls++
			return s.localResult, s.localErr
		},
		pairedAddressBrokers: func(context.Context) ([]termcmd.AddressBroker, error) {
			s.pairedCalls++
			return s.pairedResult, s.pairedErr
		},
	}
}

func newAddressTestApp(s *addressStub) (*app, *bytes.Buffer, *bytes.Buffer) {
	stdout := new(bytes.Buffer)
	stderr := new(bytes.Buffer)
	return &app{stdout: stdout, stderr: stderr, deps: s.deps()}, stdout, stderr
}

func runAddressCLI(a *app, args ...string) int {
	return a.runClient(context.Background(), append([]string{"address"}, args...))
}

func localAddressBroker() termcmd.AddressBroker {
	return termcmd.AddressBroker{Alias: "hostA", Fingerprint: addressFP(addressLocalBytes)}
}

func pairedAddressBrokers() []termcmd.AddressBroker {
	return []termcmd.AddressBroker{
		{Alias: "hostB", Fingerprint: addressFP(addressPeerBBytes)},
		{Alias: "hostC", Fingerprint: addressFP(addressPeerCBytes)},
	}
}

// TestAddressTextForLocalBroker checks the field printed for this Broker and
// that a name that normalization changes prints the normalized name.
func TestAddressTextForLocalBroker(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"api-worker"}, "api-worker@hostA#cdcdcdcdcdcd\n"},
		{[]string{"APIWorker"}, "apiworker@hostA#cdcdcdcdcdcd\n"},
		{[]string{"API Worker"}, "api-worker@hostA#cdcdcdcdcdcd\n"},
		{[]string{"api   worker"}, "api---worker@hostA#cdcdcdcdcdcd\n"},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			stub := &addressStub{localResult: localAddressBroker()}
			a, stdout, stderr := newAddressTestApp(stub)

			if got := runAddressCLI(a, tc.args...); got != exitOK {
				t.Fatalf("address %v = %d, want %d (stderr %q)", tc.args, got, exitOK, stderr.String())
			}
			if stdout.String() != tc.want {
				t.Errorf("stdout = %q, want %q", stdout.String(), tc.want)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
			if stub.localCalls != 1 || stub.pairedCalls != 0 {
				t.Errorf("seams called local %d, paired %d times; want 1 and 0", stub.localCalls, stub.pairedCalls)
			}
		})
	}
}

// TestAddressJSONForLocalBroker checks the exact local document and the members
// and types it carries.
func TestAddressJSONForLocalBroker(t *testing.T) {
	stub := &addressStub{localResult: localAddressBroker()}
	a, stdout, stderr := newAddressTestApp(stub)

	if got := runAddressCLI(a, "api-worker", "--json"); got != exitOK {
		t.Fatalf("address --json = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	want := `{"format":1,"name":"api-worker","sender_field":"api-worker@hostA#cdcdcdcdcdcd",` +
		`"broker":{"alias":"hostA","fingerprint":"` + strings.Repeat("cd", 32) + `","local":true}}` + "\n"
	if stdout.String() != want {
		t.Errorf("stdout = %q, want %q", stdout.String(), want)
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}
	assertAddressDocument(t, stdout.Bytes(), 1, "api-worker", "api-worker@hostA#cdcdcdcdcdcd",
		"hostA", strings.Repeat("cd", 32), true)
	if stub.localCalls != 1 || stub.pairedCalls != 0 {
		t.Errorf("seams called local %d, paired %d times; want 1 and 0", stub.localCalls, stub.pairedCalls)
	}
}

func assertAddressDocument(t *testing.T, data []byte, wantFormat int, wantName, wantField, wantAlias, wantFP string, wantLocal bool) {
	t.Helper()

	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("unmarshal %q: %v", data, err)
	}
	if len(doc) != 4 {
		t.Fatalf("document members = %v, want format, name, sender_field and broker", doc)
	}
	format, ok := doc["format"].(float64)
	if !ok || int(format) != wantFormat {
		t.Errorf("format = %v (%T), want the number %d", doc["format"], doc["format"], wantFormat)
	}
	name, ok := doc["name"].(string)
	if !ok || name != wantName {
		t.Errorf("name = %v (%T), want string %q", doc["name"], doc["name"], wantName)
	}
	field, ok := doc["sender_field"].(string)
	if !ok || field != wantField {
		t.Errorf("sender_field = %v (%T), want string %q", doc["sender_field"], doc["sender_field"], wantField)
	}
	broker, ok := doc["broker"].(map[string]any)
	if !ok {
		t.Fatalf("broker = %v (%T), want an object", doc["broker"], doc["broker"])
	}
	if len(broker) != 3 {
		t.Fatalf("broker members = %v, want alias, fingerprint and local", broker)
	}
	alias, ok := broker["alias"].(string)
	if !ok || alias != wantAlias {
		t.Errorf("broker.alias = %v (%T), want string %q", broker["alias"], broker["alias"], wantAlias)
	}
	fp, ok := broker["fingerprint"].(string)
	if !ok || fp != wantFP {
		t.Errorf("broker.fingerprint = %v (%T), want string %q", broker["fingerprint"], broker["fingerprint"], wantFP)
	}
	local, ok := broker["local"].(bool)
	if !ok || local != wantLocal {
		t.Errorf("broker.local = %v (%T), want bool %v", broker["local"], broker["local"], wantLocal)
	}
}

// TestAddressJSONNameIsNormalized checks that the document's name is the
// normalized name for names that normalization changes.
func TestAddressJSONNameIsNormalized(t *testing.T) {
	cases := []struct {
		name       string
		wantNormal string
	}{
		{"APIWorker", "apiworker"},
		{"API Worker", "api-worker"},
		{"  API Worker  ", "api-worker"},
		{"api   worker", "api---worker"},
		{"API\x00Worker", "apiworker"},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%q", tc.name), func(t *testing.T) {
			stub := &addressStub{localResult: localAddressBroker()}
			a, stdout, stderr := newAddressTestApp(stub)

			if got := runAddressCLI(a, tc.name, "--json"); got != exitOK {
				t.Fatalf("address %q --json = %d, want %d (stderr %q)", tc.name, got, exitOK, stderr.String())
			}
			wantField := tc.wantNormal + "@hostA#cdcdcdcdcdcd"
			assertAddressDocument(t, stdout.Bytes(), 1, tc.wantNormal, wantField,
				"hostA", strings.Repeat("cd", 32), true)
		})
	}
}

// TestAddressPairedBrokerMatches checks the field printed for a paired Broker
// matched by alias, by fingerprint prefix in either case, by a full
// fingerprint and by a value that is both an alias and a prefix.
func TestAddressPairedBrokerMatches(t *testing.T) {
	bothAliasFP := addressFP(bytes.Repeat([]byte{0x77}, 32))
	hexPrefixFP := addressFP([]byte{0xab, 0xcd, 0xef, 0x01})
	sameBothFP := addressFP([]byte{0x12, 0x34, 0x56, 0x78})
	peers := []termcmd.AddressBroker{
		{Alias: "hostB", Fingerprint: addressFP(addressPeerBBytes)},
		{Alias: "hostC", Fingerprint: addressFP(addressPeerCBytes)},
		{Alias: "12345678", Fingerprint: sameBothFP},
		{Alias: "abcdef01", Fingerprint: bothAliasFP},
		{Alias: "other", Fingerprint: hexPrefixFP},
	}
	upperFullB := strings.ToUpper(strings.Repeat("ab", 32))
	cases := []struct {
		name string
		ref  string
		want string
	}{
		{"by alias", "hostB", "bob@hostB#abababababab\n"},
		{"by prefix in lower case", "abababab", "bob@hostB#abababababab\n"},
		{"by prefix in upper case", "ABABABAB", "bob@hostB#abababababab\n"},
		{"by full fingerprint in upper case", upperFullB, "bob@hostB#abababababab\n"},
		{"by another alias", "hostC", "bob@hostC#efefefefefef\n"},
		{"by a value that is both, matching one peer", "12345678", "bob@12345678#123456780000\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &addressStub{pairedResult: peers}
			a, stdout, stderr := newAddressTestApp(stub)

			if got := runAddressCLI(a, "bob", "--broker", tc.ref); got != exitOK {
				t.Fatalf("address --broker %q = %d, want %d (stderr %q)", tc.ref, got, exitOK, stderr.String())
			}
			if stdout.String() != tc.want {
				t.Errorf("stdout = %q, want %q", stdout.String(), tc.want)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
			if stub.pairedCalls != 1 || stub.localCalls != 0 {
				t.Errorf("seams called local %d, paired %d times; want 0 and 1", stub.localCalls, stub.pairedCalls)
			}
		})
	}

	t.Run("by a value that is both, matching several", func(t *testing.T) {
		stub := &addressStub{pairedResult: peers}
		a, stdout, stderr := newAddressTestApp(stub)

		if got := runAddressCLI(a, "bob", "--broker", "abcdef01"); got != exitUsage {
			t.Fatalf("address --broker abcdef01 = %d, want %d", got, exitUsage)
		}
		if stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", stdout.String())
		}
		want := "peers address: " + fmt.Sprintf("%q names several paired Brokers: %s, %s",
			"abcdef01",
			"abcdef01 ("+addressHex(bothAliasFP)+")",
			"other ("+addressHex(hexPrefixFP)+")") +
			"\nRun 'peers address --help' for usage.\n"
		if stderr.String() != want {
			t.Errorf("stderr = %q, want %q", stderr.String(), want)
		}
	})
}

// TestAddressJSONForPairedBroker checks the document of a paired Broker match
// in both the separate and the equals flag form.
func TestAddressJSONForPairedBroker(t *testing.T) {
	for _, args := range [][]string{
		{"bob", "--broker", "hostB", "--json"},
		{"bob", "--json", "--broker=hostB"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			stub := &addressStub{pairedResult: pairedAddressBrokers()}
			a, stdout, stderr := newAddressTestApp(stub)

			if got := runAddressCLI(a, args...); got != exitOK {
				t.Fatalf("address %v = %d, want %d (stderr %q)", args, got, exitOK, stderr.String())
			}
			want := `{"format":1,"name":"bob","sender_field":"bob@hostB#abababababab",` +
				`"broker":{"alias":"hostB","fingerprint":"` + strings.Repeat("ab", 32) + `","local":false}}` + "\n"
			if stdout.String() != want {
				t.Errorf("stdout = %q, want %q", stdout.String(), want)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
			assertAddressDocument(t, stdout.Bytes(), 1, "bob", "bob@hostB#abababababab",
				"hostB", strings.Repeat("ab", 32), false)
			if stub.pairedCalls != 1 || stub.localCalls != 0 {
				t.Errorf("seams called local %d, paired %d times; want 0 and 1", stub.localCalls, stub.pairedCalls)
			}
		})
	}
}

// TestAddressRefusesUnmatchedPairedBroker checks that a --broker reference
// naming no paired Broker, this Broker's own alias included, exits 2 without
// writing a field and never reads this Broker.
func TestAddressRefusesUnmatchedPairedBroker(t *testing.T) {
	for _, ref := range []string{"nope", "hostA"} {
		t.Run(ref, func(t *testing.T) {
			stub := &addressStub{localResult: localAddressBroker(), pairedResult: pairedAddressBrokers()}
			a, stdout, stderr := newAddressTestApp(stub)

			if got := runAddressCLI(a, "api-worker", "--broker", ref); got != exitUsage {
				t.Fatalf("address --broker %s = %d, want %d", ref, got, exitUsage)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			want := "peers address: no paired Broker has the alias or fingerprint \"" + ref +
				"\"; peers broker list shows the paired Brokers\nRun 'peers address --help' for usage.\n"
			if stderr.String() != want {
				t.Errorf("stderr = %q, want %q", stderr.String(), want)
			}
			if stub.localCalls != 0 || stub.pairedCalls != 1 {
				t.Errorf("seams called local %d, paired %d times; want 0 and 1", stub.localCalls, stub.pairedCalls)
			}
		})
	}

	t.Run("with --json", func(t *testing.T) {
		stub := &addressStub{pairedResult: pairedAddressBrokers()}
		a, stdout, stderr := newAddressTestApp(stub)

		if got := runAddressCLI(a, "api-worker", "--broker", "nope", "--json"); got != exitUsage {
			t.Fatalf("address --broker nope --json = %d, want %d", got, exitUsage)
		}
		if stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", stdout.String())
		}
		want := "peers address: no paired Broker has the alias or fingerprint \"nope\"; peers broker list shows the paired Brokers\nRun 'peers address --help' for usage.\n"
		if stderr.String() != want {
			t.Errorf("stderr = %q, want %q", stderr.String(), want)
		}
	})
}

// TestAddressRefusesSeveralPairedBrokers checks that a --broker reference
// naming several peers exits 2 and lists each match sorted by fingerprint.
func TestAddressRefusesSeveralPairedBrokers(t *testing.T) {
	fpOne := addressFP(bytes.Repeat([]byte{0x01}, 32))
	fpTwo := addressFP(bytes.Repeat([]byte{0x02}, 32))
	peers := []termcmd.AddressBroker{
		{Alias: "dup", Fingerprint: fpTwo},
		{Alias: "dup", Fingerprint: fpOne},
	}
	stub := &addressStub{pairedResult: peers}
	a, stdout, stderr := newAddressTestApp(stub)

	if got := runAddressCLI(a, "bob", "--broker", "dup"); got != exitUsage {
		t.Fatalf("address --broker dup = %d, want %d", got, exitUsage)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
	want := "peers address: \"dup\" names several paired Brokers: dup (" + addressHex(fpOne) +
		"), dup (" + addressHex(fpTwo) + ")\nRun 'peers address --help' for usage.\n"
	if stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
	if stub.localCalls != 0 || stub.pairedCalls != 1 {
		t.Errorf("seams called local %d, paired %d times; want 0 and 1", stub.localCalls, stub.pairedCalls)
	}
}

// TestAddressRefusesInvalidBrokerRef checks that a --broker value
// ParseBrokerRef refuses is a usage error before any Broker seam is called.
func TestAddressRefusesInvalidBrokerRef(t *testing.T) {
	values := []string{"bad alias", "host!", "", strings.Repeat("g", 64)}
	for _, value := range values {
		t.Run(fmt.Sprintf("%q", value), func(t *testing.T) {
			stub := &addressStub{localResult: localAddressBroker(), pairedResult: pairedAddressBrokers()}
			a, stdout, stderr := newAddressTestApp(stub)

			if got := runAddressCLI(a, "api-worker", "--broker", value); got != exitUsage {
				t.Fatalf("address --broker %q = %d, want %d", value, got, exitUsage)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			want := fmt.Sprintf("peers address: invalid --broker %q: want an alias or a fingerprint prefix of 8 to 64 hex digits\nRun 'peers address --help' for usage.\n", value)
			if stderr.String() != want {
				t.Errorf("stderr = %q, want %q", stderr.String(), want)
			}
			if stub.localCalls != 0 || stub.pairedCalls != 0 {
				t.Errorf("seams called local %d, paired %d times; want none", stub.localCalls, stub.pairedCalls)
			}
		})
	}

	t.Run("empty equals form", func(t *testing.T) {
		stub := &addressStub{localResult: localAddressBroker()}
		a, stdout, stderr := newAddressTestApp(stub)

		if got := runAddressCLI(a, "api-worker", "--broker="); got != exitUsage {
			t.Fatalf("address --broker= = %d, want %d", got, exitUsage)
		}
		if stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", stdout.String())
		}
		want := "peers address: invalid --broker \"\": want an alias or a fingerprint prefix of 8 to 64 hex digits\nRun 'peers address --help' for usage.\n"
		if stderr.String() != want {
			t.Errorf("stderr = %q, want %q", stderr.String(), want)
		}
		if stub.localCalls != 0 || stub.pairedCalls != 0 {
			t.Errorf("seams called local %d, paired %d times; want none", stub.localCalls, stub.pairedCalls)
		}
	})
}

// TestAddressRefusesNameReasons checks that each name refusal exits 2, writes
// nothing to standard output and names its reason, after the Broker is read.
func TestAddressRefusesNameReasons(t *testing.T) {
	longName := strings.Repeat("x", 50)
	cases := []struct {
		name   string
		reason string
	}{
		{"api@worker", `name "api@worker" is not usable: the name contains "@"`},
		{"api*worker", `name "api*worker" is not usable: the name contains "*"`},
		{"", `name "" is not usable: the name is empty`},
		{`a"b`, `name "a\"b" changes when cleaned for sending; use a name cleaning leaves unchanged`},
		{longName, fmt.Sprintf("sender field for name %q is too long: it must fit within 64 code points and 200 bytes", longName)},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%q", tc.name), func(t *testing.T) {
			stub := &addressStub{localResult: localAddressBroker()}
			a, stdout, stderr := newAddressTestApp(stub)

			if got := runAddressCLI(a, tc.name); got != exitUsage {
				t.Fatalf("address %q = %d, want %d", tc.name, got, exitUsage)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			want := "peers address: " + tc.reason + "\nRun 'peers address --help' for usage.\n"
			if stderr.String() != want {
				t.Errorf("stderr = %q, want %q", stderr.String(), want)
			}
			if stub.localCalls != 1 || stub.pairedCalls != 0 {
				t.Errorf("seams called local %d, paired %d times; want 1 and 0", stub.localCalls, stub.pairedCalls)
			}
		})
	}

	t.Run("with --broker and --json", func(t *testing.T) {
		stub := &addressStub{pairedResult: pairedAddressBrokers()}
		a, stdout, stderr := newAddressTestApp(stub)

		if got := runAddressCLI(a, "api@worker", "--broker", "hostB", "--json"); got != exitUsage {
			t.Fatalf("address api@worker --broker hostB --json = %d, want %d", got, exitUsage)
		}
		if stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", stdout.String())
		}
		want := "peers address: name \"api@worker\" is not usable: the name contains \"@\"\nRun 'peers address --help' for usage.\n"
		if stderr.String() != want {
			t.Errorf("stderr = %q, want %q", stderr.String(), want)
		}
		if stub.localCalls != 0 || stub.pairedCalls != 1 {
			t.Errorf("seams called local %d, paired %d times; want 0 and 1", stub.localCalls, stub.pairedCalls)
		}
	})
}

// TestAddressRefusesInvalidAlias checks that an invalid alias reported by this
// Broker or a peer exits 1, and that an empty peer alias has its own message.
func TestAddressRefusesInvalidAlias(t *testing.T) {
	const invalidAliasSuffix = `for name "api-worker" is not valid: use 1 to 24 characters from letters, digits, ".", "_" and "-"` + "\n"
	cases := []struct {
		name       string
		local      termcmd.AddressBroker
		paired     []termcmd.AddressBroker
		args       []string
		wantReason string
		wantLocal  int
		wantPaired int
	}{
		{
			name:       "this Broker reports a space in its alias",
			local:      termcmd.AddressBroker{Alias: "bad alias", Fingerprint: addressFP(addressLocalBytes)},
			args:       []string{"api-worker"},
			wantReason: `alias "bad alias" ` + invalidAliasSuffix,
			wantLocal:  1,
		},
		{
			name:       "this Broker reports an empty alias",
			local:      termcmd.AddressBroker{Fingerprint: addressFP(addressLocalBytes)},
			args:       []string{"api-worker"},
			wantReason: `alias "" ` + invalidAliasSuffix,
			wantLocal:  1,
		},
		{
			name:       "this Broker reports an alias over 24 bytes",
			local:      termcmd.AddressBroker{Alias: strings.Repeat("a", 25), Fingerprint: addressFP(addressLocalBytes)},
			args:       []string{"api-worker"},
			wantReason: `alias "` + strings.Repeat("a", 25) + `" ` + invalidAliasSuffix,
			wantLocal:  1,
		},
		{
			name:       "a peer reports a space in its alias",
			paired:     []termcmd.AddressBroker{{Alias: "bad alias", Fingerprint: addressFP(addressPeerBBytes)}},
			args:       []string{"api-worker", "--broker", "abababab"},
			wantReason: `alias "bad alias" ` + invalidAliasSuffix,
			wantPaired: 1,
		},
		{
			name:       "a peer reports an empty alias",
			paired:     []termcmd.AddressBroker{{Fingerprint: addressFP(addressPeerBBytes)}},
			args:       []string{"api-worker", "--broker", "abababab"},
			wantReason: "paired Broker with fingerprint " + strings.Repeat("ab", 32) + " reports no alias; peers broker list shows the paired Brokers\n",
			wantPaired: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &addressStub{localResult: tc.local, pairedResult: tc.paired}
			a, stdout, stderr := newAddressTestApp(stub)

			if got := runAddressCLI(a, tc.args...); got != exitFailure {
				t.Fatalf("address %v = %d, want %d", tc.args, got, exitFailure)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			want := "peers address: " + tc.wantReason
			if stderr.String() != want {
				t.Errorf("stderr = %q, want %q", stderr.String(), want)
			}
			if stub.localCalls != tc.wantLocal || stub.pairedCalls != tc.wantPaired {
				t.Errorf("seams called local %d, paired %d times; want %d and %d",
					stub.localCalls, stub.pairedCalls, tc.wantLocal, tc.wantPaired)
			}
		})
	}
}

// TestAddressSeamErrors checks that errors from the two Broker seams exit 1
// with their text on standard error and no field on standard output.
func TestAddressSeamErrors(t *testing.T) {
	t.Run("local seam error", func(t *testing.T) {
		stub := &addressStub{localErr: errors.New("cannot reach the Broker: no Broker is available for this account")}
		a, stdout, stderr := newAddressTestApp(stub)

		if got := runAddressCLI(a, "api-worker"); got != exitFailure {
			t.Fatalf("address api-worker = %d, want %d", got, exitFailure)
		}
		if stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", stdout.String())
		}
		want := "peers address: cannot reach the Broker: no Broker is available for this account\n"
		if stderr.String() != want {
			t.Errorf("stderr = %q, want %q", stderr.String(), want)
		}
		if stub.localCalls != 1 || stub.pairedCalls != 0 {
			t.Errorf("seams called local %d, paired %d times; want 1 and 0", stub.localCalls, stub.pairedCalls)
		}
	})

	t.Run("paired seam error", func(t *testing.T) {
		const degraded = "the Broker cannot list other Brokers while it runs degraded (diagnostics only); run peers-broker status for the reason and the fix"
		stub := &addressStub{pairedErr: errors.New(degraded)}
		a, stdout, stderr := newAddressTestApp(stub)

		if got := runAddressCLI(a, "api-worker", "--broker", "hostB"); got != exitFailure {
			t.Fatalf("address --broker hostB = %d, want %d", got, exitFailure)
		}
		if stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", stdout.String())
		}
		want := "peers address: " + degraded + "\n"
		if stderr.String() != want {
			t.Errorf("stderr = %q, want %q", stderr.String(), want)
		}
		if stub.localCalls != 0 || stub.pairedCalls != 1 {
			t.Errorf("seams called local %d, paired %d times; want 0 and 1", stub.localCalls, stub.pairedCalls)
		}
	})

	t.Run("no Broker is reached before the name is checked", func(t *testing.T) {
		stub := &addressStub{localErr: errors.New("cannot reach the Broker: no Broker is available for this account")}
		a, stdout, stderr := newAddressTestApp(stub)

		if got := runAddressCLI(a, "api@worker"); got != exitFailure {
			t.Fatalf("address api@worker = %d, want %d", got, exitFailure)
		}
		if stdout.Len() != 0 {
			t.Errorf("stdout = %q, want empty", stdout.String())
		}
		if !strings.HasPrefix(stderr.String(), "peers address: cannot reach the Broker") {
			t.Errorf("stderr = %q, want the Broker error first", stderr.String())
		}
		if stub.localCalls != 1 {
			t.Errorf("local seam called %d times, want 1", stub.localCalls)
		}
	})
}

// TestAddressParsesBrokerBeforeReadingBroker checks that a --broker value is
// parsed before any seam is called, even when the name is also invalid.
func TestAddressParsesBrokerBeforeReadingBroker(t *testing.T) {
	stub := &addressStub{localResult: localAddressBroker(), pairedResult: pairedAddressBrokers()}
	a, stdout, stderr := newAddressTestApp(stub)

	if got := runAddressCLI(a, "api@worker", "--broker", "bad alias"); got != exitUsage {
		t.Fatalf("address api@worker --broker bad alias = %d, want %d", got, exitUsage)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
	want := "peers address: invalid --broker \"bad alias\": want an alias or a fingerprint prefix of 8 to 64 hex digits\nRun 'peers address --help' for usage.\n"
	if stderr.String() != want {
		t.Errorf("stderr = %q, want %q", stderr.String(), want)
	}
	if stub.localCalls != 0 || stub.pairedCalls != 0 {
		t.Errorf("seams called local %d, paired %d times; want none", stub.localCalls, stub.pairedCalls)
	}
}

// TestAddressUsageErrors checks the usage errors for the argument count and
// flags, which call no seam and print the reason with the help hint.
func TestAddressUsageErrors(t *testing.T) {
	cases := []struct {
		name   string
		args   []string
		reason string
	}{
		{"no argument", nil, "expected <name>"},
		{"two arguments", []string{"a", "b"}, "unexpected positional argument at position 2"},
		{"unknown flag", []string{"a", "--bogus"}, "unknown flag: --bogus"},
		{"broker without value", []string{"a", "--broker"}, "flag needs an argument: --broker"},
		{"json with an extra argument", []string{"a", "--json", "b"}, "unexpected positional argument at position 2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &addressStub{localResult: localAddressBroker()}
			a, stdout, stderr := newAddressTestApp(stub)

			if got := runAddressCLI(a, tc.args...); got != exitUsage {
				t.Fatalf("address %v = %d, want %d", tc.args, got, exitUsage)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			want := "peers address: " + tc.reason + "\nRun 'peers address --help' for usage.\n"
			if stderr.String() != want {
				t.Errorf("stderr = %q, want %q", stderr.String(), want)
			}
			if stub.localCalls != 0 || stub.pairedCalls != 0 {
				t.Errorf("seams called local %d, paired %d times; want none", stub.localCalls, stub.pairedCalls)
			}
		})
	}
}

// TestAddressFlagsAreRegistered checks the address help group and the flags
// the reference page documents with their help text.
func TestAddressFlagsAreRegistered(t *testing.T) {
	stub := &addressStub{}
	a, _, _ := newAddressTestApp(stub)
	cmd := findCommand(t, a, "address")

	if cmd.GroupID != groupMessaging {
		t.Errorf("address group = %q, want %q", cmd.GroupID, groupMessaging)
	}
	if flag := cmd.Flags().Lookup("broker"); flag == nil {
		t.Error("address has no --broker flag")
	} else if flag.DefValue != "" {
		t.Errorf("address --broker default = %q, want empty", flag.DefValue)
	}
	if flag := cmd.Flags().Lookup("json"); flag == nil {
		t.Error("address has no --json flag")
	} else if flag.Usage != jsonFlagHelp {
		t.Errorf("address --json usage = %q, want %q", flag.Usage, jsonFlagHelp)
	}
	if cmd.UseLine() != "peers address <name> [flags]" {
		t.Errorf("address use line = %q, want %q", cmd.UseLine(), "peers address <name> [flags]")
	}
}

// TestAddressHelp checks that address --help describes the command and its
// flags.
func TestAddressHelp(t *testing.T) {
	stub := &addressStub{}
	a, stdout, stderr := newAddressTestApp(stub)

	if got := runAddressCLI(a, "--help"); got != exitOK {
		t.Fatalf("address --help = %d, want %d (stderr %q)", got, exitOK, stderr.String())
	}
	for _, want := range []string{"peers address <name>", "--broker", "--json"} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("help does not contain %q:\n%s", want, stdout.String())
		}
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}
	if stub.localCalls != 0 || stub.pairedCalls != 0 {
		t.Errorf("seams called local %d, paired %d times; want none", stub.localCalls, stub.pairedCalls)
	}
}
