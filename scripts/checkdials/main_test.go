package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// source wraps decls in a package with the imports the fixtures reach for. The
// parser does not type-check, so unused imports are harmless.
func source(decls string) string {
	return "package app\n\nimport (\n\t\"context\"\n\t\"crypto/tls\"\n\t\"net\"\n)\n\n" + decls + "\n"
}

// inFunc wraps statements in a function so they parse at file scope.
func inFunc(body string) string {
	return "func dial() {\n" + body + "\n}"
}

// scanTree writes files under a temporary root and returns the violations the
// scan reports.
func scanTree(t *testing.T, files map[string]string) []string {
	t.Helper()
	root := t.TempDir()
	for rel, content := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("creating %s: %v", rel, err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatalf("writing %s: %v", rel, err)
		}
	}
	violations, err := scan(root)
	if err != nil {
		t.Fatalf("scan(%s): %v", root, err)
	}
	return violations
}

// TestScanFlagsDirectDials covers each form the check rejects.
func TestScanFlagsDirectDials(t *testing.T) {
	tests := []struct {
		name      string
		decls     string
		directive string
	}{
		{
			name:      "net.Dial",
			decls:     inFunc(`_, _ = net.Dial("tcp", "127.0.0.1:1")`),
			directive: "net.Dial",
		},
		{
			name:      "net.DialTimeout",
			decls:     inFunc(`_, _ = net.DialTimeout("tcp", "127.0.0.1:1", 0)`),
			directive: "net.DialTimeout",
		},
		{
			name:      "net.DialTCP",
			decls:     inFunc(`_, _ = net.DialTCP("tcp", nil, nil)`),
			directive: "net.DialTCP",
		},
		{
			name:      "net.Dialer literal Dial",
			decls:     inFunc(`_, _ = (&net.Dialer{}).Dial("tcp", "127.0.0.1:1")`),
			directive: "Dialer.Dial",
		},
		{
			name:      "net.Dialer literal DialContext",
			decls:     inFunc(`_, _ = (&net.Dialer{}).DialContext(context.Background(), "tcp", "127.0.0.1:1")`),
			directive: "Dialer.DialContext",
		},
		{
			name:      "tls.Dial",
			decls:     inFunc(`_, _ = tls.Dial("tcp", "127.0.0.1:1", nil)`),
			directive: "tls.Dial",
		},
		{
			name:      "tls.DialWithDialer",
			decls:     inFunc(`_, _ = tls.DialWithDialer(&net.Dialer{}, "tcp", "127.0.0.1:1", nil)`),
			directive: "tls.DialWithDialer",
		},
		{
			name:      "tls.Dialer literal Dial",
			decls:     inFunc(`_, _ = (&tls.Dialer{}).Dial("tcp", "127.0.0.1:1")`),
			directive: "Dialer.Dial",
		},
		{
			name:      "tls.Dialer literal DialContext",
			decls:     inFunc(`_, _ = (&tls.Dialer{}).DialContext(context.Background(), "tcp", "127.0.0.1:1")`),
			directive: "Dialer.DialContext",
		},
		{
			name: "dialer held in a variable",
			decls: inFunc(`d := &net.Dialer{}
	_, _ = d.DialContext(context.Background(), "tcp", "127.0.0.1:1")`),
			directive: "Dialer.DialContext",
		},
		{
			name: "dialer declared with var",
			decls: inFunc(`var d net.Dialer
	_, _ = d.Dial("tcp", "127.0.0.1:1")`),
			directive: "Dialer.Dial",
		},
		{
			name: "dialer built with new",
			decls: inFunc(`d := new(net.Dialer)
	_, _ = d.Dial("tcp", "127.0.0.1:1")`),
			directive: "Dialer.Dial",
		},
		{
			name: "dialer method value assigned",
			decls: inFunc(`dial := (&net.Dialer{}).DialContext
	_ = dial`),
			directive: "Dialer.DialContext",
		},
		{
			name: "dialer parameter",
			decls: `func connect(d *net.Dialer) {
	_, _ = d.DialContext(context.Background(), "tcp", "127.0.0.1:1")
}`,
			directive: "Dialer.DialContext",
		},
		{
			name: "dialer struct field",
			decls: `type holder struct {
	d net.Dialer
}

func (h holder) connect() {
	_, _ = h.d.DialContext(context.Background(), "tcp", "127.0.0.1:1")
}`,
			directive: "Dialer.DialContext",
		},
		{
			name: "dialer from a var initializer",
			decls: inFunc(`var d = &net.Dialer{}
	_, _ = d.Dial("tcp", "127.0.0.1:1")`),
			directive: "Dialer.Dial",
		},
		{
			name: "dialer in a function literal parameter",
			decls: inFunc(`f := func(d *net.Dialer) {
		_, _ = d.DialContext(context.Background(), "tcp", "127.0.0.1:1")
	}
	_ = f`),
			directive: "Dialer.DialContext",
		},
		{
			name:      "net.Dial used as a value",
			decls:     "var dial = net.Dial",
			directive: "net.Dial",
		},
		{
			name: "net.DialTimeout in a struct literal",
			decls: `type holder struct {
	dial any
}

var h = holder{dial: net.DialTimeout}`,
			directive: "net.DialTimeout",
		},
		{
			name:      "tls.Dial passed as a value",
			decls:     inFunc(`_ = tls.Dial`),
			directive: "tls.Dial",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := scanTree(t, map[string]string{"internal/app/dial.go": source(tt.decls)})
			if len(violations) != 1 {
				t.Fatalf("scan() = %v, want one violation", violations)
			}
			if !strings.Contains(violations[0], tt.directive) {
				t.Fatalf("violation %q does not name %q", violations[0], tt.directive)
			}
		})
	}
}

// TestScanFlagsDialFunctionsAsValues covers a dial function held as a value
// through an aliased import, a dot import, and the two functions only reached
// through their package.
func TestScanFlagsDialFunctionsAsValues(t *testing.T) {
	tests := []struct {
		name      string
		src       string
		directive string
	}{
		{
			name: "aliased import as a value",
			src: `package app

import n "net"

var dial = n.Dial
`,
			directive: "net.Dial",
		},
		{
			name: "dot import as a value",
			src: `package app

import . "net"

var dial = Dial
`,
			directive: "net.Dial",
		},
		{
			name: "net.DialTCP as a value",
			src: `package app

import "net"

var dial = net.DialTCP
`,
			directive: "net.DialTCP",
		},
		{
			name: "tls.DialWithDialer as a value",
			src: `package app

import "crypto/tls"

var dial = tls.DialWithDialer
`,
			directive: "tls.DialWithDialer",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := scanTree(t, map[string]string{"internal/app/dial.go": tt.src})
			if len(violations) != 1 {
				t.Fatalf("scan() = %v, want one violation", violations)
			}
			if !strings.Contains(violations[0], tt.directive) {
				t.Fatalf("violation %q does not name %q", violations[0], tt.directive)
			}
		})
	}
}

// TestScanFlagsMethodExpressionsAsValues covers a method expression that names
// a dial method of a dialer type and is held as a value rather than called.
func TestScanFlagsMethodExpressionsAsValues(t *testing.T) {
	tests := []struct {
		name      string
		decls     string
		directive string
	}{
		{
			name:      "net.Dialer DialContext method expression",
			decls:     `var dial = (*net.Dialer).DialContext`,
			directive: "Dialer.DialContext",
		},
		{
			name:      "net.Dialer Dial method expression",
			decls:     `var dial = net.Dialer.Dial`,
			directive: "Dialer.Dial",
		},
		{
			name:      "tls.Dialer DialContext method expression",
			decls:     `var dial = (*tls.Dialer).DialContext`,
			directive: "Dialer.DialContext",
		},
		{
			name:      "tls.Dialer Dial method expression",
			decls:     `var dial = (*tls.Dialer).Dial`,
			directive: "Dialer.Dial",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := scanTree(t, map[string]string{"internal/app/dial.go": source(tt.decls)})
			if len(violations) != 1 {
				t.Fatalf("scan() = %v, want one violation", violations)
			}
			if !strings.Contains(violations[0], tt.directive) {
				t.Fatalf("violation %q does not name %q", violations[0], tt.directive)
			}
		})
	}
}

// TestScanExemptsUnixDials checks that a literal "unix" network is left alone.
func TestScanExemptsUnixDials(t *testing.T) {
	decls := inFunc(`d := net.Dialer{Timeout: 0}
	_, _ = d.DialContext(context.Background(), "unix", "/tmp/app.sock")
	_, _ = net.DialTimeout("unix", "/tmp/app.sock", 0)
	_, _ = tls.DialWithDialer(&net.Dialer{}, "unix", "/tmp/app.sock", nil)`)

	if violations := scanTree(t, map[string]string{"internal/app/socket.go": source(decls)}); len(violations) != 0 {
		t.Fatalf("scan() = %v, want no violation", violations)
	}
}

// TestScanHonoursAllowMarker checks the marker on the same line and the line
// above, and that a marker without a reason does not exempt.
func TestScanHonoursAllowMarker(t *testing.T) {
	tests := []struct {
		name string
		body string
		want int
	}{
		{
			name: "same line",
			body: `_, _ = net.Dial("tcp", "127.0.0.1:1") //netdial:allow probes this test's own socket`,
			want: 0,
		},
		{
			name: "line above",
			body: "//netdial:allow probes this test's own socket\n\t_, _ = net.Dial(\"tcp\", \"127.0.0.1:1\")",
			want: 0,
		},
		{
			name: "marker without a reason",
			body: `_, _ = net.Dial("tcp", "127.0.0.1:1") //netdial:allow`,
			want: 1,
		},
		{
			name: "trailing marker does not cover the next line",
			body: `_, _ = net.Dial("tcp", "127.0.0.1:1") //netdial:allow probes this test's own socket
	_, _ = net.Dial("tcp", "127.0.0.1:2")`,
			want: 1,
		},
		{
			name: "marker prefix must be followed by a space",
			body: `_, _ = net.Dial("tcp", "127.0.0.1:1") //netdial:allowx probes this test's own socket`,
			want: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := scanTree(t, map[string]string{"internal/app/dial.go": source(inFunc(tt.body))})
			if len(violations) != tt.want {
				t.Fatalf("scan() = %v, want %d violation(s)", violations, tt.want)
			}
		})
	}
}

// TestScanExclusions checks the trees and files the check does not own.
func TestScanExclusions(t *testing.T) {
	direct := "package app\n\nimport \"net\"\n\nfunc dial() { _, _ = net.Dial(\"tcp\", \"127.0.0.1:1\") }\n"
	tests := []struct {
		name string
		rel  string
		want int
	}{
		{"internal/netdial is the dialer itself", "internal/netdial/dial.go", 0},
		{"internal/testkit is test support", "internal/testkit/linktest/proxy.go", 0},
		{"a test file is ignored", "internal/app/dial_test.go", 0},
		{"a tree outside internal, cmd/peers and pkg/ is ignored", "scripts/tool/dial.go", 0},
		{"test/ is outside", "test/e2e/dial.go", 0},
		{"a top-level directory other than pkg/ is out of scope", "other/dial.go", 0},
		{"cmd/peers is in scope", "cmd/peers/dial.go", 1},
		{"a package under pkg/ is in scope", "pkg/relay/relayproto/dial.go", 1},
		{"a package's test file under pkg/ is ignored", "pkg/relay/relayproto/dial_test.go", 0},
		{"a dot directory is skipped", ".site-build/app/dial.go", 0},
		{"an underscore directory is skipped", "_build/app/dial.go", 0},
		{"a dot directory inside pkg/ is skipped", "pkg/relay/relayproto/.x/dial.go", 0},
		{"an underscore directory inside pkg/ is skipped", "pkg/relay/relayproto/_x/dial.go", 0},
		{"testdata is skipped", "pkg/relay/relayproto/testdata/dial.go", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := scanTree(t, map[string]string{tt.rel: direct})
			if len(violations) != tt.want {
				t.Fatalf("scan() = %v, want %d violation(s)", violations, tt.want)
			}
		})
	}
}

// TestScanSkipsNestedModules checks that a directory with its own go.mod is not
// scanned as a package in scope.
func TestScanSkipsNestedModules(t *testing.T) {
	direct := "package app\n\nimport \"net\"\n\nfunc dial() { _, _ = net.Dial(\"tcp\", \"127.0.0.1:1\") }\n"
	violations := scanTree(t, map[string]string{
		"nested/go.mod":  "module example.com/nested\n\ngo 1.27\n",
		"nested/dial.go": direct,
	})
	if len(violations) != 0 {
		t.Fatalf("scan() = %v, want no violation", violations)
	}
}

// TestScanExemptsPkgMarker checks that a //netdial:allow marker exempts a dial
// in a package under pkg/ as it does under internal/.
func TestScanExemptsPkgMarker(t *testing.T) {
	decls := inFunc(`_, _ = net.Dial("tcp", "127.0.0.1:1") //netdial:allow probes this test's own socket`)
	if violations := scanTree(t, map[string]string{"pkg/relay/relayproto/dial.go": source(decls)}); len(violations) != 0 {
		t.Fatalf("scan() = %v, want no violation", violations)
	}
}

// TestScanIgnoresOtherDialMethods checks that a method named Dial on an
// unrelated interface is not mistaken for a dialer.
func TestScanIgnoresOtherDialMethods(t *testing.T) {
	src := `package app

import "context"

type relayDialer interface {
	Dial(ctx context.Context, relay, id string) error
}

func dial(d relayDialer) {
	_ = d.Dial(context.Background(), "relay:443", "id")
}
`
	if violations := scanTree(t, map[string]string{"internal/app/relay.go": src}); len(violations) != 0 {
		t.Fatalf("scan() = %v, want no violation", violations)
	}
}

// TestScanPackageWideDialerFields checks a dialer-typed struct field declared
// in one file and used in another, and an anonymous embedded dialer.
func TestScanPackageWideDialerFields(t *testing.T) {
	t.Run("field declared in another file", func(t *testing.T) {
		violations := scanTree(t, map[string]string{
			"internal/app/decl.go": `package app

import "net"

type holder struct {
	d net.Dialer
}
`,
			"internal/app/use.go": `package app

import "context"

func connect(h holder) {
	_, _ = h.d.DialContext(context.Background(), "tcp", "127.0.0.1:1")
}
`,
		})
		if len(violations) != 1 {
			t.Fatalf("scan() = %v, want one violation", violations)
		}
	})

	t.Run("anonymous embedded dialer", func(t *testing.T) {
		violations := scanTree(t, map[string]string{
			"internal/app/holder.go": `package app

import "net"

type holder struct {
	net.Dialer
}

func (h holder) connect() {
	_, _ = h.Dialer.Dial("tcp", "127.0.0.1:1")
}
`,
		})
		if len(violations) != 1 {
			t.Fatalf("scan() = %v, want one violation", violations)
		}
	})
}

// TestScanEmbeddedDialerPromotedMethods checks a struct that embeds a
// net.Dialer and calls the promoted Dial and DialContext through a receiver, a
// variable and a parameter.
func TestScanEmbeddedDialerPromotedMethods(t *testing.T) {
	tests := []struct {
		name      string
		decls     string
		directive string
	}{
		{
			name: "receiver",
			decls: `type holder struct {
	net.Dialer
}

func (h holder) connect() {
	_, _ = h.DialContext(context.Background(), "tcp", "127.0.0.1:1")
}`,
			directive: "Dialer.DialContext",
		},
		{
			name: "variable",
			decls: `type holder struct {
	net.Dialer
}

func connect() {
	var h holder
	_, _ = h.Dial("tcp", "127.0.0.1:1")
}`,
			directive: "Dialer.Dial",
		},
		{
			name: "parameter",
			decls: `type holder struct {
	net.Dialer
}

func connect(h holder) {
	_, _ = h.DialContext(context.Background(), "tcp", "127.0.0.1:1")
}`,
			directive: "Dialer.DialContext",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := scanTree(t, map[string]string{"internal/app/dial.go": source(tt.decls)})
			if len(violations) != 1 {
				t.Fatalf("scan() = %v, want one violation", violations)
			}
			if !strings.Contains(violations[0], tt.directive) {
				t.Fatalf("violation %q does not name %q", violations[0], tt.directive)
			}
		})
	}
}

// TestScanResolvesEmbeddedDialerChains checks that an embedded dialer reached
// through another embedded struct is found even when the outer struct is
// declared before the struct that embeds the dialer, and that a named field of
// such a struct is a dialer field as well.
func TestScanResolvesEmbeddedDialerChains(t *testing.T) {
	t.Run("two embedded levels declared inner-last", func(t *testing.T) {
		violations := scanTree(t, map[string]string{
			"internal/app/dial.go": source(`type outer struct {
	holder
}

type holder struct {
	net.Dialer
}

func (o outer) connect() {
	_, _ = o.DialContext(context.Background(), "tcp", "127.0.0.1:1")
}`),
		})
		if len(violations) != 1 {
			t.Fatalf("scan() = %v, want one violation", violations)
		}
		if !strings.Contains(violations[0], "Dialer.DialContext") {
			t.Fatalf("violation %q does not name %q", violations[0], "Dialer.DialContext")
		}
	})

	t.Run("named field of an embedded dialer type declared inner-last", func(t *testing.T) {
		violations := scanTree(t, map[string]string{
			"internal/app/dial.go": source(`type outer struct {
	h holder
}

type holder struct {
	net.Dialer
}

func (o outer) connect() {
	_, _ = o.h.Dial("tcp", "127.0.0.1:1")
}`),
		})
		if len(violations) != 1 {
			t.Fatalf("scan() = %v, want one violation", violations)
		}
		if !strings.Contains(violations[0], "Dialer.Dial") {
			t.Fatalf("violation %q does not name %q", violations[0], "Dialer.Dial")
		}
	})
}

// TestScanCrossFileAnonymousEmbedding checks a promoted dialer method reached
// through an anonymous embed declared in another file of the package.
func TestScanCrossFileAnonymousEmbedding(t *testing.T) {
	violations := scanTree(t, map[string]string{
		"internal/app/decl.go": `package app

import "net"

type holder struct {
	net.Dialer
}
`,
		"internal/app/use.go": `package app

import "context"

func connect(h holder) {
	_, _ = h.DialContext(context.Background(), "tcp", "127.0.0.1:1")
}
`,
	})
	if len(violations) != 1 {
		t.Fatalf("scan() = %v, want one violation", violations)
	}
	if !strings.Contains(violations[0], "Dialer.DialContext") {
		t.Fatalf("violation %q does not name %q", violations[0], "Dialer.DialContext")
	}
}

// TestScanFlagsTLSDotImportValue checks a tls dial function brought in by a dot
// import and held as a value.
func TestScanFlagsTLSDotImportValue(t *testing.T) {
	src := `package app

import . "crypto/tls"

var dial = Dial
`
	violations := scanTree(t, map[string]string{"internal/app/dial.go": src})
	if len(violations) != 1 {
		t.Fatalf("scan() = %v, want one violation", violations)
	}
	if !strings.Contains(violations[0], "tls.Dial") {
		t.Fatalf("violation %q does not name %q", violations[0], "tls.Dial")
	}
}

// TestScanFlagsGRPCWithoutContextDialer checks the gRPC client forms.
func TestScanFlagsGRPCWithoutContextDialer(t *testing.T) {
	tests := []struct {
		name string
		src  string
		want int
	}{
		{
			name: "without a context dialer",
			src: `package app

import "google.golang.org/grpc"

func connect() {
	_, _ = grpc.NewClient("passthrough:///peer")
}
`,
			want: 1,
		},
		{
			name: "with a context dialer",
			src: `package app

import (
	"context"
	"net"

	"google.golang.org/grpc"
)

var dial func(context.Context, string) (net.Conn, error)

func connect() {
	_, _ = grpc.NewClient("passthrough:///peer", grpc.WithContextDialer(dial))
}
`,
			want: 0,
		},
		{
			name: "unix URL target",
			src: `package app

import "google.golang.org/grpc"

func connect() {
	_, _ = grpc.NewClient("unix:///tmp/app.sock")
}
`,
			want: 0,
		},
		{
			name: "unix path target",
			src: `package app

import "google.golang.org/grpc"

func connect() {
	_, _ = grpc.NewClient("unix:/tmp/app.sock")
}
`,
			want: 0,
		},
		{
			name: "DialContext without a context dialer",
			src: `package app

import (
	"context"

	"google.golang.org/grpc"
)

func connect() {
	_, _ = grpc.DialContext(context.Background(), "peer:443")
}
`,
			want: 1,
		},
		{
			name: "Dial without a context dialer",
			src: `package app

import "google.golang.org/grpc"

func connect() {
	_, _ = grpc.Dial("peer:443")
}
`,
			want: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := scanTree(t, map[string]string{"internal/app/grpc.go": tt.src})
			if len(violations) != tt.want {
				t.Fatalf("scan() = %v, want %d violation(s)", violations, tt.want)
			}
		})
	}
}

// TestScanImportForms checks an aliased import and a dot import.
func TestScanImportForms(t *testing.T) {
	tests := []struct {
		name string
		src  string
	}{
		{
			name: "aliased import",
			src: `package app

import n "net"

func connect() {
	_, _ = n.Dial("tcp", "127.0.0.1:1")
}
`,
		},
		{
			name: "dot import",
			src: `package app

import . "net"

func connect() {
	_, _ = Dial("tcp", "127.0.0.1:1")
}
`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := scanTree(t, map[string]string{"internal/app/dial.go": tt.src})
			if len(violations) != 1 {
				t.Fatalf("scan() = %v, want one violation", violations)
			}
		})
	}
}

// TestRunReportsViolations checks that run turns the findings into an error.
func TestRunReportsViolations(t *testing.T) {
	root := t.TempDir()
	p := filepath.Join(root, "internal", "app", "dial.go")
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("creating package directory: %v", err)
	}
	direct := "package app\n\nimport \"net\"\n\nfunc dial() { _, _ = net.Dial(\"tcp\", \"127.0.0.1:1\") }\n"
	if err := os.WriteFile(p, []byte(direct), 0o644); err != nil {
		t.Fatalf("writing fixture: %v", err)
	}
	if err := run(root); err == nil {
		t.Fatal("run() = nil, want an error")
	} else if !strings.Contains(err.Error(), "dial finding(s)") {
		t.Fatalf("run() error = %v", err)
	}
	if err := run(t.TempDir()); err != nil {
		t.Fatalf("run() on an empty tree = %v, want nil", err)
	}
}

// TestScanFlagsHTTPForms covers each HTTP form the check rejects.
func TestScanFlagsHTTPForms(t *testing.T) {
	tests := []struct {
		name string
		src  string
		want string
	}{
		{
			name: "http.DefaultTransport as a value",
			src: `package app

import "net/http"

var transport = http.DefaultTransport
`,
			want: "http.DefaultTransport",
		},
		{
			name: "http.DefaultClient in use",
			src: `package app

import "net/http"

func fetch(req *http.Request) {
	_, _ = http.DefaultClient.Do(req)
}
`,
			want: "http.DefaultClient",
		},
		{
			name: "http.Get called",
			src: `package app

import "net/http"

func fetch(url string) {
	_, _ = http.Get(url)
}
`,
			want: "http.Get",
		},
		{
			name: "http.Post called",
			src: `package app

import "net/http"

func fetch(url, kind string) {
	_, _ = http.Post(url, kind, nil)
}
`,
			want: "http.Post",
		},
		{
			name: "http.Head called",
			src: `package app

import "net/http"

func fetch(url string) {
	_, _ = http.Head(url)
}
`,
			want: "http.Head",
		},
		{
			name: "http.PostForm called",
			src: `package app

import "net/http"

func fetch(url string) {
	_, _ = http.PostForm(url, nil)
}
`,
			want: "http.PostForm",
		},
		{
			name: "http.Get as a value",
			src: `package app

import "net/http"

var fetch = http.Get
`,
			want: "http.Get",
		},
		{
			name: "http.Transport literal without DialContext",
			src: `package app

import "net/http"

var transport = http.Transport{}
`,
			want: "http.Transport",
		},
		{
			name: "addressed http.Transport literal without DialContext",
			src: `package app

import "net/http"

var transport = &http.Transport{}
`,
			want: "http.Transport",
		},
		{
			name: "http.Transport with a local dial function",
			src: `package app

import (
	"context"
	"net"
	"net/http"
)

func dial(ctx context.Context, network, address string) (net.Conn, error) {
	return nil, nil
}

var transport = http.Transport{DialContext: dial}
`,
			want: "http.Transport",
		},
		{
			name: "http.Transport with a method value",
			src: `package app

import (
	"context"
	"net"
	"net/http"
)

type connector struct{}

func (connector) DialContext(context.Context, string, string) (net.Conn, error) {
	return nil, nil
}

var c connector

var transport = http.Transport{DialContext: c.DialContext}
`,
			want: "http.Transport",
		},
		{
			name: "http.Transport with a nil DialContext",
			src: `package app

import "net/http"

var transport = http.Transport{DialContext: nil}
`,
			want: "http.Transport",
		},
		{
			name: "new(http.Transport)",
			src: `package app

import "net/http"

var transport = new(http.Transport)
`,
			want: "new(http.Transport)",
		},
		{
			name: "var of type http.Transport",
			src: `package app

import "net/http"

var transport http.Transport
`,
			want: "http.Transport",
		},
		{
			name: "assignment of a non-netdial DialContext",
			src: `package app

import "net/http"

func set(transport *http.Transport) {
	transport.DialContext = nil
}
`,
			want: "DialContext",
		},
		{
			name: "http.Client literal without Transport",
			src: `package app

import "net/http"

var client = http.Client{}
`,
			want: "http.Client",
		},
		{
			name: "http.Client literal with a nil Transport",
			src: `package app

import "net/http"

var client = http.Client{Transport: nil}
`,
			want: "http.Client",
		},
		{
			name: "new(http.Client)",
			src: `package app

import "net/http"

var client = new(http.Client)
`,
			want: "new(http.Client)",
		},
		{
			name: "aliased http import",
			src: `package app

import h "net/http"

var transport = h.Transport{}
`,
			want: "http.Transport",
		},
		{
			name: "dot import DefaultTransport",
			src: `package app

import . "net/http"

var transport = DefaultTransport
`,
			want: "http.DefaultTransport",
		},
		{
			name: "dot import Get",
			src: `package app

import . "net/http"

func fetch(url string) {
	_, _ = Get(url)
}
`,
			want: "http.Get",
		},
		{
			name: "dot import Client literal",
			src: `package app

import . "net/http"

var client = Client{}
`,
			want: "http.Client",
		},
		{
			name: "the update command's client shape",
			src: `package app

import "net/http"

var newClient = func() *http.Client { return &http.Client{Transport: http.DefaultTransport} }
`,
			want: "http.DefaultTransport",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := scanTree(t, map[string]string{"internal/app/http.go": tt.src})
			if len(violations) != 1 {
				t.Fatalf("scan() = %v, want one violation", violations)
			}
			if !strings.Contains(violations[0], tt.want) {
				t.Fatalf("violation %q does not name %q", violations[0], tt.want)
			}
		})
	}
}

// TestScanAllowsHTTPClientsThroughNetdial covers the HTTP forms the check
// accepts because their DialContext comes from netdial.
func TestScanAllowsHTTPClientsThroughNetdial(t *testing.T) {
	tests := []struct {
		name string
		src  string
	}{
		{
			name: "netdial.DialContext",
			src: `package app

import (
	"net/http"

	"github.com/wangzw/peers/internal/netdial"
)

var transport = http.Transport{DialContext: netdial.DialContext}
`,
		},
		{
			name: "aliased netdial import",
			src: `package app

import (
	"net/http"

	nd "github.com/wangzw/peers/internal/netdial"
)

var transport = http.Transport{DialContext: nd.DialContext}
`,
		},
		{
			name: "function literal that calls netdial.DialContext",
			src: `package app

import (
	"context"
	"net"
	"net/http"

	"github.com/wangzw/peers/internal/netdial"
)

var transport = http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
	return netdial.DialContext(ctx, network, address)
}}
`,
		},
		{
			name: "assignment of netdial.DialContext",
			src: `package app

import (
	"net/http"

	"github.com/wangzw/peers/internal/netdial"
)

func set(transport *http.Transport) {
	transport.DialContext = netdial.DialContext
}
`,
		},
		{
			name: "client with a netdial transport",
			src: `package app

import (
	"net/http"

	"github.com/wangzw/peers/internal/netdial"
)

var transport = http.Transport{DialContext: netdial.DialContext}

var client = http.Client{Transport: &transport}
`,
		},
		{
			name: "client with a transport variable",
			src: `package app

import (
	"net/http"

	"github.com/wangzw/peers/internal/netdial"
)

var transport = http.Transport{DialContext: netdial.DialContext}

var client = http.Client{Transport: transport}
`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if violations := scanTree(t, map[string]string{"internal/app/http.go": tt.src}); len(violations) != 0 {
				t.Fatalf("scan() = %v, want no violation", violations)
			}
		})
	}
}

// TestScanHonoursAllowMarkerOnHTTPForms checks the marker on an HTTP finding on
// the same line and the line above, and that it needs a reason and covers only
// its own line.
func TestScanHonoursAllowMarkerOnHTTPForms(t *testing.T) {
	tests := []struct {
		name string
		src  string
		want int
	}{
		{
			name: "same line",
			src: `package app

import "net/http"

var transport = http.Transport{} //netdial:allow probes this client without it
`,
			want: 0,
		},
		{
			name: "line above",
			src: `package app

import "net/http"

//netdial:allow probes this client without it
var transport = http.Transport{}
`,
			want: 0,
		},
		{
			name: "marker without a reason",
			src: `package app

import "net/http"

var transport = http.Transport{} //netdial:allow
`,
			want: 1,
		},
		{
			name: "trailing marker does not cover the next line",
			src: `package app

import "net/http"

var transport = http.Transport{} //netdial:allow probes this client without it
var client = http.Client{}
`,
			want: 1,
		},
		{
			name: "marker covers a package-level reference",
			src: `package app

import "net/http"

//netdial:allow probes this client without it
var transport = http.DefaultTransport
`,
			want: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := scanTree(t, map[string]string{"internal/app/http.go": tt.src})
			if len(violations) != tt.want {
				t.Fatalf("scan() = %v, want %d violation(s)", violations, tt.want)
			}
		})
	}
}

// TestScanExcludesHTTPFormsOutsideProductHTTP checks that the HTTP rules skip
// internal/update and the excluded trees while the raw dial rules still cover
// internal/update.
func TestScanExcludesHTTPFormsOutsideProductHTTP(t *testing.T) {
	client := "package app\n\nimport \"net/http\"\n\nvar client = http.Client{}\n"
	tests := []struct {
		name string
		rel  string
		src  string
		want int
	}{
		{"internal/update is outside the HTTP rules", "internal/update/api.go", client, 0},
		{"internal/update still flags a raw dial", "internal/update/api.go",
			"package update\n\nimport \"net\"\n\nfunc dial() { _, _ = net.Dial(\"tcp\", \"127.0.0.1:1\") }\n", 1},
		{"internal/update flags only the raw dial", "internal/update/api.go",
			"package update\n\nimport (\n\t\"net\"\n\t\"net/http\"\n)\n\nvar client = http.Client{}\n\nfunc dial() { _, _ = net.Dial(\"tcp\", \"127.0.0.1:1\") }\n", 1},
		{"internal/netdial is the dialer itself", "internal/netdial/dial.go", client, 0},
		{"internal/testkit is test support", "internal/testkit/linktest/http.go", client, 0},
		{"a test file is ignored", "internal/app/http_test.go", client, 0},
		{"a tree outside internal, cmd/peers and pkg/ is ignored", "scripts/tool/http.go", client, 0},
		{"a package under pkg/ is in scope for the HTTP rules", "pkg/relay/relayproto/http.go", client, 1},
		{"cmd/peers is in scope", "cmd/peers/http.go", client, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := scanTree(t, map[string]string{tt.rel: tt.src})
			if len(violations) != tt.want {
				t.Fatalf("scan() = %v, want %d violation(s)", violations, tt.want)
			}
		})
	}
}

// TestScanExcludesHTTPFormsWithRawDialOnly checks that a file under
// internal/update that has both forms reports only the raw dial.
func TestScanExcludesHTTPFormsWithRawDialOnly(t *testing.T) {
	src := "package update\n\nimport (\n\t\"net\"\n\t\"net/http\"\n)\n\nvar client = http.Client{}\n\nfunc dial() { _, _ = net.Dial(\"tcp\", \"127.0.0.1:1\") }\n"
	violations := scanTree(t, map[string]string{"internal/update/api.go": src})
	if len(violations) != 1 {
		t.Fatalf("scan() = %v, want one violation", violations)
	}
	if !strings.Contains(violations[0], "net.Dial") {
		t.Fatalf("violation %q does not name %q", violations[0], "net.Dial")
	}
}

// TestRunReportsHTTPViolations checks that run returns an error naming an HTTP
// finding and nil for an empty tree.
func TestRunReportsHTTPViolations(t *testing.T) {
	root := t.TempDir()
	p := filepath.Join(root, "internal", "app", "http.go")
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("creating package directory: %v", err)
	}
	if err := os.WriteFile(p, []byte("package app\n\nimport \"net/http\"\n\nvar client = http.Client{}\n"), 0o644); err != nil {
		t.Fatalf("writing fixture: %v", err)
	}
	if err := run(root); err == nil {
		t.Fatal("run() = nil, want an error")
	} else if !strings.Contains(err.Error(), "dial finding(s)") {
		t.Fatalf("run() error = %v", err)
	}
	if err := run(t.TempDir()); err != nil {
		t.Fatalf("run() on an empty tree = %v, want nil", err)
	}
}
