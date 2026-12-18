//go:build conformance

package conformance

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceInterop has drivers of every language the run includes, on one
// Broker, exchange messages pairwise.
func TestConformanceInterop(t *testing.T) {
	forEachPair(t, "exchange", func(t *testing.T, senderLang, receiverLang *language) {
		s := newScenario(t, senderLang)
		if s.Mode() == modeContainer {
			if senderLang.name == "python" || receiverLang.name == "python" {
				s.checkPythonSearchPath(t, "")
			}
			for _, side := range []*language{senderLang, receiverLang} {
				if side.name == "typescript" {
					s.checkTypeScriptSearchPath(t, side, "")
					break
				}
			}
		}
		s.StartBroker(brokerOptions{})

		sender := startAgent(t, s, senderLang, "sender", "accept", []string{"interop"})
		receiver := startAgent(t, s, receiverLang, "receiver", "accept", []string{"interop"})
		senderState := sender.Do(lineproto.Command{Cmd: "state", ID: "sender-state"})
		senderAddress := senderState.Address
		address := receiver.Do(lineproto.Command{Cmd: "state", ID: "receiver-state"}).Address
		if address == "" || senderAddress == "" {
			t.Fatalf("a driver has no address")
		}
		if senderState.SenderField == "" {
			t.Fatalf("the %s sender driver reported no sender_field: %+v", senderLang.name, senderState)
		}
		result := sender.Do(lineproto.Command{Cmd: "send", ID: "send", To: address, Text: "across", TimeoutMS: 20000})
		if !result.OK {
			t.Fatalf("the send from %s to %s = %+v, want ok", senderLang.name, receiverLang.name, result)
		}
		message := receiver.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" }, 15*time.Second)
		if message.Text != "across" {
			t.Errorf("the received text = %q, want across", message.Text)
		}
		if !fromMatches(message.From, senderAddress) {
			t.Errorf("the message came from %q, want %q with its Broker prefix", message.From, senderAddress)
		}
		if message.From != senderState.SenderField {
			t.Errorf("the message came from %q, want the %s sender driver's sender_field %q", message.From, senderLang.name, senderState.SenderField)
		}
		sender.Exit()
		receiver.Exit()
	})
}

// checkPythonSearchPath asserts that neither the peers command nor a Go
// toolchain resolves on the Python driver's search path, with extraPath
// prepended when it is not empty, or on the image's default search path, as
// the container's ordinary account (REQ-sdk-019). It reports through tb, so
// the runner's own test can watch it fail.
func (s *scenario) checkPythonSearchPath(tb testing.TB, extraPath string) {
	tb.Helper()
	python := findLanguage(registeredLanguages, "python")
	if python == nil {
		tb.Fatalf("the Python language is not registered")
	}
	dir, err := s.EnsureLanguage(python)
	if err != nil {
		tb.Fatalf("preparing the Python driver's search path: %v", err)
	}
	path := driverPath(python, dir, driverPathBase)
	if extraPath != "" {
		path = extraPath + ":" + path
	}
	for _, check := range []struct {
		what string
		path string
	}{
		{"the Python driver's search path", path},
		{"the image's default search path", ""},
	} {
		out := searchPathCommands(s, check.path)
		if out != "" {
			tb.Errorf("%s resolves %q; the Python SDK needs neither the peers command nor Go (REQ-sdk-019)", check.what, out)
		}
	}
}

// checkTypeScriptSearchPath asserts that neither the peers command nor a Go
// toolchain resolves on the TypeScript driver's search path, the driver path of
// the line lang selects, with extraPath prepended when it is not empty
// (REQ-sdk-019). It reports through tb, so the runner's own test can watch it
// fail.
func (s *scenario) checkTypeScriptSearchPath(tb testing.TB, lang *language, extraPath string) {
	tb.Helper()
	dir, err := s.EnsureLanguage(lang)
	if err != nil {
		tb.Fatalf("preparing the TypeScript driver's search path: %v", err)
	}
	path := driverPath(lang, dir, driverPathBase)
	if extraPath != "" {
		path = extraPath + ":" + path
	}
	if out := searchPathCommands(s, path); out != "" {
		tb.Errorf("the TypeScript driver's search path resolves %q; the TypeScript SDK needs neither the peers command nor Go (REQ-sdk-019)", out)
	}
}

// goBuildInfoMagic is the header the Go toolchain writes into every executable
// and archive it builds.
var goBuildInfoMagic = []byte("\xff Go buildinf:")

// checkNoGoBuildInfo reports a regular file under dir that carries Go's
// build-info magic, which means the file was built from Go (REQ-sdk-019).
func checkNoGoBuildInfo(name, dir string) error {
	return filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
		}
		if !bytes.Contains(data, goBuildInfoMagic) {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			rel = path
		}
		return fmt.Errorf("%s holds %s, which carries Go's build-info magic, so it was built from Go", name, rel)
	})
}

// searchPathCommands returns the peers and go commands a search path resolves;
// an empty path means the account's default one.
func searchPathCommands(s *scenario, path string) string {
	argv := []string{"sh", "-c", "command -v peers; command -v go"}
	if path != "" {
		argv = append([]string{"env", "PATH=" + path}, argv...)
	}
	out, _ := s.Exec("conformance", argv...)
	return strings.TrimSpace(out)
}

// recordingTB records the errors a check reports, so a test can watch the
// check fail without failing itself.
type recordingTB struct {
	testing.TB
	errors []string
}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

// TestConformancePythonSearchPath shows the search-path check itself failing
// when the Python driver's path is given a directory that holds a peers
// command, in one scenario container rather than in the image.
func TestConformancePythonSearchPath(t *testing.T) {
	if run.mode != modeContainer {
		t.Skip("this check plants a peers command in a scenario container, so it runs in the container mode only")
	}
	if findLanguage(run.languages, "python") == nil {
		t.Skip("CONFORMANCE_LANGUAGES does not include python, so this check is skipped")
	}
	python := findLanguage(registeredLanguages, "python")
	if python == nil {
		t.Fatalf("the Python language is not registered")
	}
	s := newScenario(t, python)
	planted := "/home/conformance/fakebin"
	if err := s.WriteFile("conformance", planted+"/peers", []byte("#!/bin/sh\n")); err != nil {
		t.Fatalf("planting a peers command: %v", err)
	}
	if out, err := s.Exec("conformance", "chmod", "0755", planted+"/peers"); err != nil {
		t.Fatalf("making the planted peers command executable: %v: %s", err, out)
	}

	// The unmodified path passes the check, and the planted directory makes the
	// check itself fail.
	clean := &recordingTB{TB: t}
	s.checkPythonSearchPath(clean, "")
	if len(clean.errors) > 0 {
		t.Fatalf("the search-path check failed on the unmodified path: %v", clean.errors)
	}
	broken := &recordingTB{TB: t}
	s.checkPythonSearchPath(broken, planted)
	if len(broken.errors) == 0 {
		t.Fatal("the search-path check passed with a peers command on the driver's path")
	}
	if !strings.Contains(broken.errors[0], "peers") {
		t.Errorf("the search-path check's error = %q, want it to name peers", broken.errors[0])
	}
}

// TestConformanceTypeScriptSearchPath shows the TypeScript search-path check
// itself failing when a line's driver path is given a directory that holds a
// peers command, in one scenario container rather than in the image.
func TestConformanceTypeScriptSearchPath(t *testing.T) {
	if run.mode != modeContainer {
		t.Skip("this check plants a peers command in a scenario container, so it runs in the container mode only")
	}
	if findLanguage(run.languages, "typescript") == nil {
		t.Skip("CONFORMANCE_LANGUAGES does not include typescript, so this check is skipped")
	}
	lang := findLanguage(registeredLanguages, "typescript")
	if lang == nil {
		t.Fatalf("the TypeScript language is not registered")
	}
	lines, err := lang.resolvedLines(modeContainer)
	if err != nil {
		t.Fatalf("preparing the TypeScript runtime lines: %v", err)
	}
	s := newScenario(t, lang.onLine(lines[0]))
	planted := "/home/conformance/fakebin"
	if err := s.WriteFile("conformance", planted+"/peers", []byte("#!/bin/sh\n")); err != nil {
		t.Fatalf("planting a peers command: %v", err)
	}
	if out, err := s.Exec("conformance", "chmod", "0755", planted+"/peers"); err != nil {
		t.Fatalf("making the planted peers command executable: %v: %s", err, out)
	}

	for _, line := range lines {
		line := line
		t.Run(line.name, func(t *testing.T) {
			selection := lang.onLine(line)
			clean := &recordingTB{TB: t}
			s.checkTypeScriptSearchPath(clean, selection, "")
			if len(clean.errors) > 0 {
				t.Fatalf("the search-path check failed on the unmodified path: %v", clean.errors)
			}
			broken := &recordingTB{TB: t}
			s.checkTypeScriptSearchPath(broken, selection, planted)
			if len(broken.errors) == 0 {
				t.Fatal("the search-path check passed with a peers command on the driver's path")
			}
			if !strings.Contains(broken.errors[0], "peers") {
				t.Errorf("the search-path check's error = %q, want it to name peers", broken.errors[0])
			}
		})
	}
}

// testGoBuildInfo shows the Go build-info check accepting a directory with no
// Go-built file and failing on a planted one.
func testGoBuildInfo(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "index.js"), []byte("export const value = 1;\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := checkNoGoBuildInfo("the program directory", dir); err != nil {
		t.Errorf("checkNoGoBuildInfo refused a directory with no Go-built file: %v", err)
	}
	planted := filepath.Join(dir, "peers.node")
	content := append([]byte("ELF\x02\x01\x01\x00"), []byte("\xff Go buildinf:")...)
	if err := os.WriteFile(planted, content, 0o644); err != nil {
		t.Fatal(err)
	}
	err := checkNoGoBuildInfo("the program directory", dir)
	if err == nil {
		t.Fatal("checkNoGoBuildInfo accepted a planted Go-built file")
	}
	if !strings.Contains(err.Error(), "peers.node") || !strings.Contains(err.Error(), "built from Go") {
		t.Errorf("checkNoGoBuildInfo's error = %q, want it to name the planted file and Go", err)
	}
	t.Logf("the Go build-info check refused the planted file: %v", err)

	goDir, err := buildGoDriver(t, buildRequest{mode: run.mode, goos: targetGOOS(run.mode), goarch: runtime.GOARCH})
	if err != nil {
		t.Fatalf("building the Go driver for the real-binary check: %v", err)
	}
	err = checkNoGoBuildInfo("the Go driver's program directory", goDir)
	if err == nil {
		t.Error("checkNoGoBuildInfo accepted the Go driver, a real Go binary")
	} else if !strings.Contains(err.Error(), "go-driver") || !strings.Contains(err.Error(), "built from Go") {
		t.Errorf("checkNoGoBuildInfo's error on the Go driver = %q, want it to name go-driver and Go", err)
	}
}
