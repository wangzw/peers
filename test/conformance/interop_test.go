//go:build conformance

package conformance

import (
	"fmt"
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
		if s.Mode() == modeContainer && (senderLang.name == "python" || receiverLang.name == "python") {
			s.checkPythonSearchPath(t, "")
		}
		s.StartBroker(brokerOptions{})

		sender := startAgent(t, s, senderLang, "sender", "accept", []string{"interop"})
		receiver := startAgent(t, s, receiverLang, "receiver", "accept", []string{"interop"})
		senderAddress := sender.Do(lineproto.Command{Cmd: "state", ID: "sender-state"}).Address
		address := receiver.Do(lineproto.Command{Cmd: "state", ID: "receiver-state"}).Address
		if address == "" || senderAddress == "" {
			t.Fatalf("a driver has no address")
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
