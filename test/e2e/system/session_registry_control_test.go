//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// req088RecordTB records a failure instead of ending the test, so a test can
// drive req088AssertConfigOpen with an input that must be rejected.
type req088RecordTB struct {
	failed bool
	reason string
}

func (r *req088RecordTB) Helper() {}

func (r *req088RecordTB) Fatalf(format string, args ...any) {
	r.failed = true
	r.reason = fmt.Sprintf(format, args...)
}

func TestREQ088AssertConfigOpen(t *testing.T) {
	const config = "/etc/peers/config.yaml"
	writeTrace := func(t *testing.T, lines ...string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "trace")
		body := ""
		for _, line := range lines {
			body += line + "\n"
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatalf("writing the trace: %v", err)
		}
		return path
	}

	t.Run("a successful lstat does not satisfy the control", func(t *testing.T) {
		trace := writeTrace(t, `lstat("/etc/peers/config.yaml", {st_mode=S_IFREG|0600, st_size=30, ...}) = 0`)
		got := &req088RecordTB{}
		req088AssertConfigOpen(got, trace, config)
		if !got.failed {
			t.Fatal("a successful lstat satisfied the control")
		}
	})

	t.Run("a successful openat split over two lines satisfies the control", func(t *testing.T) {
		trace := writeTrace(t,
			`1234 openat(AT_FDCWD, "/etc/peers/config.yaml", O_RDONLY|O_CLOEXEC <unfinished ...>`,
			`1234 <... openat resumed>) = 4 <0.000120>`)
		got := &req088RecordTB{}
		req088AssertConfigOpen(got, trace, config)
		if got.failed {
			t.Fatalf("a split openat did not satisfy the control: %s", got.reason)
		}
	})

	t.Run("a successful openat satisfies the control", func(t *testing.T) {
		trace := writeTrace(t, `openat(AT_FDCWD, "/etc/peers/config.yaml", O_RDONLY) = 3`)
		got := &req088RecordTB{}
		req088AssertConfigOpen(got, trace, config)
		if got.failed {
			t.Fatalf("a successful openat did not satisfy the control: %s", got.reason)
		}
	})

	t.Run("a split open that fails does not satisfy the control", func(t *testing.T) {
		trace := writeTrace(t,
			`1234 openat(AT_FDCWD, "/etc/peers/config.yaml", O_RDONLY|O_CLOEXEC <unfinished ...>`,
			`1234 <... openat resumed>) = -1 ENOENT (No such file or directory)`)
		got := &req088RecordTB{}
		req088AssertConfigOpen(got, trace, config)
		if !got.failed {
			t.Fatal("a split open that failed satisfied the control")
		}
	})

	t.Run("a later split success for another file does not complete a failed config open", func(t *testing.T) {
		trace := writeTrace(t,
			`1234 openat(AT_FDCWD, "/etc/peers/config.yaml", O_RDONLY|O_CLOEXEC <unfinished ...>`,
			`1234 <... openat resumed>) = -1 ENOENT (No such file or directory)`,
			`1234 openat(AT_FDCWD, "/etc/peers/other.yaml", O_RDONLY|O_CLOEXEC <unfinished ...>`,
			`1234 <... openat resumed>) = 4 <0.000120>`)
		got := &req088RecordTB{}
		req088AssertConfigOpen(got, trace, config)
		if !got.failed {
			t.Fatal("a later successful open of another file satisfied the control")
		}
	})

	t.Run("a successful open of a suffixed path does not satisfy the control", func(t *testing.T) {
		trace := writeTrace(t, `openat(AT_FDCWD, "/etc/peers/config.yaml.bak", O_RDONLY) = 3`)
		got := &req088RecordTB{}
		req088AssertConfigOpen(got, trace, config)
		if !got.failed {
			t.Fatal("a successful open of a suffixed path satisfied the control")
		}
	})
}
