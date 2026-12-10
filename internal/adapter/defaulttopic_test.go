package adapter

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/testkit/systemtmp"
)

func defaultTopicsLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func defaultTopicsFailReader(t *testing.T) originReader {
	t.Helper()
	return func(context.Context, string) (string, error) {
		t.Errorf("readOrigin must not be called")
		return "", errors.New("unexpected call")
	}
}

func automaticForTest(ctx context.Context, dir string, brokerAutoJoin bool, readOrigin originReader, log *slog.Logger) []string {
	return lookupDefaultTopics(ctx, dir, readOrigin, log).Automatic(brokerAutoJoin)
}

func sessionForTest(ctx context.Context, dir string, readOrigin originReader, log *slog.Logger) []string {
	return lookupDefaultTopics(ctx, dir, readOrigin, log).Topics
}

func defaultTopicsEqual(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// TestAutomaticTopics checks that automatic joining applies the Broker and
// project switches to the default topics.
func TestAutomaticTopics(t *testing.T) {
	ctx := context.Background()

	t.Run("broker switched automatic joining off", func(t *testing.T) {
		dir := t.TempDir()
		writeProjectFile(t, dir, "topics: [a]\n")
		got := automaticForTest(ctx, dir, false, defaultTopicsFailReader(t), defaultTopicsLogger())
		if !defaultTopicsEqual(got, nil) {
			t.Fatalf("defaultTopics = %v, want none", got)
		}
	})

	t.Run("project file switched automatic joining off", func(t *testing.T) {
		dir := t.TempDir()
		writeProjectFile(t, dir, "auto_join: false\ntopics: [a]\n")
		got := automaticForTest(ctx, dir, true, defaultTopicsFailReader(t), defaultTopicsLogger())
		if !defaultTopicsEqual(got, nil) {
			t.Fatalf("defaultTopics = %v, want none", got)
		}
	})

	t.Run("project file names the topics", func(t *testing.T) {
		dir := t.TempDir()
		writeProjectFile(t, dir, "topics: [a, b]\n")
		got := automaticForTest(ctx, dir, true, defaultTopicsFailReader(t), defaultTopicsLogger())
		if !defaultTopicsEqual(got, []string{"a", "b"}) {
			t.Fatalf("defaultTopics = %v, want [a b]", got)
		}
	})

	t.Run("git origin when no project file exists", func(t *testing.T) {
		dir := t.TempDir()
		readOrigin := func(context.Context, string) (string, error) {
			return "https://github.com/o/r", nil
		}
		got := automaticForTest(ctx, dir, true, readOrigin, defaultTopicsLogger())
		if !defaultTopicsEqual(got, []string{"github.com/o/r"}) {
			t.Fatalf("defaultTopics = %v, want [github.com/o/r]", got)
		}
	})

	t.Run("project file without topics falls through to the origin", func(t *testing.T) {
		dir := t.TempDir()
		writeProjectFile(t, dir, "auto_join: true\n")
		readOrigin := func(context.Context, string) (string, error) {
			return "git@github.com:o/r.git", nil
		}
		got := automaticForTest(ctx, dir, true, readOrigin, defaultTopicsLogger())
		if !defaultTopicsEqual(got, []string{"github.com/o/r"}) {
			t.Fatalf("defaultTopics = %v, want [github.com/o/r]", got)
		}
	})

	t.Run("no git origin", func(t *testing.T) {
		dir := t.TempDir()
		readOrigin := func(context.Context, string) (string, error) {
			return "", errors.New("not a git repository")
		}
		got := automaticForTest(ctx, dir, true, readOrigin, defaultTopicsLogger())
		if !defaultTopicsEqual(got, nil) {
			t.Fatalf("defaultTopics = %v, want none", got)
		}
	})

	t.Run("origin is a local path", func(t *testing.T) {
		dir := t.TempDir()
		readOrigin := func(context.Context, string) (string, error) {
			return "/srv/repo.git", nil
		}
		got := automaticForTest(ctx, dir, true, readOrigin, defaultTopicsLogger())
		if !defaultTopicsEqual(got, nil) {
			t.Fatalf("defaultTopics = %v, want none", got)
		}
	})

	t.Run("invalid project file logs and joins nothing", func(t *testing.T) {
		dir := t.TempDir()
		path := writeProjectFile(t, dir, "topics: x\n")
		var buf bytes.Buffer
		log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		got := automaticForTest(ctx, dir, true, defaultTopicsFailReader(t), log)
		if !defaultTopicsEqual(got, nil) {
			t.Fatalf("defaultTopics = %v, want none", got)
		}
		text := buf.String()
		if !strings.Contains(text, "level=ERROR") {
			t.Fatalf("log = %q, want an error line", text)
		}
		if !strings.Contains(text, path) {
			t.Fatalf("log = %q, want the project file path %q", text, path)
		}
	})
}

// TestNamelessDefaultTopics checks that a nameless topic call still uses the
// project topics or the origin when the project file sets auto_join to false.
func TestNamelessDefaultTopics(t *testing.T) {
	ctx := context.Background()

	t.Run("project auto_join off still names its topics", func(t *testing.T) {
		dir := t.TempDir()
		writeProjectFile(t, dir, "auto_join: false\ntopics: [a, b]\n")
		got := sessionForTest(ctx, dir, defaultTopicsFailReader(t), defaultTopicsLogger())
		if !defaultTopicsEqual(got, []string{"a", "b"}) {
			t.Fatalf("a nameless call got %v, want [a b]", got)
		}
	})

	t.Run("project auto_join off falls through to the origin", func(t *testing.T) {
		dir := t.TempDir()
		writeProjectFile(t, dir, "auto_join: false\n")
		readOrigin := func(context.Context, string) (string, error) {
			return "https://github.com/o/r", nil
		}
		got := sessionForTest(ctx, dir, readOrigin, defaultTopicsLogger())
		if !defaultTopicsEqual(got, []string{"github.com/o/r"}) {
			t.Fatalf("a nameless call got %v, want [github.com/o/r]", got)
		}
	})

	t.Run("project topics are used before the origin", func(t *testing.T) {
		dir := t.TempDir()
		writeProjectFile(t, dir, "topics: [a]\n")
		got := sessionForTest(ctx, dir, defaultTopicsFailReader(t), defaultTopicsLogger())
		if !defaultTopicsEqual(got, []string{"a"}) {
			t.Fatalf("a nameless call got %v, want [a]", got)
		}
	})

	t.Run("invalid project file yields no topic", func(t *testing.T) {
		dir := t.TempDir()
		writeProjectFile(t, dir, "topics: x\n")
		got := sessionForTest(ctx, dir, defaultTopicsFailReader(t), defaultTopicsLogger())
		if !defaultTopicsEqual(got, nil) {
			t.Fatalf("a nameless call got %v, want none", got)
		}
	})

	t.Run("matches automatic joining when both switches are on", func(t *testing.T) {
		dir := t.TempDir()
		writeProjectFile(t, dir, "topics: [a, b]\n")
		auto := automaticForTest(ctx, dir, true, defaultTopicsFailReader(t), defaultTopicsLogger())
		session := sessionForTest(ctx, dir, defaultTopicsFailReader(t), defaultTopicsLogger())
		if !defaultTopicsEqual(auto, session) {
			t.Fatalf("automatic joining got %v, a nameless call got %v, want the same list", auto, session)
		}
	})
}

// TestLookupDefaultTopicsSettled checks that a timed-out or cancelled origin
// lookup stays unsettled while another failure settles the answer.
func TestLookupDefaultTopicsSettled(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		err     error
		settled bool
	}{
		{"timeout", context.DeadlineExceeded, false},
		{"cancelled", context.Canceled, false},
		{"no origin", errors.New("not a git repository"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			readOrigin := func(context.Context, string) (string, error) { return "", tc.err }
			got := lookupDefaultTopics(ctx, dir, readOrigin, defaultTopicsLogger())
			if got.Settled != tc.settled {
				t.Fatalf("settled = %v, want %v", got.Settled, tc.settled)
			}
			if len(got.Topics) != 0 {
				t.Fatalf("topics = %v, want none", got.Topics)
			}
		})
	}
}

// TestDefaultTopicsResultAutomatic checks that Automatic returns the topics only
// when both the Broker and the project file allow automatic joining.
func TestDefaultTopicsResultAutomatic(t *testing.T) {
	topics := []string{"a"}
	for _, tc := range []struct {
		name           string
		result         DefaultTopicsResult
		brokerAutoJoin bool
		want           []string
	}{
		{"both switches on", DefaultTopicsResult{Topics: topics}, true, topics},
		{"broker switch off", DefaultTopicsResult{Topics: topics}, false, nil},
		{"project switch off", DefaultTopicsResult{Topics: topics, AutoJoinOff: true}, true, nil},
		{"both switches off", DefaultTopicsResult{Topics: topics, AutoJoinOff: true}, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.result.Automatic(tc.brokerAutoJoin); !defaultTopicsEqual(got, tc.want) {
				t.Fatalf("Automatic(%v) = %v, want %v", tc.brokerAutoJoin, got, tc.want)
			}
		})
	}
}

func gitOriginGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	full := append([]string{"-C", dir}, args...)
	cmd := exec.Command("git", full...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

// TestGitOrigin checks that gitOrigin reads the origin from a subdirectory and
// fails outside a repository without reading the global configuration.
func TestGitOrigin(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	ctx := context.Background()

	repo := t.TempDir()
	gitOriginGit(t, repo, "init")
	gitOriginGit(t, repo, "remote", "add", "origin", "git@h:o/r.git")
	sub := filepath.Join(repo, "a", "b")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatalf("create %s: %v", sub, err)
	}
	got, err := gitOrigin(ctx, sub)
	if err != nil {
		t.Fatalf("gitOrigin in a subdirectory: %v", err)
	}
	if got != "git@h:o/r.git" {
		t.Fatalf("gitOrigin = %q, want %q", got, "git@h:o/r.git")
	}

	notRepo := systemtmp.Dir(t)
	if _, err := gitOrigin(ctx, notRepo); err == nil {
		t.Fatal("gitOrigin outside a repository must fail")
	}

	global := filepath.Join(t.TempDir(), "gitconfig")
	if err := os.WriteFile(global, []byte("[remote \"origin\"]\n\turl = x\n"), 0o644); err != nil {
		t.Fatalf("write global config: %v", err)
	}
	t.Setenv("GIT_CONFIG_GLOBAL", global)
	if _, err := gitOrigin(ctx, notRepo); err == nil {
		t.Fatal("gitOrigin must not read remote.origin.url from the global config")
	}
}

// writeFakeGit replaces PATH with a directory that contains only the fake git.
func writeFakeGit(t *testing.T, body string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "git")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatalf("writing the fake git: %v", err)
	}
	t.Setenv("PATH", dir)
}

// TestGitOriginFailsWithoutStderr returns the git exit status and the directory
// when git prints nothing on standard error.
func TestGitOriginFailsWithoutStderr(t *testing.T) {
	dir := t.TempDir()
	writeFakeGit(t, "exit 1\n")
	_, err := gitOrigin(context.Background(), dir)
	if err == nil {
		t.Fatal("gitOrigin succeeded although git failed")
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("gitOrigin error = %v, want an exec exit status of 1", err)
	}
	if !strings.Contains(err.Error(), dir) {
		t.Fatalf("gitOrigin error = %v, want it to name %s", err, dir)
	}
	if !strings.HasSuffix(err.Error(), ": exit status 1") {
		t.Fatalf("gitOrigin error = %v, want the bare exit status without stderr text", err)
	}
}

// TestGitOriginRejectsEmptyURL reports an empty remote.origin.url.
func TestGitOriginRejectsEmptyURL(t *testing.T) {
	writeFakeGit(t, "exit 0\n")
	_, err := gitOrigin(context.Background(), t.TempDir())
	if err == nil || !strings.Contains(err.Error(), "empty remote.origin.url") {
		t.Fatalf("gitOrigin error = %v, want the empty URL failure", err)
	}
}

// TestLookupDefaultTopicsNilLogger checks a default topic from a usable origin and
// a settled empty result without one, with the default logger.
func TestLookupDefaultTopicsNilLogger(t *testing.T) {
	dir := t.TempDir()
	got := lookupDefaultTopics(context.Background(), dir,
		func(context.Context, string) (string, error) {
			return "https://github.com/acme/repo.git", nil
		}, nil)
	if !got.Settled || len(got.Topics) != 1 || got.Topics[0] != "github.com/acme/repo" || got.AutoJoinOff {
		t.Fatalf("lookupDefaultTopics(origin) = %+v, want the topic github.com/acme/repo", got)
	}

	got = lookupDefaultTopics(context.Background(), dir,
		func(context.Context, string) (string, error) { return "", errors.New("no origin") }, nil)
	if !got.Settled || len(got.Topics) != 0 || got.AutoJoinOff {
		t.Fatalf("lookupDefaultTopics(no origin) = %+v, want a settled empty result", got)
	}
}
