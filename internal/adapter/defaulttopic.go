package adapter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"strings"
	"time"
)

const gitOriginTimeout = 5 * time.Second

type originReader func(ctx context.Context, dir string) (string, error)

// gitOrigin reads the local remote.origin.url; --local keeps a global one out of
// the result.
func gitOrigin(ctx context.Context, dir string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, gitOriginTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, "git", "-C", dir, "config", "--local", "--get", "remote.origin.url")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		detail := ctx.Err()
		if detail == nil {
			if text := strings.TrimSpace(stderr.String()); text != "" {
				detail = fmt.Errorf("%w: %s", err, text)
			} else {
				detail = err
			}
		}
		return "", fmt.Errorf("cannot read the git origin in %s: %w", dir, detail)
	}
	url := strings.TrimSpace(stdout.String())
	if url == "" {
		return "", fmt.Errorf("cannot read the git origin in %s: empty remote.origin.url", dir)
	}
	return url, nil
}

// DefaultTopicsResult is the default topic list of a working directory and the
// switches automatic joining obeys.
type DefaultTopicsResult struct {
	// Topics is the default topics of the directory; empty when none.
	Topics []string
	// AutoJoinOff reports that the project configuration file found sets
	// auto_join to false.
	AutoJoinOff bool
	// Settled is false when a transient failure, such as a git timeout, left the
	// answer undecided; such a result must not be cached.
	Settled bool
}

// Automatic returns Topics when brokerAutoJoin is true and AutoJoinOff is false,
// nil otherwise.
func (r DefaultTopicsResult) Automatic(brokerAutoJoin bool) []string {
	if !brokerAutoJoin || r.AutoJoinOff {
		return nil
	}
	return r.Topics
}

// DefaultTopics returns the default topics of dir and whether the project
// configuration file turns automatic joining off. log receives the warnings of
// "Project Configuration File"; nil means slog.Default().
func DefaultTopics(ctx context.Context, dir string, log *slog.Logger) DefaultTopicsResult {
	return lookupDefaultTopics(ctx, dir, gitOrigin, log)
}

func lookupDefaultTopics(ctx context.Context, dir string, readOrigin originReader, log *slog.Logger) DefaultTopicsResult {
	if log == nil {
		log = slog.Default()
	}
	cfg, found, err := findProjectConfigLogged(dir, log)
	if err != nil {
		log.Error("cannot read the project configuration; not joining any default topic",
			"path", cfg.Path, "error", err)
		return DefaultTopicsResult{Settled: true}
	}
	out := DefaultTopicsResult{AutoJoinOff: found && !cfg.AutoJoin}
	if found && len(cfg.Topics) > 0 {
		out.Topics = cfg.Topics
		out.Settled = true
		return out
	}

	raw, err := readOrigin(ctx, dir)
	if err != nil {
		log.Debug("no usable git origin; not joining a default topic", "dir", dir, "error", err)
		out.Settled = !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled)
		return out
	}
	topic, ok := normalizeRemote(raw)
	if !ok {
		log.Debug("the git origin does not name a remote repository; not joining a default topic",
			"dir", dir, "origin", raw)
		out.Settled = true
		return out
	}
	out.Topics = []string{topic}
	out.Settled = true
	return out
}
