package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/wangzw/peers/internal/config"
)

// relayKeyPrompt is written to standard error before a terminal reads the key.
const relayKeyPrompt = "Relay API key: "

// relayKeyLimit is the most input the key sources read.
const relayKeyLimit = 1024

// readTerminalLine reads one line from a terminal; a variable so a test can
// answer without a terminal. readTerminalKey turns echo off around it.
var readTerminalLine = func(r io.Reader) (string, error) {
	line, err := bufio.NewReader(r).ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(line, "\n"), nil
}

// readRelayKey reads and checks a relay API key for --key-file; --key-env
// reads no key. path names a regular file, or "-" reads standard input; a
// terminal writes the prompt and reads without echo, restoring the terminal
// when the context is canceled or the command is interrupted. Every check runs
// before the configuration file is opened for editing.
func (a *app) readRelayKey(ctx context.Context, path string) (string, error) {
	if path == "-" {
		return a.readRelayKeyFromStdin(ctx)
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a regular file", path)
	}
	if info.Mode().Perm()&0o066 != 0 {
		return "", fmt.Errorf("%s can be read or written by other accounts; restrict it with chmod 600 %s and run the command again", path, path)
	}
	return relayKeyFromReader(f, path)
}

func (a *app) readRelayKeyFromStdin(ctx context.Context) (string, error) {
	if f, ok := a.stdin.(*os.File); ok {
		info, err := f.Stat()
		if err != nil {
			return "", err
		}
		if info.Mode().IsRegular() && info.Mode().Perm()&0o066 != 0 {
			return "", errors.New("standard input can be read or written by other accounts; restrict the file it reads with chmod 600 and run the command again")
		}
	}
	if a.deps.terminalInput != nil && a.deps.terminalInput(a.stdin) {
		if _, err := fmt.Fprint(a.stderr, relayKeyPrompt); err != nil {
			return "", err
		}
		line, err := a.readTerminalKey(ctx, a.stdin)
		if err != nil {
			return "", err
		}
		return checkRelayKey(strings.TrimSpace(line), "standard input")
	}
	return relayKeyFromReader(a.stdin, "standard input")
}

// readTerminalKey reads one line without echo. It turns echo off before it
// starts the read, so a context cancellation or SIGINT/SIGTERM always restores
// a terminal whose echo is off rather than racing the read. A context canceled
// before the call leaves the terminal untouched.
func (a *app) readTerminalKey(ctx context.Context, r io.Reader) (string, error) {
	read := a.deps.readTerminalLine
	if read == nil {
		read = readTerminalLine
	}
	f, ok := r.(*os.File)
	if !ok {
		return read(r)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	restore, err := noEcho(int(f.Fd()))
	if err != nil {
		return "", err
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sig)
	type result struct {
		line string
		err  error
	}
	done := make(chan result, 1)
	go func() {
		line, err := read(r)
		done <- result{line: line, err: err}
	}()
	select {
	case res := <-done:
		restore()
		return res.line, res.err
	case <-ctx.Done():
		restore()
		return "", ctx.Err()
	case <-sig:
		restore()
		return "", errors.New("interrupted while reading the relay API key")
	}
}

// relayKeyFromReader reads at most 1 KiB, ignores surrounding whitespace and
// checks that the rest is one relay API key.
func relayKeyFromReader(r io.Reader, label string) (string, error) {
	data, err := io.ReadAll(io.LimitReader(r, relayKeyLimit+1))
	if err != nil {
		return "", err
	}
	if len(data) > relayKeyLimit {
		return "", relayKeyTextError(label)
	}
	return checkRelayKey(strings.TrimSpace(string(data)), label)
}

func checkRelayKey(key, label string) (string, error) {
	if !config.ValidRelayAPIKey(key) {
		return "", relayKeyTextError(label)
	}
	return key, nil
}

func relayKeyTextError(label string) error {
	return fmt.Errorf("%s does not hold a relay API key: a relay API key starts with prk_ and has 56 characters", label)
}

// keyFileForDirError is the refusal of --key-file with --dir: a persistence
// directory stores no relay API key, so the entry must name a variable.
func keyFileForDirError() error {
	return fmt.Errorf("%w; give the key through --key-env <variable> instead of --key-file", config.ErrStoredRelayKey)
}
