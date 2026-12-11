package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	ccsock "github.com/PeterSR/claude-code-socket-transport"
)

func init() {
	register("sendframe", cmdSendframe)
}

func cmdSendframe(args []string) error {
	return runSendframe(args, os.Stdout, os.Stdin)
}

// sendframeResult is what sendframe prints: the writer's own pid and ppid, so a
// probe can compare them with the origin pid a session records for the frame,
// and the send's outcome. The child token is never part of it.
type sendframeResult struct {
	PID    int    `json:"pid"`
	PPID   int    `json:"ppid"`
	OK     bool   `json:"ok"`
	MsgID  string `json:"msg_id"`
	Error  string `json:"error,omitempty"`
	Depth  int    `json:"depth"`
	Socket string `json:"socket"`
}

// runSendframe writes one frame into an inbox socket, presenting an auth token
// only when the caller names one, so a probe can place a writer outside the
// session's process tree or beyond the ancestry it verifies. The token is read
// from a file or standard input or the named environment variable and never
// printed: the output carries the writer's pid and the send's outcome alone.
func runSendframe(args []string, stdout io.Writer, stdin io.Reader) error {
	fs := flag.NewFlagSet("sendframe", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	socket := fs.String("socket", "", "inbox socket path to write into")
	body := fs.String("body", "", "message body")
	fromName := fs.String("from-name", "", "sender name shown to the session")
	tokenFile := fs.String("token-file", "", "file holding the child token")
	tokenStdin := fs.Bool("token-stdin", false, "read the child token from standard input")
	tokenEnv := fs.String("token-env", "", "environment variable holding the child token")
	noAuth := fs.Bool("no-auth", false, "send no auth line")
	pidFile := fs.String("pid-file", "", "file to write the writer's pid into")
	depth := fs.Int("depth", 0, "process-tree depth the caller built, recorded for the evidence")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if *socket == "" {
		return errors.New("sendframe requires --socket")
	}
	if *body == "" {
		return errors.New("sendframe requires --body")
	}
	auth := 0
	if *tokenFile != "" {
		auth++
	}
	if *tokenStdin {
		auth++
	}
	if *tokenEnv != "" {
		auth++
	}
	if *noAuth {
		auth++
	}
	if auth != 1 {
		return errors.New("sendframe needs exactly one of --token-file, --token-stdin, --token-env and --no-auth")
	}

	var token string
	result := sendframeResult{
		PID:    os.Getpid(),
		PPID:   os.Getppid(),
		Depth:  *depth,
		Socket: *socket,
	}
	// The pid file is written before the token is resolved, so a probe learns
	// the writer's pid even when the named variable holds no token and the send
	// is abandoned.
	if *pidFile != "" {
		if err := os.WriteFile(*pidFile, []byte(fmt.Sprintf("%d\n", result.PID)), 0o600); err != nil {
			return fmt.Errorf("writing the pid file: %w", err)
		}
	}

	switch {
	case *noAuth:
	case *tokenFile != "":
		raw, err := os.ReadFile(*tokenFile)
		if err != nil {
			return fmt.Errorf("reading the token file: %w", err)
		}
		token = strings.TrimRight(string(raw), "\r\n")
	case *tokenStdin:
		raw, err := io.ReadAll(stdin)
		if err != nil {
			return fmt.Errorf("reading the token from standard input: %w", err)
		}
		token = strings.TrimRight(string(raw), "\r\n")
	case *tokenEnv != "":
		token = os.Getenv(*tokenEnv)
		if token == "" {
			return fmt.Errorf("the environment variable %s holds no token", *tokenEnv)
		}
	}

	client := &ccsock.Client{Timeout: 15 * time.Second}
	if *noAuth {
		client.NoAuth = true
	} else {
		client.Token = token
	}
	msgID, err := client.SendToSocket(context.Background(), *socket, ccsock.Message{
		Text:     *body,
		FromName: *fromName,
	})
	if err != nil {
		result.Error = err.Error()
	} else {
		result.OK = true
		result.MsgID = msgID
	}
	data, marshalErr := json.Marshal(result)
	if marshalErr != nil {
		return fmt.Errorf("encoding the result: %w", marshalErr)
	}
	if _, writeErr := fmt.Fprintln(stdout, string(data)); writeErr != nil {
		return writeErr
	}
	if err != nil {
		return fmt.Errorf("writing the frame: %w", err)
	}
	return nil
}
