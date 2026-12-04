package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func init() {
	register("sigstub", cmdSigstub)
}

type sigstubEvent struct {
	Event         string  `json:"event"`
	PID           int     `json:"pid,omitempty"`
	PPID          int     `json:"ppid,omitempty"`
	MessagingSock *string `json:"messaging_socket,omitempty"`
	Sig           string  `json:"sig,omitempty"`
	TMonNs        int64   `json:"t_mono_ns"`
	TWallNs       int64   `json:"t_wall_ns"`
}

// eventLog appends complete JSON lines without buffering, so a parent reading
// the file mid-run sees every event; its mutex keeps events from different
// goroutines from interleaving.
type eventLog struct {
	mu sync.Mutex
	f  *os.File
	t0 time.Time
}

// write appends an event with its wall-clock time, which a probe compares
// with its own clock to place the stub's disappearance among the events.
func (l *eventLog) write(ev sigstubEvent) error {
	if ev.TWallNs == 0 {
		ev.TWallNs = time.Now().UnixNano()
	}
	b, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	_, err = l.f.Write(b)
	return err
}

func (l *eventLog) sinceStart() int64 {
	return time.Since(l.t0).Nanoseconds()
}

func cmdSigstub(args []string) error {
	fs := flag.NewFlagSet("sigstub", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	logPath := fs.String("log", "", "path to the JSON-lines event log")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *logPath == "" {
		return errors.New("sigstub requires --log")
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return serveSigstub(*logPath)
}

// serveSigstub logs every signal in sigstubSignals and never returns normally;
// the probe ends it with SIGKILL. A stub that vanishes without an exit event is
// consistent with SIGKILL; only a trace's "killed by" line proves it.
func serveSigstub(logPath string) error {
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	log := &eventLog{f: f, t0: time.Now()}
	// A return by itself leaves an exit event; SIGKILL and SIGSTOP cannot be
	// caught, so those endings leave the log without one.
	defer func() {
		_ = log.write(sigstubEvent{Event: "exit", TMonNs: log.sinceStart()})
	}()

	// Install the handlers and start the drain before announcing the start, so a
	// probe that signals as soon as the start line appears does not hit the
	// default action or a full channel. The buffer holds every signal of one
	// shutdown sequence.
	sigCh := make(chan os.Signal, len(sigstubSignals()))
	signal.Notify(sigCh, sigstubSignals()...)
	defer signal.Stop(sigCh)

	go func() {
		for sig := range sigCh {
			_ = log.write(sigstubEvent{
				Event:  "signal",
				Sig:    signalName(sig),
				TMonNs: log.sinceStart(),
			})
		}
	}()

	sock := os.Getenv("CLAUDE_CODE_MESSAGING_SOCKET")
	if err := log.write(sigstubEvent{
		Event:         "start",
		PID:           os.Getpid(),
		PPID:          os.Getppid(),
		MessagingSock: &sock,
	}); err != nil {
		return err
	}

	server := mcp.NewServer(&mcp.Implementation{Name: "sigstub", Version: "0"}, nil)
	mcp.AddTool[any, any](
		server,
		&mcp.Tool{Name: "ping", Description: "Reply with pong."},
		func(context.Context, *mcp.CallToolRequest, any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: "pong"}},
			}, nil, nil
		},
	)

	// Run returns when stdin closes or the transport fails; the stub stays alive
	// afterwards to see whether Claude Code signals once the session is gone.
	_ = server.Run(context.Background(), &mcp.StdioTransport{})
	if err := log.write(sigstubEvent{
		Event:  "stdin-eof",
		TMonNs: log.sinceStart(),
	}); err != nil {
		return err
	}

	select {}
}

// sigstubSignals is the set of catchable signals sigstub records; each
// platform's file adds the signals only its OS defines. SIGURG is left out:
// the Go runtime sends it to itself to preempt a goroutine, so it never reaches
// a probe and would only crowd the channel, where a full channel makes the
// signal package drop an externally sent signal. SIGKILL and SIGSTOP cannot be
// caught.
func sigstubSignals() []os.Signal {
	sigs := []os.Signal{
		syscall.SIGHUP, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGILL,
		syscall.SIGTRAP, syscall.SIGABRT, syscall.SIGBUS, syscall.SIGFPE,
		syscall.SIGUSR1, syscall.SIGSEGV, syscall.SIGUSR2, syscall.SIGPIPE,
		syscall.SIGALRM, syscall.SIGTERM, syscall.SIGCHLD, syscall.SIGCONT,
		syscall.SIGTSTP, syscall.SIGTTIN, syscall.SIGTTOU, syscall.SIGXCPU,
		syscall.SIGXFSZ, syscall.SIGVTALRM, syscall.SIGPROF, syscall.SIGWINCH,
		syscall.SIGIO, syscall.SIGSYS,
	}
	return append(sigs, sigstubPlatformSignals()...)
}

func signalName(sig os.Signal) string {
	switch sig {
	case syscall.SIGHUP:
		return "SIGHUP"
	case syscall.SIGINT:
		return "SIGINT"
	case syscall.SIGQUIT:
		return "SIGQUIT"
	case syscall.SIGILL:
		return "SIGILL"
	case syscall.SIGTRAP:
		return "SIGTRAP"
	case syscall.SIGABRT:
		return "SIGABRT"
	case syscall.SIGBUS:
		return "SIGBUS"
	case syscall.SIGFPE:
		return "SIGFPE"
	case syscall.SIGUSR1:
		return "SIGUSR1"
	case syscall.SIGSEGV:
		return "SIGSEGV"
	case syscall.SIGUSR2:
		return "SIGUSR2"
	case syscall.SIGPIPE:
		return "SIGPIPE"
	case syscall.SIGALRM:
		return "SIGALRM"
	case syscall.SIGTERM:
		return "SIGTERM"
	case syscall.SIGCHLD:
		return "SIGCHLD"
	case syscall.SIGCONT:
		return "SIGCONT"
	case syscall.SIGTSTP:
		return "SIGTSTP"
	case syscall.SIGTTIN:
		return "SIGTTIN"
	case syscall.SIGTTOU:
		return "SIGTTOU"
	case syscall.SIGURG:
		return "SIGURG"
	case syscall.SIGXCPU:
		return "SIGXCPU"
	case syscall.SIGXFSZ:
		return "SIGXFSZ"
	case syscall.SIGVTALRM:
		return "SIGVTALRM"
	case syscall.SIGPROF:
		return "SIGPROF"
	case syscall.SIGWINCH:
		return "SIGWINCH"
	case syscall.SIGIO:
		return "SIGIO"
	case syscall.SIGSYS:
		return "SIGSYS"
	default:
		return sig.String()
	}
}
