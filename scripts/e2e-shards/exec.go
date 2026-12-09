package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// execOptions holds what runShards needs: the shard names in table order, how
// many may run at once, the parent of each shard's COVER_DIR, the command run
// once per shard with the values appended, where the report goes, and the
// channel whose first value or close stops the run. A value names the signal
// sent to the running shards; a close sends SIGTERM. A nil stop channel never
// stops the run.
type execOptions struct {
	names    []string
	jobs     int
	coverDir string
	command  []string
	out      io.Writer
	stop     <-chan os.Signal
}

// shardNames returns the table's shard names in table order.
func shardNames(shards []shard) []string {
	names := make([]string, len(shards))
	for i, s := range shards {
		names[i] = s.name
	}
	return names
}

// validateExec reports why the -exec flags cannot start a run, or nil.
func validateExec(jobs int, coverDir string, command []string) error {
	if jobs < 1 {
		return fmt.Errorf("-jobs must be a positive integer, not %d", jobs)
	}
	if coverDir != "" && !filepath.IsAbs(coverDir) {
		return fmt.Errorf("-cover-dir must name an absolute path, not %q", coverDir)
	}
	if len(command) == 0 {
		return fmt.Errorf("a command is required after --")
	}
	return nil
}

// runShards runs the command once per shard name, at most jobs at a time, and
// returns 1 when any shard failed or the run was stopped early. Each shard's
// combined output is held in memory and printed whole when the shard ends, so
// two shards' output never interleave.
//
// The stop channel is read again while the shards are waited for, so a signal
// that arrives after the last shard started still reaches the running shards
// instead of waiting behind them.
func runShards(o execOptions) int {
	_, _ = fmt.Fprintf(o.out, "e2e-shards: running %d shards, at most %d at once\n", len(o.names), o.jobs)

	sig := &signaler{sig: syscall.SIGTERM, pids: map[int]bool{}}
	var outMu sync.Mutex
	results := make([]shardResult, len(o.names))
	sem := make(chan struct{}, o.jobs)
	var wg sync.WaitGroup

	stopped := false
	started := 0
	for i, name := range o.names {
		select {
		case s, ok := <-o.stop:
			stopped = true
			sig.fire(receivedSignal(s, ok))
		case sem <- struct{}{}:
		}
		if stopped {
			break
		}
		// A slot and the stop channel can become ready together; check again
		// under the slot so no shard starts once the run has stopped.
		select {
		case s, ok := <-o.stop:
			stopped = true
			sig.fire(receivedSignal(s, ok))
			<-sem
		default:
		}
		if stopped {
			break
		}
		wg.Add(1)
		started++
		go func(i int, name string) {
			defer wg.Done()
			defer func() { <-sem }()
			results[i] = runShard(o, name, sig, &outMu)
		}(i, name)
	}
	// With every shard running, a signal would otherwise wait behind wg.Wait
	// until the shards ended by themselves.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case s, ok := <-o.stop:
		stopped = true
		sig.fire(receivedSignal(s, ok))
		<-done
	}

	status := 0
	for _, r := range results {
		if r.name == "" {
			continue
		}
		state := "ok"
		if !r.ok {
			state = "FAIL"
			status = 1
		}
		_, _ = fmt.Fprintf(o.out, "e2e-shards: summary %s %s %gs\n", r.name, state, r.wall.Seconds())
	}
	if stopped {
		status = 1
		if started < len(o.names) {
			_, _ = fmt.Fprintln(o.out, "e2e-shards: stopped by signal before every shard ran")
		} else {
			_, _ = fmt.Fprintln(o.out, "e2e-shards: stopped by signal")
		}
	}
	return status
}

// receivedSignal returns the signal a stop channel value names, or SIGTERM
// when the channel was closed rather than sent a value.
func receivedSignal(s os.Signal, ok bool) syscall.Signal {
	if ok {
		if v, ok := s.(syscall.Signal); ok {
			return v
		}
	}
	return syscall.SIGTERM
}

// signaler sends one signal to the process group of every child running when
// the run stops, and to every child that starts after it.
type signaler struct {
	mu    sync.Mutex
	sig   syscall.Signal
	fired bool
	pids  map[int]bool
}

func (s *signaler) fire(sig syscall.Signal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fired {
		return
	}
	s.fired = true
	s.sig = sig
	for pid := range s.pids {
		sendGroupSignal(pid, s.sig)
	}
}

func (s *signaler) add(pid int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fired {
		sendGroupSignal(pid, s.sig)
		return
	}
	s.pids[pid] = true
}

// sendGroupSignal sends sig to the process group led by pid, so the child make
// and everything it started, the go test binary and the e2e cleanup trap among
// them, stop together. procsig.SendSignal refuses the negative pid a group
// signal needs, so this is the direct call its exemption marker covers.
func sendGroupSignal(pid int, sig syscall.Signal) {
	if pid <= 1 {
		return
	}
	//procsig:allow signals the shard's process group so its children stop with it
	_ = syscall.Kill(-pid, sig)
}

func (s *signaler) remove(pid int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.pids, pid)
}

type shardResult struct {
	name string
	ok   bool
	wall time.Duration
}

// runShard starts one shard's command and waits for it. Its output is printed
// whole, after its end line, under outMu.
func runShard(o execOptions, name string, sig *signaler, outMu *sync.Mutex) shardResult {
	start := time.Now()
	var buf bytes.Buffer
	cmd := exec.Command(o.command[0], o.command[1:]...)
	cmd.Env = shardEnv(name, o.coverDir)
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	// Its own process group, so a stop signals the whole shard rather than
	// only the child make.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	outMu.Lock()
	_, _ = fmt.Fprintf(o.out, "e2e-shards: start %s\n", name)
	outMu.Unlock()

	if err := cmd.Start(); err != nil {
		_, _ = fmt.Fprintf(&buf, "e2e-shards: %s: %v\n", name, err)
		return finishShard(o, name, start, false, &buf, outMu)
	}
	sig.add(cmd.Process.Pid)
	err := cmd.Wait()
	sig.remove(cmd.Process.Pid)
	if err != nil {
		_, _ = fmt.Fprintf(&buf, "e2e-shards: %s: %v\n", name, err)
	}
	return finishShard(o, name, start, err == nil, &buf, outMu)
}

// finishShard prints a shard's end line and the whole of its output as one
// block, so no other shard's output can appear inside it.
func finishShard(o execOptions, name string, start time.Time, ok bool, buf *bytes.Buffer, outMu *sync.Mutex) shardResult {
	wall := time.Since(start)
	state := "ok"
	if !ok {
		state = "FAIL"
	}
	outMu.Lock()
	defer outMu.Unlock()
	_, _ = fmt.Fprintf(o.out, "e2e-shards: end %s %s %gs\n", name, state, wall.Seconds())
	if buf.Len() > 0 {
		if _, err := o.out.Write(buf.Bytes()); err == nil && buf.Bytes()[buf.Len()-1] != '\n' {
			_, _ = fmt.Fprintln(o.out)
		}
	}
	return shardResult{name: name, ok: ok, wall: wall}
}

// shardEnv returns the environment for one shard's command: the tool's
// environment with E2E_SHARD, SYSTEMD_REBUILD_LEDGER, COVER_DIR and
// E2E_ARTIFACTS set for the shard. An inherited value of any of the four is
// dropped, so only -cover-dir decides a shard's COVER_DIR and a shard never
// appends to the systemd rebuild ledger several shards would share.
func shardEnv(name, coverDir string) []string {
	vars := map[string]string{
		"E2E_SHARD":              name,
		"SYSTEMD_REBUILD_LEDGER": "/dev/null",
	}
	if coverDir != "" {
		vars["COVER_DIR"] = filepath.Join(coverDir, name)
	}
	if artifacts := os.Getenv("E2E_ARTIFACTS"); artifacts != "" {
		vars["E2E_ARTIFACTS"] = filepath.Join(artifacts, name)
	}
	controlled := map[string]bool{
		"E2E_SHARD":              true,
		"SYSTEMD_REBUILD_LEDGER": true,
		"COVER_DIR":              true,
		"E2E_ARTIFACTS":          true,
	}
	env := make([]string, 0, len(os.Environ())+len(vars))
	for _, kv := range os.Environ() {
		k, v, _ := strings.Cut(kv, "=")
		if controlled[k] {
			continue
		}
		// GNU make passes the command-line variables it received to its
		// children through MAKEFLAGS and MAKEOVERRIDES, and a command-line
		// variable beats the environment, so one there would override the
		// per-shard value set below.
		if k == "MAKEFLAGS" || k == "MAKEOVERRIDES" {
			kv = k + "=" + stripMakeOverrides(v, controlled)
		}
		env = append(env, kv)
	}
	keys := make([]string, 0, len(vars))
	for k := range vars {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		env = append(env, k+"="+vars[k])
	}
	return env
}

// stripMakeOverrides removes from a make flag string every assignment to a
// name in names, keeping the flags and the other assignments.
func stripMakeOverrides(value string, names map[string]bool) string {
	fields := strings.Fields(value)
	kept := make([]string, 0, len(fields))
	for _, f := range fields {
		if name, _, ok := strings.Cut(f, "="); ok && names[name] {
			continue
		}
		kept = append(kept, f)
	}
	return strings.Join(kept, " ")
}
