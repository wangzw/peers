package node

// Probe for issue #221, on the probe branch only and never merged. It measures
// how a forwarder reset shows on the peer's next operation, for every forwarder
// test that asserts a reset with one write or one read right after ResetConns.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"syscall"
	"testing"
	"time"
)

const (
	probe221Rounds = 2000
	probe221Window = 5 * time.Second
)

// probe221ErrKey names an operation's error in the printed counts.
func probe221ErrKey(err error) string {
	switch {
	case err == nil:
		return "nil"
	case errors.Is(err, syscall.EPIPE):
		return "EPIPE"
	case errors.Is(err, syscall.ECONNRESET):
		return "ECONNRESET"
	case errors.Is(err, io.EOF):
		return "EOF"
	case errors.Is(err, os.ErrDeadlineExceeded):
		return "timeout"
	default:
		return err.Error()
	}
}

func probe221CloseForwarder(f *Forwarder) {
	done := make(chan struct{})
	go func() { _ = f.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
}

// probe221Upstream opens a loopback listener and hands every accepted
// connection to the caller on a buffered channel.
func probe221Upstream() (net.Listener, <-chan net.Conn, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	accepted := make(chan net.Conn, 2)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			accepted <- conn
		}
	}()
	return listener, accepted, nil
}

func probe221Accept(accepted <-chan net.Conn) (net.Conn, error) {
	select {
	case conn := <-accepted:
		return conn, nil
	case <-time.After(probe221Window):
		return nil, errors.New("timed out waiting for the upstream to accept")
	}
}

// probe221ReadReset reads one byte from conn after t0 and reports the outcome
// and how long the read took. A reset read returns ECONNRESET.
func probe221ReadReset(conn net.Conn, deadline time.Time) (string, time.Duration) {
	start := time.Now()
	_ = conn.SetReadDeadline(deadline)
	buf := make([]byte, 1)
	n, err := conn.Read(buf)
	delay := time.Since(start)
	if n != 0 {
		return "data", delay
	}
	return probe221ErrKey(err), delay
}

// probe221WriteRound is one run of the half-closed scenario.
type probe221WriteRound struct {
	setupErr     error
	downRead     string
	firstWriteAt time.Duration
	firstWrite   error
	failErr      error
	writes       int
	delay        time.Duration
}

// probe221HalfClosedRound runs TestForwarderResetConnsHalfClosed's scenario
// once. It then writes one byte to the upstream; when that write succeeds it
// keeps writing one byte every millisecond until a write fails or the window
// ends. A round with failErr nil and setupErr nil never saw a failing write.
func probe221HalfClosedRound() probe221WriteRound {
	var r probe221WriteRound
	listener, accepted, err := probe221Upstream()
	if err != nil {
		r.setupErr = err
		return r
	}
	defer listener.Close()
	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: listener.Addr().String()})
	if err != nil {
		r.setupErr = err
		return r
	}
	defer probe221CloseForwarder(f)

	downRaw, err := net.Dial("tcp", f.Addr())
	if err != nil {
		r.setupErr = err
		return r
	}
	down := downRaw.(*net.TCPConn)
	defer down.Close()
	up, err := probe221Accept(accepted)
	if err != nil {
		r.setupErr = err
		return r
	}
	defer up.Close()

	buf := make([]byte, 1)
	if _, err := down.Write([]byte("x")); err != nil {
		r.setupErr = err
		return r
	}
	_ = up.SetReadDeadline(time.Now().Add(probe221Window))
	if _, err := io.ReadFull(up, buf); err != nil {
		r.setupErr = fmt.Errorf("reading the forwarded byte: %w", err)
		return r
	}
	if err := down.CloseWrite(); err != nil {
		r.setupErr = err
		return r
	}
	_ = up.SetReadDeadline(time.Now().Add(probe221Window))
	if n, err := up.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		r.setupErr = fmt.Errorf("upstream read after the half-close = (%d, %v), want (0, EOF)", n, err)
		return r
	}
	if got := f.ResetConns(); got != 1 {
		r.setupErr = fmt.Errorf("ResetConns() = %d, want 1", got)
		return r
	}
	t0 := time.Now()

	r.downRead, _ = probe221ReadReset(down, t0.Add(probe221Window))

	_ = up.SetWriteDeadline(time.Now().Add(time.Second))
	_, err = up.Write([]byte("x"))
	r.writes = 1
	r.firstWriteAt = time.Since(t0)
	if err != nil {
		r.firstWrite = err
		r.failErr = err
		r.delay = time.Since(t0)
		return r
	}
	deadline := time.Now().Add(probe221Window)
	for {
		time.Sleep(time.Millisecond)
		if time.Now().After(deadline) {
			return r
		}
		_ = up.SetWriteDeadline(time.Now().Add(time.Second))
		_, err = up.Write([]byte("x"))
		r.writes++
		if err != nil {
			r.failErr = err
			r.delay = time.Since(t0)
			return r
		}
	}
}

type probe221WriteStats struct {
	rounds         int
	setupFails     int
	firstFailed    int
	firstSucceeded int
	neverFailed    int
	firstErrs      map[string]int
	failErrs       map[string]int
	downReads      map[string]int
	delays         []time.Duration
	writeCounts    []int
	firstWriteAt   []time.Duration
}

func newProbe221WriteStats() *probe221WriteStats {
	return &probe221WriteStats{
		firstErrs: map[string]int{},
		failErrs:  map[string]int{},
		downReads: map[string]int{},
	}
}

func (s *probe221WriteStats) add(r probe221WriteRound) {
	s.rounds++
	if r.setupErr != nil {
		s.setupFails++
		return
	}
	s.downReads[r.downRead]++
	if r.firstWrite != nil {
		s.firstFailed++
		s.firstErrs[probe221ErrKey(r.firstWrite)]++
		return
	}
	s.firstSucceeded++
	s.firstWriteAt = append(s.firstWriteAt, r.firstWriteAt)
	if r.failErr == nil {
		s.neverFailed++
		return
	}
	s.delays = append(s.delays, r.delay)
	s.writeCounts = append(s.writeCounts, r.writes)
	s.failErrs[probe221ErrKey(r.failErr)]++
}

func probe221MinMedianMax(values []time.Duration) (time.Duration, time.Duration, time.Duration) {
	if len(values) == 0 {
		return 0, 0, 0
	}
	sorted := append([]time.Duration(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return sorted[0], sorted[len(sorted)/2], sorted[len(sorted)-1]
}

func probe221IntMinMedianMax(values []int) (int, int, int) {
	if len(values) == 0 {
		return 0, 0, 0
	}
	sorted := append([]int(nil), values...)
	sort.Ints(sorted)
	return sorted[0], sorted[len(sorted)/2], sorted[len(sorted)-1]
}

func (s *probe221WriteStats) log(t *testing.T, name string) {
	t.Helper()
	minD, medD, maxD := probe221MinMedianMax(s.delays)
	minW, medW, maxW := probe221IntMinMedianMax(s.writeCounts)
	minF, medF, maxF := probe221MinMedianMax(s.firstWriteAt)
	t.Logf("PROBE221 %s rounds=%d setup_failed=%d first_failed=%d first_succeeded=%d never_failed=%d",
		name, s.rounds, s.setupFails, s.firstFailed, s.firstSucceeded, s.neverFailed)
	t.Logf("PROBE221 %s first_write_errors=%v", name, s.firstErrs)
	t.Logf("PROBE221 %s first_write_at min=%s median=%s max=%s", name, minF, medF, maxF)
	t.Logf("PROBE221 %s fail_errors=%v", name, s.failErrs)
	t.Logf("PROBE221 %s delay_after_reset min=%s median=%s max=%s", name, minD, medD, maxD)
	t.Logf("PROBE221 %s writes_until_fail min=%d median=%d max=%d", name, minW, medW, maxW)
	t.Logf("PROBE221 %s down_read=%v", name, s.downReads)
}

// probe221ReadStats counts the outcomes of reset-asserting reads.
type probe221ReadStats struct {
	rounds        int
	setupFails    int
	reads         int
	resets        int
	neverReset    int
	roundsNotAll  int
	outcomes      map[string]int
	delays        []time.Duration
	roundsChecked int
}

func newProbe221ReadStats() *probe221ReadStats {
	return &probe221ReadStats{outcomes: map[string]int{}}
}

// addRound records one round's read outcomes. A round whose setup failed is
// counted only there.
func (s *probe221ReadStats) addRound(setupErr error, outcomes []string, delays []time.Duration) {
	s.rounds++
	if setupErr != nil {
		s.setupFails++
		return
	}
	s.roundsChecked++
	allReset := true
	for _, outcome := range outcomes {
		s.reads++
		s.outcomes[outcome]++
		if outcome == "ECONNRESET" {
			s.resets++
		} else {
			allReset = false
			if outcome == "timeout" {
				s.neverReset++
			}
		}
	}
	if !allReset {
		s.roundsNotAll++
	}
	s.delays = append(s.delays, delays...)
}

func (s *probe221ReadStats) log(t *testing.T, name string) {
	t.Helper()
	minD, medD, maxD := probe221MinMedianMax(s.delays)
	t.Logf("PROBE221 %s rounds=%d setup_failed=%d reads=%d resets=%d never_reset_5s=%d rounds_not_all_reset=%d",
		name, s.rounds, s.setupFails, s.reads, s.resets, s.neverReset, s.roundsNotAll)
	t.Logf("PROBE221 %s outcomes=%v", name, s.outcomes)
	t.Logf("PROBE221 %s read_delay min=%s median=%s max=%s", name, minD, medD, maxD)
}

// probe221ResetConnsRound runs TestForwarderResetConns's scenario once and
// reports the four reads made right after ResetConns.
func probe221ResetConnsRound() (error, []string, []time.Duration) {
	listener, accepted, err := probe221Upstream()
	if err != nil {
		return err, nil, nil
	}
	defer listener.Close()
	f, err := StartForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: listener.Addr().String()})
	if err != nil {
		return err, nil, nil
	}
	defer probe221CloseForwarder(f)

	var conns []net.Conn
	down1Raw, err := net.Dial("tcp", f.Addr())
	if err != nil {
		return err, nil, nil
	}
	down1 := down1Raw.(*net.TCPConn)
	defer down1.Close()
	conns = append(conns, down1)
	up1, err := probe221Accept(accepted)
	if err != nil {
		return err, nil, nil
	}
	defer up1.Close()
	conns = append(conns, up1)
	down2Raw, err := net.Dial("tcp", f.Addr())
	if err != nil {
		return err, nil, nil
	}
	down2 := down2Raw.(*net.TCPConn)
	defer down2.Close()
	conns = append(conns, down2)
	up2, err := probe221Accept(accepted)
	if err != nil {
		return err, nil, nil
	}
	defer up2.Close()
	conns = append(conns, up2)

	buf := make([]byte, 1)
	for _, pair := range [][2]net.Conn{{down1, up1}, {down2, up2}} {
		if _, err := pair[0].Write([]byte("x")); err != nil {
			return err, nil, nil
		}
		_ = pair[1].SetReadDeadline(time.Now().Add(probe221Window))
		if _, err := io.ReadFull(pair[1], buf); err != nil {
			return fmt.Errorf("reading the forwarded byte: %w", err), nil, nil
		}
	}
	deadline := time.Now().Add(probe221Window)
	for {
		connsNow := f.Conns()
		if len(connsNow) == 2 && connsNow[0].Up == 1 && connsNow[1].Up == 1 {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("both connections did not count their bytes"), nil, nil
		}
		time.Sleep(time.Millisecond)
	}
	if got := f.ResetConns(); got != 2 {
		return fmt.Errorf("ResetConns() = %d, want 2", got), nil, nil
	}
	t0 := time.Now()

	var outcomes []string
	var delays []time.Duration
	for _, conn := range conns {
		outcome, delay := probe221ReadReset(conn, t0.Add(probe221Window))
		outcomes = append(outcomes, outcome)
		delays = append(delays, delay)
	}
	return nil, outcomes, delays
}

// probe221DialingRound runs TestForwarderDialingReset's scenario once and
// reports the reads made right after the held dial is released; the reset is
// sent as the dial finishes, so the read clocks start after the release.
func probe221DialingRound() (error, []string, []time.Duration) {
	listener, accepted, err := probe221Upstream()
	if err != nil {
		return err, nil, nil
	}
	defer listener.Close()
	entered := make(chan struct{})
	release := make(chan struct{})
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	}
	f, err := startForwarder(ForwardSpec{Listen: "127.0.0.1:0", Upstream: listener.Addr().String()}, dial, nil)
	if err != nil {
		return err, nil, nil
	}
	defer probe221CloseForwarder(f)

	downRaw, err := net.Dial("tcp", f.Addr())
	if err != nil {
		return err, nil, nil
	}
	down := downRaw.(*net.TCPConn)
	defer down.Close()
	select {
	case <-entered:
	case <-time.After(probe221Window):
		return errors.New("timed out waiting for the forwarder to start dialing"), nil, nil
	}
	deadline := time.Now().Add(probe221Window)
	for {
		conns := f.Conns()
		if len(conns) == 1 && conns[0].Open && conns[0].UpstreamLocal == "" {
			break
		}
		if time.Now().After(deadline) {
			return errors.New("the dialing record never reported open"), nil, nil
		}
		time.Sleep(time.Millisecond)
	}
	if got := f.ResetConns(); got != 1 {
		return fmt.Errorf("ResetConns() while dialing = %d, want 1", got), nil, nil
	}
	if got := f.ResetConns(); got != 0 {
		return fmt.Errorf("ResetConns() a second time while dialing = %d, want 0", got), nil, nil
	}
	close(release)
	up, err := probe221Accept(accepted)
	if err != nil {
		return err, nil, nil
	}
	defer up.Close()
	t0 := time.Now()

	var outcomes []string
	var delays []time.Duration
	for _, conn := range []net.Conn{down, up} {
		outcome, delay := probe221ReadReset(conn, t0.Add(probe221Window))
		outcomes = append(outcomes, outcome)
		delays = append(delays, delay)
	}
	return nil, outcomes, delays
}

// TestProbe221ForwarderReset runs the 2000-round probes. It fails on purpose at
// the end of every subtest so `go test -json | testreport` reprints the logged
// numbers, which it does only for a failed test. The test also fails as soon as
// a round never sees the write fail, as the probe's verdict.
func TestProbe221ForwarderReset(t *testing.T) {
	t.Run("halfclosed_write", func(t *testing.T) {
		stats := newProbe221WriteStats()
		for i := 0; i < probe221Rounds; i++ {
			r := probe221HalfClosedRound()
			stats.add(r)
			if r.setupErr == nil && r.firstWrite == nil && r.failErr == nil {
				break
			}
		}
		stats.log(t, "halfclosed_write")
		if stats.neverFailed > 0 {
			t.Fatalf("PROBE221 halfclosed_write: %d round(s) never saw a failing write within %s; the reset is lost or never reaches the upstream", stats.neverFailed, probe221Window)
		}
		t.Errorf("PROBE221 halfclosed_write: probe finished; failing on purpose so CI prints the numbers above (probe branch, never merged)")
	})

	t.Run("resetconns_read", func(t *testing.T) {
		stats := newProbe221ReadStats()
		for i := 0; i < probe221Rounds; i++ {
			setupErr, outcomes, delays := probe221ResetConnsRound()
			stats.addRound(setupErr, outcomes, delays)
		}
		stats.log(t, "resetconns_read")
		t.Errorf("PROBE221 resetconns_read: probe finished; failing on purpose so CI prints the numbers above (probe branch, never merged)")
	})

	t.Run("dialing_read", func(t *testing.T) {
		stats := newProbe221ReadStats()
		for i := 0; i < probe221Rounds; i++ {
			setupErr, outcomes, delays := probe221DialingRound()
			stats.addRound(setupErr, outcomes, delays)
		}
		stats.log(t, "dialing_read")
		t.Errorf("PROBE221 dialing_read: probe finished; failing on purpose so CI prints the numbers above (probe branch, never merged)")
	})
}
