// Command relay-load drives many relay clients in one process against one
// relay and reports their registration states, the times of their registration
// attempts and, when given the relay's process id, that process's memory, CPU
// and file descriptors.
package main

import (
	"context"
	"crypto/ed25519"
	crand "crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// The Broker's link defaults, from the internal/config link keys.
const (
	reconnectMin = time.Second
	reconnectMax = time.Minute
	dialTimeout  = 5 * time.Second
)

// clockTicks is USER_HZ, the unit of the utime and stime fields of
// /proc/<pid>/stat on Linux.
const clockTicks = 100.0

// The favourable-answer thresholds of the roadmap probe.
const (
	// holdRSSLimit is the relay VM RSS a hold run may peak at and stay
	// favourable: 1.5 GiB. The version 2 measurement of 2026-12-07 peaked at
	// 1.2 GiB with 10,000 registrations, each holding two connections; the
	// earlier 1 GiB bound came from the version 1 relay, which held one
	// connection per registration.
	holdRSSLimit         = 1536 << 20
	holdCPULimit         = 1.0
	stormSaturationLimit = 5 * time.Second
	saturationFraction   = 0.95
)

// maxFailureEvents caps the retained failure events of one storm.
const maxFailureEvents = 1 << 20

func main() {
	if err := run(); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "relay-load: %v\n", err)
		os.Exit(1)
	}
}

type options struct {
	relay           string
	trustSelfSigned bool
	apikey          string
	keysFile        string
	count           int
	duration        time.Duration
	interval        time.Duration
	poll            time.Duration
	timeout         time.Duration
	relayPID        int
	storm           bool
	restartCmd      string
	eventsPath      string
	raiseNofile     bool
}

func parseOptions() (options, error) {
	var o options
	flag.StringVar(&o.relay, "relay", "", "relay host or host:port; the port defaults to 443 (required)")
	flag.BoolVar(&o.trustSelfSigned, "trust-self-signed", false, "accept the relay's self-signed certificate; without it the certificate must verify against the system roots")
	flag.StringVar(&o.apikey, "apikey", "", "one relay API key for every client")
	flag.StringVar(&o.keysFile, "keys-file", "", "file with one relay API key per line, assigned round-robin")
	flag.IntVar(&o.count, "count", 10000, "number of clients")
	flag.DurationVar(&o.duration, "duration", 5*time.Minute, "hold time once every client is registered")
	flag.DurationVar(&o.interval, "interval", 10*time.Second, "state sample and report interval while holding")
	flag.DurationVar(&o.poll, "poll", 200*time.Millisecond, "state polling interval while waiting")
	flag.DurationVar(&o.timeout, "timeout", 5*time.Minute, "bound on waiting for registrations")
	flag.IntVar(&o.relayPID, "relay-pid", 0, "relay process id to sample; 0 samples nothing")
	flag.BoolVar(&o.storm, "storm", false, "measure the re-registration storm after the relay restarts")
	flag.StringVar(&o.restartCmd, "restart-cmd", "", "shell command that stops and starts the relay, run when the storm starts")
	flag.StringVar(&o.eventsPath, "events", "", "write every client state transition to this file; empty discards them")
	flag.BoolVar(&o.raiseNofile, "raise-nofile", true, "raise this process's open-file limit to its hard limit")
	flag.Parse()

	switch {
	case o.relay == "":
		return o, errors.New("-relay is required")
	case (o.apikey == "") == (o.keysFile == ""):
		return o, errors.New("give exactly one of -apikey and -keys-file")
	case o.count < 1:
		return o, errors.New("-count must be at least 1")
	case o.poll <= 0:
		return o, errors.New("-poll must be positive")
	case o.timeout <= 0:
		return o, errors.New("-timeout must be positive")
	}
	return o, nil
}

func run() error {
	o, err := parseOptions()
	if err != nil {
		return err
	}
	printHost()
	if o.raiseNofile {
		raiseNofile()
	}

	address, err := relayaddr.CanonicalInput(o.relay)
	if err != nil {
		return fmt.Errorf("relay address: %w", err)
	}
	keys, err := loadKeys(o)
	if err != nil {
		return err
	}
	events, closeEvents, err := openEvents(o.eventsPath)
	if err != nil {
		return err
	}
	defer closeEvents()

	clients := make([]*loadClient, o.count)
	for i := range clients {
		entry := config.RelayEntry{
			Name:            "load",
			Address:         address,
			APIKey:          keys[i%len(keys)],
			Register:        true,
			TrustSelfSigned: o.trustSelfSigned,
		}
		c, err := newLoadClient(i, entry)
		if err != nil {
			closeClients(clients[:i])
			return fmt.Errorf("client %d: %w", i, err)
		}
		clients[i] = c
	}
	defer closeClients(clients)

	for _, c := range clients {
		c.client.Start()
	}

	p := &probe{
		clients:          clients,
		events:           events,
		failures:         map[string]int{},
		failFirst:        map[string]time.Time{},
		recordFailEvents: o.storm,
	}
	if o.storm {
		return runStorm(o, p)
	}
	return runHold(o, p)
}

func raiseNofile() {
	var lim unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &lim); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "relay-load: reading the open-file limit: %v\n", err)
		return
	}
	if lim.Cur == lim.Max {
		return
	}
	want := lim
	want.Cur = want.Max
	if err := unix.Setrlimit(unix.RLIMIT_NOFILE, &want); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "relay-load: raising the open-file limit to %d: %v\n", lim.Max, err)
	}
}

func loadKeys(o options) ([]string, error) {
	if o.apikey != "" {
		return []string{o.apikey}, nil
	}
	data, err := os.ReadFile(o.keysFile)
	if err != nil {
		return nil, err
	}
	var keys []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		keys = append(keys, line)
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("%s holds no API key", o.keysFile)
	}
	return keys, nil
}

func openEvents(path string) (io.Writer, func(), error) {
	if path == "" {
		return io.Discard, func() {}, nil
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, nil, err
	}
	return f, func() { _ = f.Close() }, nil
}

func closeClients(clients []*loadClient) {
	for _, c := range clients {
		if c != nil {
			c.client.Close()
		}
	}
}

type identity struct {
	publicKey   ed25519.PublicKey
	privateKey  ed25519.PrivateKey
	fingerprint [32]byte
}

func newIdentity() (*identity, error) {
	publicKey, privateKey, err := ed25519.GenerateKey(crand.Reader)
	if err != nil {
		return nil, err
	}
	der, err := x509.MarshalPKIXPublicKey(publicKey)
	if err != nil {
		return nil, err
	}
	return &identity{publicKey: publicKey, privateKey: privateKey, fingerprint: sha256.Sum256(der)}, nil
}

func (i *identity) PublicKey() []byte       { return i.publicKey }
func (i *identity) Fingerprint() [32]byte   { return i.fingerprint }
func (i *identity) Sign(data []byte) []byte { return ed25519.Sign(i.privateKey, data) }

type clientSettings struct {
	entry config.RelayEntry
}

func (s clientSettings) Relays() []config.RelayEntry { return []config.RelayEntry{s.entry} }

func (clientSettings) ReconnectMin() time.Duration   { return reconnectMin }
func (clientSettings) ReconnectMax() time.Duration   { return reconnectMax }
func (clientSettings) ReconnectGrace() time.Duration { return reconnectMax }
func (clientSettings) DialTimeout() time.Duration    { return dialTimeout }

// attemptClock records the times the client schedules a registration attempt.
// The client reports them through OnAttemptWait, so only attempts are counted,
// not every timer it runs, and a sleep for a probe remainder is not an attempt.
type attemptClock struct {
	mu       sync.Mutex
	attempts []time.Time
}

func newAttemptClock() *attemptClock { return &attemptClock{} }

func (c *attemptClock) Now() time.Time { return time.Now() }

func (c *attemptClock) AfterFunc(d time.Duration, f func()) func() bool {
	return time.AfterFunc(d, f).Stop
}

// recordAttempt records one scheduled registration attempt.
func (c *attemptClock) recordAttempt(when time.Time) {
	c.mu.Lock()
	c.attempts = append(c.attempts, when)
	c.mu.Unlock()
}

func (c *attemptClock) times() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]time.Time, len(c.attempts))
	copy(out, c.attempts)
	return out
}

type loadClient struct {
	idx        int
	client     *relayclient.Client
	clock      *attemptClock
	lastState  relayclient.State
	lastDetail string
}

func newLoadClient(idx int, entry config.RelayEntry) (*loadClient, error) {
	id, err := newIdentity()
	if err != nil {
		return nil, err
	}
	clock := newAttemptClock()
	client, err := relayclient.New(relayclient.Options{
		Identity:      id,
		Settings:      clientSettings{entry: entry},
		OnAccepted:    func(conn net.Conn, purpose relayclient.Purpose) { _ = conn.Close() },
		Clock:         clock,
		Version:       "relay-load",
		OnAttemptWait: clock.recordAttempt,
	})
	if err != nil {
		return nil, err
	}
	return &loadClient{idx: idx, client: client, clock: clock, lastState: relayclient.Registering}, nil
}

type counts struct {
	registered  int
	registering int
	failed      int
	off         int
}

type failureEvent struct {
	at     time.Time
	detail string
}

type probe struct {
	clients          []*loadClient
	events           io.Writer
	failures         map[string]int
	failFirst        map[string]time.Time
	failEvents       []failureEvent
	recordFailEvents bool
}

func (p *probe) observe() counts {
	var cs counts
	now := time.Now()
	for _, c := range p.clients {
		st := c.client.States()[0]
		if st.State != c.lastState || st.Detail != c.lastDetail {
			_, _ = fmt.Fprintf(p.events, "%s\t%d\t%s\t%s\n", now.Format(time.RFC3339Nano), c.idx, st.State, st.Detail)
			if st.State == relayclient.Registering && st.Detail != "" {
				p.failures[st.Detail]++
				if _, ok := p.failFirst[st.Detail]; !ok {
					p.failFirst[st.Detail] = now
				}
				if p.recordFailEvents && len(p.failEvents) < maxFailureEvents {
					p.failEvents = append(p.failEvents, failureEvent{at: now, detail: st.Detail})
				}
			}
			c.lastState, c.lastDetail = st.State, st.Detail
		}
		switch st.State {
		case relayclient.Registered:
			cs.registered++
		case relayclient.Registering:
			cs.registering++
		case relayclient.RegistrationFailed:
			cs.failed++
		case relayclient.RegistrationOff:
			cs.off++
		}
	}
	return cs
}

func (p *probe) waitRegistered(poll, timeout time.Duration) (counts, bool) {
	deadline := time.Now().Add(timeout)
	for {
		cs := p.observe()
		if cs.registered == len(p.clients) {
			return cs, true
		}
		if time.Now().After(deadline) {
			return cs, false
		}
		time.Sleep(poll)
	}
}

func (p *probe) reportFailures(w io.Writer) {
	if len(p.failures) == 0 {
		_, _ = fmt.Fprintln(w, "  failed attempts: none")
		return
	}
	details := make([]string, 0, len(p.failures))
	for detail := range p.failures {
		details = append(details, detail)
	}
	sort.Strings(details)
	for _, detail := range details {
		_, _ = fmt.Fprintf(w, "  failed attempt, first at %s, count %d: %s\n",
			p.failFirst[detail].Format(time.RFC3339Nano), p.failures[detail], detail)
	}
}

// reportAttemptSpacing prints the gap between each client's registration
// attempts, so a manual run shows the backoff the client measured.
func (p *probe) reportAttemptSpacing(w io.Writer) {
	for _, c := range p.clients {
		times := c.clock.times()
		if len(times) < 2 {
			continue
		}
		gaps := make([]string, 0, len(times)-1)
		for i := 1; i < len(times); i++ {
			gaps = append(gaps, times[i].Sub(times[i-1]).Round(time.Millisecond).String())
		}
		_, _ = fmt.Fprintf(w, "  client %d registration attempts: %d, gaps %s\n", c.idx, len(times), strings.Join(gaps, ", "))
	}
}

func runHold(o options, p *probe) error {
	total := len(p.clients)
	start := time.Now()
	cs, ok := p.waitRegistered(o.poll, o.timeout)
	if !ok {
		_, _ = fmt.Fprintf(os.Stdout, "only %d of %d clients registered within %s\n", cs.registered, total, o.timeout)
		p.reportFailures(os.Stdout)
		return fmt.Errorf("only %d of %d clients registered within %s", cs.registered, total, o.timeout)
	}
	_, _ = fmt.Fprintf(os.Stdout, "all %d registered after %s\n", total, time.Since(start))
	p.reportAttemptSpacing(os.Stdout)

	steady := relayStat{}
	steadyAt := time.Now()
	if o.relayPID > 0 {
		steady = readRelayStat(o.relayPID)
	}
	steadyWindow := o.duration
	if steadyWindow > time.Minute {
		steadyWindow = time.Minute
	}
	var steadyCPU float64
	steadyMeasured := false
	peakRSS, peakHWM := steady.rss, steady.hwm
	minRegistered := cs.registered
	holdStart := time.Now()
	deadline := holdStart.Add(o.duration)
	for time.Now().Before(deadline) {
		time.Sleep(o.interval)
		cs = p.observe()
		if cs.registered < minRegistered {
			minRegistered = cs.registered
		}
		s := relayStat{}
		if o.relayPID > 0 {
			s = readRelayStat(o.relayPID)
		}
		if s.rss > peakRSS {
			peakRSS = s.rss
		}
		if s.hwm > peakHWM {
			peakHWM = s.hwm
		}
		printSample(time.Since(holdStart), cs, s)
		if !steadyMeasured && time.Since(steadyAt) >= steadyWindow {
			steadyCPU = cpuCores(steady, s)
			steadyMeasured = true
		}
	}
	final := relayStat{}
	if o.relayPID > 0 {
		final = readRelayStat(o.relayPID)
	}
	if !steadyMeasured {
		steadyCPU = cpuCores(steady, final)
	}
	if final.rss > peakRSS {
		peakRSS = final.rss
	}
	if final.hwm > peakHWM {
		peakHWM = final.hwm
	}

	_, _ = fmt.Fprintln(os.Stdout, "hold summary")
	_, _ = fmt.Fprintf(os.Stdout, "  clients: %d\n", total)
	_, _ = fmt.Fprintf(os.Stdout, "  all registered after: %s\n", time.Since(start))
	_, _ = fmt.Fprintf(os.Stdout, "  minimum registered while holding: %d\n", minRegistered)
	p.reportFailures(os.Stdout)
	if o.relayPID > 0 {
		_, _ = fmt.Fprintf(os.Stdout, "  relay VmRSS: peak %s, VmHWM: %s\n", humanBytes(peakRSS), humanBytes(peakHWM))
		_, _ = fmt.Fprintf(os.Stdout, "  relay CPU over the %s steady window: %.2f cores\n", steadyWindow, steadyCPU)
		_, _ = fmt.Fprintf(os.Stdout, "  relay open file descriptors: %d of %s soft, %s hard\n", final.fds, final.nofileSoft, final.nofileHard)
	}
	if o.relayPID > 0 {
		verdict := holdVerdict(total, minRegistered, len(p.failures), peakRSS, steadyCPU)
		_, _ = fmt.Fprintf(os.Stdout, "  threshold verdict: %s\n", verdictWord(verdict))
	} else {
		_, _ = fmt.Fprintln(os.Stdout, "  threshold verdict: not evaluated without -relay-pid")
	}
	return nil
}

// holdVerdict reports whether a hold run met the favourable-answer thresholds.
func holdVerdict(total, minRegistered, failures int, peakRSS uint64, steadyCPU float64) bool {
	return minRegistered == total && failures == 0 && peakRSS <= holdRSSLimit && steadyCPU <= holdCPULimit
}

func runStorm(o options, p *probe) error {
	total := len(p.clients)
	start := time.Now()
	cs, ok := p.waitRegistered(o.poll, o.timeout)
	if !ok {
		_, _ = fmt.Fprintf(os.Stdout, "only %d of %d clients registered within %s before the storm\n", cs.registered, total, o.timeout)
		p.reportFailures(os.Stdout)
		return fmt.Errorf("only %d of %d clients registered within %s before the storm", cs.registered, total, o.timeout)
	}
	_, _ = fmt.Fprintf(os.Stdout, "all %d registered after %s; starting the storm\n", total, time.Since(start))

	restartAt := time.Now()
	if o.restartCmd != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		out, err := exec.CommandContext(ctx, "sh", "-c", o.restartCmd).CombinedOutput()
		cancel()
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "relay-load: restart command: %v: %s\n", err, strings.TrimSpace(string(out)))
		}
		restartAt = time.Now()
	} else {
		_, _ = fmt.Fprintln(os.Stderr, "stop and start the relay now (within one second)")
	}

	const stormPoll = 50 * time.Millisecond
	var samples []relayStat
	var outageAt, firstBack time.Time
	minRegistered := total
	deadline := time.Now().Add(o.timeout)
	recovered := false
	for {
		cs = p.observe()
		if cs.registered < minRegistered {
			minRegistered = cs.registered
		}
		if o.relayPID > 0 {
			samples = append(samples, readRelayStat(o.relayPID))
		}
		now := time.Now()
		if outageAt.IsZero() && cs.registered < total {
			outageAt = now
		}
		if !outageAt.IsZero() && firstBack.IsZero() && cs.registered > 0 {
			firstBack = now
		}
		if !outageAt.IsZero() && cs.registered == total {
			recovered = true
			break
		}
		if now.After(deadline) {
			break
		}
		time.Sleep(stormPoll)
	}
	allBack := time.Now()

	_, _ = fmt.Fprintln(os.Stdout, "storm summary")
	_, _ = fmt.Fprintf(os.Stdout, "  clients: %d\n", total)
	_, _ = fmt.Fprintf(os.Stdout, "  minimum registered during the storm: %d\n", minRegistered)
	if outageAt.IsZero() {
		_, _ = fmt.Fprintln(os.Stdout, "  outage: never observed; the relay restart was missed")
	} else {
		_, _ = fmt.Fprintf(os.Stdout, "  outage observed after: %s\n", outageAt.Sub(restartAt))
	}
	if firstBack.IsZero() {
		_, _ = fmt.Fprintln(os.Stdout, "  first re-registration: never observed")
	} else {
		_, _ = fmt.Fprintf(os.Stdout, "  first re-registration after the restart: %s\n", firstBack.Sub(restartAt))
	}
	if recovered {
		_, _ = fmt.Fprintf(os.Stdout, "  all %d registered again after the restart: %s\n", total, allBack.Sub(restartAt))
		if !firstBack.IsZero() {
			_, _ = fmt.Fprintf(os.Stdout, "  all registered again after the first re-registration: %s\n", allBack.Sub(firstBack))
		}
	} else {
		_, _ = fmt.Fprintf(os.Stdout, "  all registered again: not within %s (last registered count %d)\n", o.timeout, cs.registered)
	}

	printAttemptHistogram(p, restartAt, allBack)
	reportStormFailures(p, restartAt)

	saturated := time.Duration(0)
	var maxCores float64
	peakRSS, peakHWM := uint64(0), uint64(0)
	for _, s := range samples {
		if s.rss > peakRSS {
			peakRSS = s.rss
		}
		if s.hwm > peakHWM {
			peakHWM = s.hwm
		}
	}
	if o.relayPID > 0 {
		maxCores, saturated = saturation(samples, runtime.NumCPU())
		_, _ = fmt.Fprintf(os.Stdout, "  relay VmRSS during the storm: peak %s, VmHWM: %s\n", humanBytes(peakRSS), humanBytes(peakHWM))
		_, _ = fmt.Fprintf(os.Stdout, "  relay CPU during the storm: peak %.2f cores over one sample, saturated %.2f cores for %s\n",
			maxCores, saturationFraction*float64(runtime.NumCPU()), saturated)
	}
	if !recovered {
		return fmt.Errorf("the clients did not all register again within %s", o.timeout)
	}
	if o.relayPID > 0 {
		_, _ = fmt.Fprintf(os.Stdout, "  threshold verdict: %s (the causes above decide whether an attempt that reached the running relay failed)\n",
			verdictWord(saturated <= stormSaturationLimit))
	} else {
		_, _ = fmt.Fprintln(os.Stdout, "  threshold verdict: not evaluated without -relay-pid")
	}
	return nil
}

func printAttemptHistogram(p *probe, from, to time.Time) {
	var times []time.Time
	for _, c := range p.clients {
		for _, t := range c.clock.times() {
			if !t.Before(from) && !t.After(to) {
				times = append(times, t)
			}
		}
	}
	sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
	if len(times) == 0 {
		_, _ = fmt.Fprintln(os.Stdout, "  registration attempts after the restart: none recorded")
		return
	}
	const width = 100 * time.Millisecond
	maxBucket := int(to.Sub(from) / width)
	buckets := make([]int, maxBucket+1)
	for _, t := range times {
		b := int(t.Sub(from) / width)
		if b >= 0 && b <= maxBucket {
			buckets[b]++
		}
	}
	_, _ = fmt.Fprintf(os.Stdout, "  registration attempts after the restart: %d, per 100 ms\n", len(times))
	for i, n := range buckets {
		if n == 0 {
			continue
		}
		_, _ = fmt.Fprintf(os.Stdout, "    +%s: %d\n", time.Duration(i)*width, n)
	}
}

func reportStormFailures(p *probe, from time.Time) {
	byDetail := map[string]int{}
	first := map[string]time.Time{}
	for _, e := range p.failEvents {
		if e.at.Before(from) {
			continue
		}
		byDetail[e.detail]++
		if _, ok := first[e.detail]; !ok {
			first[e.detail] = e.at
		}
	}
	if len(byDetail) == 0 {
		_, _ = fmt.Fprintln(os.Stdout, "  failed attempts after the restart: none observed")
		return
	}
	details := make([]string, 0, len(byDetail))
	for d := range byDetail {
		details = append(details, d)
	}
	sort.Strings(details)
	for _, d := range details {
		_, _ = fmt.Fprintf(os.Stdout, "  failed attempt, first at +%s, count %d: %s\n", first[d].Sub(from), byDetail[d], d)
	}
}

func verdictWord(ok bool) string {
	if ok {
		return "favourable"
	}
	return "adverse"
}

func printSample(elapsed time.Duration, cs counts, s relayStat) {
	line := fmt.Sprintf("[%8s] registered=%d registering=%d failed=%d off=%d",
		elapsed.Round(time.Millisecond), cs.registered, cs.registering, cs.failed, cs.off)
	if !s.at.IsZero() && s.err == nil {
		line += fmt.Sprintf(" rss=%s hwm=%s fds=%d cpu=%.2fs", humanBytes(s.rss), humanBytes(s.hwm), s.fds, s.cpu)
	}
	_, _ = fmt.Fprintln(os.Stdout, line)
}

type relayStat struct {
	at                     time.Time
	rss                    uint64
	hwm                    uint64
	cpu                    float64
	fds                    int
	nofileSoft, nofileHard string
	err                    error
}

func readRelayStat(pid int) relayStat {
	s := relayStat{at: time.Now()}
	status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		s.err = err
		return s
	}
	for _, line := range strings.Split(string(status), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "VmRSS:":
			s.rss = parseKiB(fields[1])
		case "VmHWM:":
			s.hwm = parseKiB(fields[1])
		}
	}
	if stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid)); err == nil {
		if i := strings.LastIndexByte(string(stat), ')'); i >= 0 {
			fields := strings.Fields(string(stat[i+1:]))
			if len(fields) >= 13 {
				utime, _ := strconv.ParseFloat(fields[11], 64)
				stime, _ := strconv.ParseFloat(fields[12], 64)
				s.cpu = (utime + stime) / clockTicks
			}
		}
	}
	if fds, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", pid)); err == nil {
		s.fds = len(fds)
	}
	if lim, err := os.ReadFile(fmt.Sprintf("/proc/%d/limits", pid)); err == nil {
		for _, line := range strings.Split(string(lim), "\n") {
			if strings.HasPrefix(line, "Max open files") {
				fields := strings.Fields(line)
				if len(fields) >= 5 {
					s.nofileSoft, s.nofileHard = fields[3], fields[4]
				}
			}
		}
	}
	return s
}

func parseKiB(s string) uint64 {
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0
	}
	return v * 1024
}

func cpuCores(a, b relayStat) float64 {
	if a.err != nil || b.err != nil {
		return 0
	}
	dt := b.at.Sub(a.at).Seconds()
	if dt <= 0 {
		return 0
	}
	return (b.cpu - a.cpu) / dt
}

func saturation(samples []relayStat, cores int) (maxCores float64, saturated time.Duration) {
	limit := saturationFraction * float64(cores)
	for i := 1; i < len(samples); i++ {
		a, b := samples[i-1], samples[i]
		if a.err != nil || b.err != nil {
			continue
		}
		dt := b.at.Sub(a.at)
		if dt <= 0 {
			continue
		}
		rate := (b.cpu - a.cpu) / dt.Seconds()
		if rate > maxCores {
			maxCores = rate
		}
		if rate >= limit {
			saturated += dt
		}
	}
	return maxCores, saturated
}

func printHost() {
	_, _ = fmt.Fprintf(os.Stdout, "host: %s %s, %d cores\n", runtime.GOOS, kernelRelease(), runtime.NumCPU())
	_, _ = fmt.Fprintf(os.Stdout, "cpu: %s\n", cpuModel())
	_, _ = fmt.Fprintf(os.Stdout, "memory: %s\n", memTotal())
	_, _ = fmt.Fprintf(os.Stdout, "go: %s\n", runtime.Version())
}

func kernelRelease() string {
	data, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(data))
}

func cpuModel() string {
	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "unknown"
	}
	for _, line := range strings.Split(string(data), "\n") {
		for _, key := range []string{"model name", "Hardware", "Processor"} {
			if strings.HasPrefix(line, key) {
				if _, value, ok := strings.Cut(line, ":"); ok {
					if v := strings.TrimSpace(value); v != "" {
						return v
					}
				}
			}
		}
	}
	return "unknown"
}

func memTotal() string {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return "unknown"
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "MemTotal:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				return humanBytes(parseKiB(fields[1]))
			}
		}
	}
	return "unknown"
}

func humanBytes(n uint64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := uint64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}
