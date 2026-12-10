package harness

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
)

// The harness pins every IPv4 subnet of a topology to one of two pools.
//
// The routed topologies (nat, mitm, portfwd and the system containers) stand
// for a host reached through a public network, so they use 198.18.0.0/15:
// Docker's default bridge (172.17.0.0/16) and allocation pool (172.16.0.0/12,
// 192.168.0.0/16) avoid it, and this host's k8s networks (10.12.72.0/24,
// 10.244.0.0/16, 172.17.0.0/16, 10.96.0.0/12) must never be captured by a
// bridge route.
//
// The private topologies (flat, relay, single and flatv6's IPv4 networks) stand
// for a host on a private network, so they use 10.213.0.0/16. The product
// treats 198.18.0.0/15 as globally routable, because netip's private ranges do
// not cover it, and a host whose address is not private gets the checks of a
// public one, such as the card check of "peers broker connect". 10.213.0.0/16
// is private and avoids the same networks as the routed pool.
const (
	// routedSubnetSkip reserves the first sixteen /24s for the compose files' defaults, so a manual "docker compose up" never takes a block the allocator hands out.
	routedSubnetSkip   = 16
	routedSubnetStride = 3
	routedSubnetCount  = 512
	// routedSubnetLimit stops the routed allocator before the last 32 /24s, which are reserved for the system container network.
	routedSubnetLimit = routedSubnetCount - 32
	// subnetStateDir holds one file per reserved subnet, away from the runtime roots so the residue scan does not mistake it for a root.
	subnetStateDir = "/tmp/.ape2e-subnets"
	subnetLockName = ".lock"
)

const (
	// privateSubnetSkip reserves the first sixteen /24s of 10.213.0.0/16 for the compose files' defaults.
	privateSubnetSkip = 16
	// privateSubnetCount is the number of /24s in 10.213.0.0/16.
	privateSubnetCount = 256
	// privateSubnetLimit stops the private allocator before the last 32 /24s, which are left free for a manual run to extend into.
	privateSubnetLimit = privateSubnetCount - 32
)

const (
	// subnetPrefixFilePrefix marks a reservation file that names a prefix rather than a /24 index; the two kinds share the directory and its lock but not an address space.
	subnetPrefixFilePrefix = "prefix-"
)

var (
	subnetMu sync.Mutex
	// defaultSubnetStore is the shared state the exported allocators use.
	defaultSubnetStore = subnetStore{dir: subnetStateDir}
)

// ExistingSubnetPrefixes returns the IPv4 subnets of the networks Docker
// already has, so the allocator skips a prefix that overlaps one; a network a
// stopped run left behind keeps its prefix out of use. It is a variable so a
// test can supply a fake list. A failure to list the networks fails the
// reservation rather than handing out a prefix blind.
var ExistingSubnetPrefixes = dockerNetworkSubnets

// dockerNetworkSubnetFormat renders each network's IPAM subnets on one line.
const dockerNetworkSubnetFormat = "{{range .IPAM.Config}}{{.Subnet}} {{end}}"

// dockerNetworkSubnets reads the IPv4 subnets Docker's networks use.
func dockerNetworkSubnets() ([]netip.Prefix, error) {
	out, err := dockerOutput("network", "ls", "--format", "{{.ID}}")
	if err != nil {
		return nil, fmt.Errorf("listing Docker networks: %w: %s", err, strings.TrimSpace(out))
	}
	ids := strings.Fields(out)
	if len(ids) == 0 {
		return nil, nil
	}
	inspected, err := dockerOutput(append([]string{"network", "inspect", "--format", dockerNetworkSubnetFormat}, ids...)...)
	if err == nil {
		return parseNetworkSubnets(inspected), nil
	}
	// A network can be removed between the list and the inspect, which fails the
	// whole inspect. Read them one by one then, skipping a network that is gone
	// and failing on any other error.
	return dockerNetworkSubnetsOneByOne(ids)
}

// parseNetworkSubnets returns the IPv4 subnets an inspect output names.
func parseNetworkSubnets(out string) []netip.Prefix {
	var prefixes []netip.Prefix
	for _, field := range strings.Fields(out) {
		prefix, err := netip.ParsePrefix(field)
		if err != nil || !prefix.Addr().Is4() {
			continue
		}
		prefixes = append(prefixes, prefix.Masked())
	}
	return prefixes
}

// dockerNetworkSubnetsOneByOne reads each network's subnets on its own, so one
// network removed since the listing does not fail the whole read.
func dockerNetworkSubnetsOneByOne(ids []string) ([]netip.Prefix, error) {
	var prefixes []netip.Prefix
	for _, id := range ids {
		out, err := dockerOutput("network", "inspect", "--format", dockerNetworkSubnetFormat, id)
		if err != nil {
			if strings.Contains(strings.ToLower(out), "not found") {
				continue
			}
			return nil, fmt.Errorf("inspecting Docker network %s: %w: %s", id, err, strings.TrimSpace(out))
		}
		prefixes = append(prefixes, parseNetworkSubnets(out)...)
	}
	return prefixes, nil
}

// overlapsExisting reports whether p overlaps any prefix a Docker network uses.
func overlapsExisting(p netip.Prefix, existing []netip.Prefix) bool {
	for _, e := range existing {
		if e.Overlaps(p) {
			return true
		}
	}
	return false
}

// subnetStore is the reservation directory one allocator family uses; it is a value so a test can point it at a temporary directory.
type subnetStore struct {
	dir string
}

// RoutedSubnetPrefixes returns every /24 the routed-topology allocator can hand
// out.
func RoutedSubnetPrefixes() []netip.Prefix {
	out := make([]netip.Prefix, 0, routedSubnetLimit-routedSubnetSkip)
	for first := routedSubnetSkip; first+2 < routedSubnetLimit; first += routedSubnetStride {
		out = append(out, routedSubnetPrefix(first), routedSubnetPrefix(first+1), routedSubnetPrefix(first+2))
	}
	return out
}

// allocRoutedSubnets reserves three consecutive /24s in 198.18.0.0/15 for this
// test. The reservation is cross-process: a second suite running at the same
// time sees the live reservation and takes the next block. A reservation whose
// owner is gone is reclaimed, so a killed run does not block the next one.
func allocRoutedSubnets(t *testing.T) [3]string {
	t.Helper()
	subnets, release := reserveRoutedBlock(t)
	t.Cleanup(release)
	return subnets
}

// reserveRoutedBlock reserves three consecutive /24s and returns them with the
// function that releases the block, without registering a test cleanup; a
// caller that must release the block only after removing its network registers
// that function itself.
func reserveRoutedBlock(t *testing.T) ([3]string, func()) {
	t.Helper()
	o := currentOwner()
	indices, err := defaultSubnetStore.reserveBlock(o)
	if err != nil {
		t.Fatalf("harness: reserving routed subnets: %v", err)
	}
	return [3]string{routedSubnet(indices[0]), routedSubnet(indices[1]), routedSubnet(indices[2])},
		func() { defaultSubnetStore.releaseBlock(indices, o) }
}

// privateSubnetPrefixes returns every /24 the private-topology allocator can
// hand out.
func privateSubnetPrefixes() []netip.Prefix {
	out := make([]netip.Prefix, 0, privateSubnetLimit-privateSubnetSkip)
	for index := privateSubnetSkip; index < privateSubnetLimit; index++ {
		out = append(out, privateSubnetPrefix(index))
	}
	return out
}

// reservePrivateSubnet reserves one /24 in 10.213.0.0/16 and returns it with
// the function that releases it, without registering a test cleanup.
func reservePrivateSubnet(t *testing.T) (string, func()) {
	t.Helper()
	o := currentOwner()
	prefix, err := defaultSubnetStore.reservePrefix(o, privateSubnetPrefixes())
	if err != nil {
		t.Fatalf("harness: reserving a private subnet: %v", err)
	}
	return prefix.String(), func() { defaultSubnetStore.releasePrefix(prefix, o) }
}

// ReserveSubnetIndex reserves one /24 index in [first, last] for the current
// test process and returns it; the caller's t.Cleanup releases it. The
// reservation is cross-process, and an index whose owner is gone is reclaimed.
// It returns an error when the range is outside 198.18.0.0/15 or holds no free
// index.
func ReserveSubnetIndex(t testing.TB, first, last int) (int, error) {
	t.Helper()
	if first < 0 || last >= routedSubnetCount || first > last {
		return 0, fmt.Errorf("subnet index range [%d, %d] is outside 198.18.0.0/15", first, last)
	}
	o := currentOwner()
	index, err := defaultSubnetStore.reserveIndex(o, first, last)
	if err != nil {
		return 0, err
	}
	t.Cleanup(func() { defaultSubnetStore.releaseIndex(index, o) })
	return index, nil
}

// ReserveSubnetPrefix reserves one prefix from pool for the current test process
// and returns it; the caller's t.Cleanup releases it. The scan and the
// reservation happen under one cross-process lock, and a reservation whose owner
// is gone is reclaimed. When every prefix is held by a live process the error
// names the pool range, each holder and how to clear the reservations.
func ReserveSubnetPrefix(t testing.TB, pool []netip.Prefix) (netip.Prefix, error) {
	t.Helper()
	prefix, release, err := ReserveSubnetPrefixFunc(pool)
	if err != nil {
		return netip.Prefix{}, err
	}
	t.Cleanup(release)
	return prefix, nil
}

// ReserveSubnetPrefixFunc reserves one prefix from pool for the current test
// process and returns it with the function that releases it, without
// registering a test cleanup. A caller that must release a prefix only after
// removing its network registers that function itself.
func ReserveSubnetPrefixFunc(pool []netip.Prefix) (netip.Prefix, func(), error) {
	o := currentOwner()
	prefix, err := defaultSubnetStore.reservePrefix(o, pool)
	if err != nil {
		return netip.Prefix{}, nil, err
	}
	return prefix, func() { defaultSubnetStore.releasePrefix(prefix, o) }, nil
}

func (s subnetStore) reserveIndex(o owner, first, last int) (int, error) {
	subnetMu.Lock()
	defer subnetMu.Unlock()

	unlock, err := s.lock()
	if err != nil {
		return 0, err
	}
	defer unlock()

	reserved, err := s.scan()
	if err != nil {
		return 0, err
	}
	existing, err := ExistingSubnetPrefixes()
	if err != nil {
		return 0, fmt.Errorf("reading Docker networks: %w", err)
	}
	for index := first; index <= last; index++ {
		if reserved.routed[index] {
			continue
		}
		if overlapsExisting(routedSubnetPrefix(index), existing) {
			continue
		}
		if err := os.WriteFile(s.routedPath(index), []byte(o.String()), 0o600); err != nil {
			return 0, err
		}
		return index, nil
	}
	return 0, fmt.Errorf("no free /24 left in [%d, %d]", first, last)
}

func (s subnetStore) reserveBlock(o owner) ([3]int, error) {
	subnetMu.Lock()
	defer subnetMu.Unlock()

	unlock, err := s.lock()
	if err != nil {
		return [3]int{}, err
	}
	defer unlock()

	reserved, err := s.scan()
	if err != nil {
		return [3]int{}, err
	}
	existing, err := ExistingSubnetPrefixes()
	if err != nil {
		return [3]int{}, fmt.Errorf("reading Docker networks: %w", err)
	}
	for index := routedSubnetSkip; index+2 < routedSubnetLimit; index += routedSubnetStride {
		if reserved.routed[index] || reserved.routed[index+1] || reserved.routed[index+2] {
			continue
		}
		if overlapsExisting(routedSubnetPrefix(index), existing) ||
			overlapsExisting(routedSubnetPrefix(index+1), existing) ||
			overlapsExisting(routedSubnetPrefix(index+2), existing) {
			continue
		}
		for i := index; i < index+3; i++ {
			if err := os.WriteFile(s.routedPath(i), []byte(o.String()), 0o600); err != nil {
				return [3]int{}, err
			}
		}
		return [3]int{index, index + 1, index + 2}, nil
	}
	return [3]int{}, fmt.Errorf("no free /24 block left in 198.18.0.0/15")
}

func (s subnetStore) reservePrefix(o owner, pool []netip.Prefix) (netip.Prefix, error) {
	if len(pool) == 0 {
		return netip.Prefix{}, errors.New("the subnet pool is empty")
	}
	subnetMu.Lock()
	defer subnetMu.Unlock()

	unlock, err := s.lock()
	if err != nil {
		return netip.Prefix{}, err
	}
	defer unlock()

	reserved, err := s.scan()
	if err != nil {
		return netip.Prefix{}, err
	}
	existing, err := ExistingSubnetPrefixes()
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("reading Docker networks: %w", err)
	}
	for _, candidate := range pool {
		prefix := candidate.Masked()
		if _, taken := reserved.prefixes[prefix.String()]; taken {
			continue
		}
		if overlapsExisting(prefix, existing) {
			continue
		}
		if err := os.WriteFile(s.prefixPath(prefix), []byte(o.String()), 0o600); err != nil {
			return netip.Prefix{}, err
		}
		return prefix, nil
	}
	return netip.Prefix{}, poolExhaustedError(pool, reserved.prefixes)
}

type subnetReservations struct {
	routed   map[int]bool
	prefixes map[string]owner
}

// scan reads the state directory, removes every reservation whose owner is gone,
// and returns the live ones; a file whose name it does not recognize is left
// alone, since it may belong to a newer allocator.
func (s subnetStore) scan() (subnetReservations, error) {
	reserved := subnetReservations{
		routed:   map[int]bool{},
		prefixes: map[string]owner{},
	}
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return reserved, nil
		}
		return reserved, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == subnetLockName {
			continue
		}
		index, routedIndex := strconv.Atoi(name)
		prefix, prefixed := parseSubnetPrefixName(name)
		if routedIndex != nil && !prefixed {
			continue
		}
		data, err := os.ReadFile(filepath.Join(s.dir, name))
		if err != nil {
			continue
		}
		o, ok := parseOwnerValue(string(data))
		if !ok || !o.alive() {
			_ = os.Remove(filepath.Join(s.dir, name))
			continue
		}
		if routedIndex == nil {
			reserved.routed[index] = true
		} else {
			reserved.prefixes[prefix.String()] = o
		}
	}
	return reserved, nil
}

func poolExhaustedError(pool []netip.Prefix, holders map[string]owner) error {
	first, last := pool[0].Masked(), pool[0].Masked()
	for _, candidate := range pool[1:] {
		prefix := candidate.Masked()
		if prefix.Addr().Less(first.Addr()) {
			first = prefix
		}
		if last.Addr().Less(prefix.Addr()) {
			last = prefix
		}
	}

	byOwner := map[owner][]string{}
	for prefix, o := range holders {
		byOwner[o] = append(byOwner[o], prefix)
	}
	owners := make([]owner, 0, len(byOwner))
	for o := range byOwner {
		owners = append(owners, o)
	}
	sort.Slice(owners, func(i, j int) bool { return owners[i].String() < owners[j].String() })

	var b strings.Builder
	fmt.Fprintf(&b, "no free subnet in %s through %s (%d slots): every slot is reserved by a live test process",
		first, last, len(pool))
	for _, o := range owners {
		prefixes := byOwner[o]
		sort.Strings(prefixes)
		fmt.Fprintf(&b, "\n  %s holds %d: %s", o.String(), len(prefixes), summarizePrefixes(prefixes))
	}
	fmt.Fprintf(&b, "\nthe reservations are files under %s; a reservation whose process is gone is reclaimed on the next allocation, so stop the processes listed above or wait for them to finish and allocate again",
		subnetStateDir)
	return errors.New(b.String())
}

func summarizePrefixes(prefixes []string) string {
	const shown = 3
	if len(prefixes) <= shown {
		return strings.Join(prefixes, ", ")
	}
	return fmt.Sprintf("%s, ... (%d more)", strings.Join(prefixes[:shown], ", "), len(prefixes)-shown)
}

func cleanSubnetReservations(logf func(format string, args ...any)) {
	if _, err := os.Stat(subnetStateDir); err != nil {
		return
	}
	unlock, err := defaultSubnetStore.lock()
	if err != nil {
		logf("cleanup: locking subnet reservations: %v", err)
		return
	}
	defer unlock()
	if _, err := defaultSubnetStore.scan(); err != nil {
		logf("cleanup: reading subnet reservations: %v", err)
	}
}

func (s subnetStore) releaseBlock(indices [3]int, o owner) {
	subnetMu.Lock()
	defer subnetMu.Unlock()
	unlock, err := s.lock()
	if err != nil {
		return
	}
	defer unlock()
	for _, index := range indices {
		s.releaseFile(strconv.Itoa(index), o)
	}
}

func (s subnetStore) releaseIndex(index int, o owner) {
	subnetMu.Lock()
	defer subnetMu.Unlock()
	unlock, err := s.lock()
	if err != nil {
		return
	}
	defer unlock()
	s.releaseFile(strconv.Itoa(index), o)
}

func (s subnetStore) releasePrefix(prefix netip.Prefix, o owner) {
	subnetMu.Lock()
	defer subnetMu.Unlock()
	unlock, err := s.lock()
	if err != nil {
		return
	}
	defer unlock()
	s.releaseFile(subnetPrefixFileName(prefix), o)
}

// releaseFile removes the reservation file when it still names o, so a file
// re-reserved by another owner is left alone.
func (s subnetStore) releaseFile(name string, o owner) {
	data, err := os.ReadFile(filepath.Join(s.dir, name))
	if err != nil {
		return
	}
	if got, ok := parseOwnerValue(string(data)); ok && got == o {
		_ = os.Remove(filepath.Join(s.dir, name))
	}
}

func (s subnetStore) lock() (func(), error) {
	if err := os.MkdirAll(s.dir, 0o700); err != nil { //tmp:allow host-wide subnet reservations shared by concurrent checkouts
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(s.dir, subnetLockName), os.O_CREATE|os.O_RDWR, 0o600) //tmp:allow host-wide subnet reservations shared by concurrent checkouts
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}

func routedSubnet(index int) string {
	return routedSubnetPrefix(index).String()
}

func routedSubnetPrefix(index int) netip.Prefix {
	return netip.PrefixFrom(
		netip.AddrFrom4([4]byte{198, byte(18 + index/256), byte(index % 256), 0}),
		24,
	)
}

func privateSubnetPrefix(index int) netip.Prefix {
	return netip.PrefixFrom(
		netip.AddrFrom4([4]byte{10, 213, byte(index), 0}),
		24,
	)
}

func (s subnetStore) routedPath(index int) string {
	return filepath.Join(s.dir, strconv.Itoa(index))
}

func (s subnetStore) prefixPath(prefix netip.Prefix) string {
	return filepath.Join(s.dir, subnetPrefixFileName(prefix))
}

func subnetPrefixFileName(prefix netip.Prefix) string {
	return subnetPrefixFilePrefix + strings.ReplaceAll(prefix.Masked().String(), "/", "_")
}

func parseSubnetPrefixName(name string) (netip.Prefix, bool) {
	if !strings.HasPrefix(name, subnetPrefixFilePrefix) {
		return netip.Prefix{}, false
	}
	rest := strings.TrimPrefix(name, subnetPrefixFilePrefix)
	slash := strings.LastIndex(rest, "_")
	if slash <= 0 || slash == len(rest)-1 {
		return netip.Prefix{}, false
	}
	prefix, err := netip.ParsePrefix(rest[:slash] + "/" + rest[slash+1:])
	if err != nil {
		return netip.Prefix{}, false
	}
	return prefix, true
}
