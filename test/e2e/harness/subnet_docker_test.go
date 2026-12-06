package harness

import (
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeDockerNetwork installs a fake docker on PATH that reports one network
// using subnet, so a test can drive the allocator's Docker-network check
// without Docker.
func fakeDockerNetwork(t *testing.T, subnet string) {
	t.Helper()
	dir := t.TempDir()
	script := fmt.Sprintf(`#!/bin/sh
case "$1 $2" in
"network ls") echo fakeid ;;
"network inspect") echo %q ;;
*) exit 1 ;;
esac
`, subnet)
	path := filepath.Join(dir, "docker")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatalf("writing the fake docker: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// fakeDockerFailure installs a fake docker on PATH that cannot list networks,
// so a test can check the allocator fails instead of handing out a prefix blind.
func fakeDockerFailure(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	script := "#!/bin/sh\necho 'cannot connect to the Docker daemon' >&2\nexit 1\n"
	path := filepath.Join(dir, "docker")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatalf("writing the fake docker: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// TestReserveSubnetPrefixSkipsExistingDockerNetwork checks the allocator skips a
// prefix a Docker network already uses, so a network a stopped run left behind
// keeps its prefix out of use.
func TestReserveSubnetPrefixSkipsExistingDockerNetwork(t *testing.T) {
	pool := testSubnetPrefixes(1)
	held := pool[0]
	fakeDockerNetwork(t, held.String())

	got, err := (subnetStore{dir: t.TempDir()}).reservePrefix(currentOwner(), pool)
	if err != nil {
		t.Fatalf("reserving from the pool: %v", err)
	}
	if got == held {
		t.Fatalf("reserved %s, which a Docker network already uses", got)
	}
	if got != pool[1] {
		t.Fatalf("reserved %s, want %s, the next prefix no Docker network uses", got, pool[1])
	}
}

// TestReserveSubnetPrefixSkipsPartiallyOverlappingDockerNetwork checks the
// allocator skips every slot inside a Docker network's subnet, not only one that
// matches it exactly.
func TestReserveSubnetPrefixSkipsPartiallyOverlappingDockerNetwork(t *testing.T) {
	// The /25 covers 198.18.0.0 through 198.18.0.127, so the first free /28 in
	// the pool is 198.18.0.128/28.
	fakeDockerNetwork(t, "198.18.0.0/25")

	got, err := (subnetStore{dir: t.TempDir()}).reservePrefix(currentOwner(), testSubnetPrefixes(1))
	if err != nil {
		t.Fatalf("reserving from the pool: %v", err)
	}
	want := netip.MustParsePrefix("198.18.0.128/28")
	if got != want {
		t.Fatalf("reserved %s, want %s, the first slot outside the Docker network's /25", got, want)
	}
}

// TestReserveSubnetPrefixAllowsAdjacentDockerNetwork checks a slot next to a
// Docker network's subnet, which does not overlap it, is still handed out.
func TestReserveSubnetPrefixAllowsAdjacentDockerNetwork(t *testing.T) {
	held := testSubnetPrefixes(1)[0]
	fakeDockerNetwork(t, held.String())

	got, err := (subnetStore{dir: t.TempDir()}).reservePrefix(currentOwner(), testSubnetPrefixes(1))
	if err != nil {
		t.Fatalf("reserving from the pool: %v", err)
	}
	want := netip.MustParsePrefix("198.18.0.16/28")
	if got != want {
		t.Fatalf("reserved %s, want the adjacent slot %s", got, want)
	}
}

// TestReserveSubnetBlockSkipsExistingDockerNetwork checks the routed allocator
// skips a three-/24 block when any of its /24s overlaps a Docker network.
func TestReserveSubnetBlockSkipsExistingDockerNetwork(t *testing.T) {
	// routedSubnetPrefix(routedSubnetSkip) is the first /24 the routed allocator
	// offers, so its block is the one the allocator tries first.
	held := routedSubnetPrefix(routedSubnetSkip)
	fakeDockerNetwork(t, held.String())

	block, err := (subnetStore{dir: t.TempDir()}).reserveBlock(currentOwner())
	if err != nil {
		t.Fatalf("reserving a block: %v", err)
	}
	if block[0] == routedSubnetSkip {
		t.Fatalf("reserved the block starting at %s, which a Docker network already uses", held)
	}
	if want := routedSubnetSkip + routedSubnetStride; block[0] != want {
		t.Fatalf("reserved the block at index %d, want %d, the next block no Docker network uses", block[0], want)
	}
}

// TestDockerNetworkSubnetsSkipsVanishedNetwork checks a network removed between
// the listing and the inspect does not fail the read: the bulk inspect fails,
// and the one-by-one fallback keeps the network that remains and skips the one
// that is gone.
func TestDockerNetworkSubnetsSkipsVanishedNetwork(t *testing.T) {
	dir := t.TempDir()
	script := `#!/bin/sh
case "$1 $2" in
"network ls") echo "goodid goneid" ;;
"network inspect")
  case " $* " in
  *" goodid goneid "*) echo "network goneid not found" >&2; echo 198.18.0.0/28; exit 1 ;;
  *" goneid "*) echo "network goneid not found" >&2; exit 1 ;;
  *) echo 198.18.0.0/28 ;;
  esac ;;
*) exit 1 ;;
esac
`
	path := filepath.Join(dir, "docker")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatalf("writing the fake docker: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	got, err := dockerNetworkSubnets()
	if err != nil {
		t.Fatalf("dockerNetworkSubnets: %v", err)
	}
	want := netip.MustParsePrefix("198.18.0.0/28")
	if len(got) != 1 || got[0] != want {
		t.Fatalf("dockerNetworkSubnets = %v, want the surviving network's %s", got, want)
	}
}

// TestReserveSubnetPrefixFailsWhenDockerNetworksUnreadable checks a reservation
// fails with the read error rather than handing out a prefix blind.
func TestReserveSubnetPrefixFailsWhenDockerNetworksUnreadable(t *testing.T) {
	fakeDockerFailure(t)
	_, err := (subnetStore{dir: t.TempDir()}).reservePrefix(currentOwner(), testSubnetPrefixes(1))
	if err == nil {
		t.Fatal("the allocator handed out a prefix although it could not list Docker's networks")
	}
	if !strings.Contains(err.Error(), "Docker") {
		t.Errorf("the error does not name the Docker read failure: %v", err)
	}
}
