//go:build linux

package relay

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// memoryTree builds the files of a fake /proc and /sys and roots the reading at
// their parent.
func memoryTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, body := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("create %s: %v", filepath.Dir(path), err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	old := memoryRoot
	memoryRoot = root
	t.Cleanup(func() { memoryRoot = old })
	return root
}

// memoryFixtures returns the files of one fake tree with its entries replaced
// by extra.
func memoryFixtures(extra map[string]string) map[string]string {
	files := map[string]string{
		"proc/self/cgroup":                   "0::/app\n",
		"proc/self/mountinfo":                "30 20 0:26 / /sys/fs/cgroup rw,nosuid - cgroup2 cgroup2 rw,nsdelegate\n",
		"proc/meminfo":                       "MemTotal: 8192 kB\n",
		"sys/fs/cgroup/memory.max":           "max\n",
		"sys/fs/cgroup/app/memory.max":       "max\n",
		"sys/fs/cgroup/app/child/memory.max": "max\n",
	}
	for name, body := range extra {
		files[name] = body
	}
	return files
}

// TestPlatformMemoryCgroupV2 checks the limit of the cgroup itself.
func TestPlatformMemoryCgroupV2(t *testing.T) {
	memoryTree(t, memoryFixtures(map[string]string{
		"sys/fs/cgroup/app/memory.max": "1048576\n",
	}))
	n, source, err := platformMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 1048576 || source != "cgroup" {
		t.Fatalf("got %d from %s, want 1048576 from cgroup", n, source)
	}
}

// TestPlatformMemoryCgroupV2Ancestor checks that the smallest limit at an
// ancestor wins.
func TestPlatformMemoryCgroupV2Ancestor(t *testing.T) {
	memoryTree(t, memoryFixtures(map[string]string{
		"proc/self/cgroup":                   "0::/app/child\n",
		"sys/fs/cgroup/app/memory.max":       "2097152\n",
		"sys/fs/cgroup/app/child/memory.max": "4194304\n",
	}))
	n, source, err := platformMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 2097152 || source != "cgroup" {
		t.Fatalf("got %d from %s, want 2097152 from cgroup", n, source)
	}
}

// TestPlatformMemoryCgroupV2MaxFallsToMemTotal checks a hierarchy without a
// limit.
func TestPlatformMemoryCgroupV2MaxFallsToMemTotal(t *testing.T) {
	memoryTree(t, memoryFixtures(nil))
	n, source, err := platformMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 8192*1024 || source != "system" {
		t.Fatalf("got %d from %s, want %d from system", n, source, 8192*1024)
	}
}

// TestPlatformMemoryCgroupV2MountRoot checks a mount whose root is not the
// hierarchy root, as in a container without a cgroup namespace.
func TestPlatformMemoryCgroupV2MountRoot(t *testing.T) {
	memoryTree(t, map[string]string{
		"proc/self/cgroup":             "0::/container/app/sub\n",
		"proc/self/mountinfo":          "30 20 0:26 /container/app /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n",
		"proc/meminfo":                 "MemTotal: 8192 kB\n",
		"sys/fs/cgroup/memory.max":     "max\n",
		"sys/fs/cgroup/sub/memory.max": "524288\n",
	})
	n, source, err := platformMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 524288 || source != "cgroup" {
		t.Fatalf("got %d from %s, want 524288 from cgroup", n, source)
	}
}

// cgroupV1Fixtures returns a v1-only tree with the given limit file.
func cgroupV1Fixtures(limit string) map[string]string {
	return map[string]string{
		"proc/self/cgroup":    "4:memory:/app\n",
		"proc/self/mountinfo": "31 30 0:26 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n",
		"proc/meminfo":        "MemTotal: 8192 kB\n",
		"sys/fs/cgroup/memory/app/memory.limit_in_bytes": limit,
	}
}

// TestPlatformMemoryCgroupV1 checks a v1 limit.
func TestPlatformMemoryCgroupV1(t *testing.T) {
	memoryTree(t, cgroupV1Fixtures("524288\n"))
	n, source, err := platformMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 524288 || source != "cgroup" {
		t.Fatalf("got %d from %s, want 524288 from cgroup", n, source)
	}
}

// TestPlatformMemoryCgroupV1NoLimit checks the value that means no limit.
func TestPlatformMemoryCgroupV1NoLimit(t *testing.T) {
	memoryTree(t, cgroupV1Fixtures("4611686018427387904\n"))
	n, source, err := platformMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 8192*1024 || source != "system" {
		t.Fatalf("got %d from %s, want the system value", n, source)
	}
}

// TestPlatformMemoryHybrid checks a hierarchy where v2 sets no limit and v1
// sets one.
func TestPlatformMemoryHybrid(t *testing.T) {
	files := memoryFixtures(map[string]string{
		"proc/self/cgroup":                               "0::/app\n4:memory:/app\n",
		"proc/self/mountinfo":                            "30 20 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n31 30 0:27 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n",
		"sys/fs/cgroup/memory/app/memory.limit_in_bytes": "262144\n",
	})
	memoryTree(t, files)
	n, source, err := platformMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 262144 || source != "cgroup" {
		t.Fatalf("got %d from %s, want 262144 from cgroup", n, source)
	}
}

// TestPlatformMemoryNoCgroupLine checks a host without a cgroup entry.
func TestPlatformMemoryNoCgroupLine(t *testing.T) {
	memoryTree(t, memoryFixtures(map[string]string{
		"proc/self/cgroup": "\n",
	}))
	n, source, err := platformMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 8192*1024 || source != "system" {
		t.Fatalf("got %d from %s, want the system value", n, source)
	}
}

// TestPlatformMemoryNoMatchingMount checks a host without a matching mount.
func TestPlatformMemoryNoMatchingMount(t *testing.T) {
	memoryTree(t, memoryFixtures(map[string]string{
		"proc/self/mountinfo": "30 20 0:26 / / rw - ext4 /dev/root rw\n",
	}))
	n, source, err := platformMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 8192*1024 || source != "system" {
		t.Fatalf("got %d from %s, want the system value", n, source)
	}
}

// TestPlatformMemoryMalformedMax checks that a malformed limit names its file.
func TestPlatformMemoryMalformedMax(t *testing.T) {
	root := memoryTree(t, memoryFixtures(map[string]string{
		"sys/fs/cgroup/app/memory.max": "lots\n",
	}))
	_, _, err := platformMemory()
	if err == nil {
		t.Fatal("a malformed memory.max was accepted")
	}
	path := filepath.Join(root, "sys/fs/cgroup/app/memory.max")
	if !strings.Contains(err.Error(), path) {
		t.Fatalf("error %q does not name %s", err, path)
	}
}

// TestPlatformMemoryMalformedV1Limit checks that a malformed v1 limit names its
// file.
func TestPlatformMemoryMalformedV1Limit(t *testing.T) {
	root := memoryTree(t, cgroupV1Fixtures("lots\n"))
	_, _, err := platformMemory()
	if err == nil {
		t.Fatal("a malformed memory.limit_in_bytes was accepted")
	}
	path := filepath.Join(root, "sys/fs/cgroup/memory/app/memory.limit_in_bytes")
	if !strings.Contains(err.Error(), path) {
		t.Fatalf("error %q does not name %s", err, path)
	}
}

// TestPlatformMemoryMissingMemTotal checks that a meminfo without MemTotal
// names its file.
func TestPlatformMemoryMissingMemTotal(t *testing.T) {
	root := memoryTree(t, memoryFixtures(map[string]string{
		"proc/meminfo": "MemFree: 1 kB\n",
	}))
	_, _, err := platformMemory()
	if err == nil {
		t.Fatal("a meminfo without MemTotal was accepted")
	}
	path := filepath.Join(root, "proc/meminfo")
	if !strings.Contains(err.Error(), path) {
		t.Fatalf("error %q does not name %s", err, path)
	}
}
