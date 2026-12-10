package harness

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// TestOwnerMarkerIsANameMarker checks that the label value uses the same "ape2e-<pid>-<start>-pidns<inode>" form as a project name.
func TestOwnerMarkerIsANameMarker(t *testing.T) {
	marker := OwnerMarker()
	got, ok := parseOwner(marker)
	if !ok {
		t.Fatalf("parseOwner(%q) did not find an owner marker", marker)
	}
	if got != currentOwner() {
		t.Fatalf("parseOwner(%q) = %+v, want %+v", marker, got, currentOwner())
	}
	if ownerGone(marker) {
		t.Fatalf("ownerGone(%q) = true; the owner is this live process", marker)
	}
}

// TestRuntimeRootOfMatchesAnyParent checks that a process is recognized by the
// owner marker in its runtime root's base name, whatever the parent is.
func TestRuntimeRootOfMatchesAnyParent(t *testing.T) {
	root := filepath.Join("/some/earlier/run", "ape2e-"+currentOwner().String()+"-abc")
	got, ok := runtimeRootOf(map[string]string{"PEERS_TEST_RUNTIME_ROOT": root})
	if !ok || got != root {
		t.Fatalf("runtimeRootOf = %q, %v, want %q, true", got, ok, root)
	}
	if _, ok := runtimeRootOf(map[string]string{"PEERS_TEST_RUNTIME_ROOT": "/some/earlier/run/plain"}); ok {
		t.Fatal("runtimeRootOf accepted a root without the owner marker")
	}
	if _, ok := runtimeRootOf(map[string]string{}); ok {
		t.Fatal("runtimeRootOf accepted a process without a runtime root")
	}
}

// TestRuntimeRootsUnderFindsRootsInEveryParent checks that discovery finds the
// ape2e-* directories under every parent, once, and skips the rest.
func TestRuntimeRootsUnderFindsRootsInEveryParent(t *testing.T) {
	first, second := t.TempDir(), t.TempDir()
	roots := []string{
		filepath.Join(first, "ape2e-1-1-pidns0-one"),
		filepath.Join(second, "ape2e-2-2-pidns0-two"),
	}
	for _, dir := range roots {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
	}
	if err := os.Mkdir(filepath.Join(first, "not-a-root"), 0o700); err != nil {
		t.Fatalf("creating a directory the scan must skip: %v", err)
	}

	got, err := runtimeRootsUnder([]string{first, second, first})
	if err != nil {
		t.Fatalf("runtimeRootsUnder: %v", err)
	}
	slices.Sort(got)
	slices.Sort(roots)
	if !slices.Equal(got, roots) {
		t.Fatalf("runtimeRootsUnder = %v, want %v", got, roots)
	}
}

// TestRemoveRuntimeRootPathsUsesTheOwnerMarker checks that a directory whose
// owner is gone is removed under any parent and a live owner's directory stays.
func TestRemoveRuntimeRootPathsUsesTheOwnerMarker(t *testing.T) {
	parent := t.TempDir()
	dead := filepath.Join(parent, "ape2e-"+(owner{pid: 999999999, start: 1, ns: currentOwner().ns}).String()+"-dead")
	live := filepath.Join(parent, "ape2e-"+currentOwner().String()+"-live")
	for _, dir := range []string{dead, live} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatalf("creating %s: %v", dir, err)
		}
	}

	removeRuntimeRootPaths([]string{dead, live}, func(format string, args ...any) { t.Logf(format, args...) })

	if _, err := os.Stat(dead); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat %s after cleanup: err = %v, want the directory removed", dead, err)
	}
	if _, err := os.Stat(live); err != nil {
		t.Fatalf("stat %s after cleanup: %v, want the live owner's directory kept", live, err)
	}
}

// TestDeadDockerIDsKeepsLiveOwners checks that the cleanup removes only resources whose owner is gone, with the owner label deciding when the project name carries no marker.
func TestDeadDockerIDsKeepsLiveOwners(t *testing.T) {
	live := OwnerMarker()
	dead := "ape2e-" + (owner{pid: 999999999, start: 1, ns: currentOwner().ns}).String()
	resources := []dockerResource{
		// A project from a compose file: the name has no marker and the label names the owner.
		{id: "compose-live", name: "compose-live_plain_1", project: "ape2e-t0001-abcdef", owner: live},
		{id: "compose-dead", name: "compose-dead_plain_1", project: "ape2e-t0001-abcdef", owner: dead},
		// Harness projects: the name carries the marker and there is no label.
		{id: "harness-live", project: live},
		{id: "harness-dead", project: dead},
		// The label wins over a project name that parses the other way.
		{id: "label-live-name-dead", project: dead, owner: live},
		// A resource without a marker has an unknown owner and is left alone.
		{id: "unknown", project: "ape2e-legacy-abcdef"},
	}

	got := deadDockerIDs(resources)
	want := []string{"compose-dead", "harness-dead"}
	if !slices.Equal(got, want) {
		t.Fatalf("deadDockerIDs = %v, want %v", got, want)
	}
}

// TestParseDockerResourcesReadsOwnerLabel checks the listing parser keeps the
// owner label, including a volume line whose name field is empty and a line
// with an empty owner label.
func TestParseDockerResourcesReadsOwnerLabel(t *testing.T) {
	const marker = "ape2e-123-456-pidns789"
	resources := parseDockerResources([]string{
		"abc|proj_plain_1|proj|" + marker,
		"def|proj_plain_1|proj|",
		"pair-vol||proj|" + marker,
	})
	if len(resources) != 3 {
		t.Fatalf("parseDockerResources returned %d resources, want 3", len(resources))
	}
	if got := resources[0]; got.id != "abc" || got.name != "proj_plain_1" || got.project != "proj" || got.owner != marker {
		t.Errorf("container resource = %+v, want id/name/project/owner filled", got)
	}
	if got := resources[1]; got.owner != "" || got.project != "proj" {
		t.Errorf("resource without an owner label = %+v, want an empty owner and the project kept", got)
	}
	if got := resources[2]; got.id != "pair-vol" || got.name != "pair-vol" || got.project != "proj" || got.owner != marker {
		t.Errorf("volume resource = %+v, want the name as id and name, with project and owner", got)
	}
}
