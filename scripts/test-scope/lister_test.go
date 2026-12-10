package main

import (
	"os"
	"path/filepath"
	"testing"
)

// TestRealListerReadsNamesWithoutCompiling reads a testdata module whose package
// does not type-check. go list still lists the test files and go/parser still
// reads the declarations, so the names are available without a build.
func TestRealListerReadsNamesWithoutCompiling(t *testing.T) {
	l := realLister{Dir: filepath.Join("testdata", "mod")}
	got, err := l.unitTests("./foo")
	if err != nil {
		t.Fatalf("unitTests: %v", err)
	}
	for _, name := range []string{"TestGood", "TestBroken"} {
		if !got.plain[name] {
			t.Errorf("plain names = %v, missing %s", sortedKeys(got.plain), name)
		}
	}
	if got.plain["TestMain"] {
		t.Errorf("plain names = %v, TestMain is not a test", sortedKeys(got.plain))
	}
}

// TestRealListerAssignsTaggedOnlyName checks that a test declared only under
// peers_testenv lands in the tagged set, not the plain one.
func TestRealListerAssignsTaggedOnlyName(t *testing.T) {
	l := realLister{Dir: filepath.Join("testdata", "mod")}
	got, err := l.unitTests("./foo")
	if err != nil {
		t.Fatalf("unitTests: %v", err)
	}
	if !got.tagged["TestTaggedHook"] {
		t.Errorf("tagged names = %v, missing TestTaggedHook", sortedKeys(got.tagged))
	}
	if got.plain["TestTaggedHook"] {
		t.Error("TestTaggedHook is in the plain set; it needs peers_testenv")
	}
}

// TestRealListerReadsE2ENamesWithoutRunningTestMain checks that e2e names are
// read from the files go list reports without building and running the test
// binary, whose TestMain writes a marker.
func TestRealListerReadsE2ENamesWithoutRunningTestMain(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "testmain-ran")
	t.Setenv("SCOPE_TEST_MAIN_MARKER", marker)
	l := realLister{Dir: filepath.Join("testdata", "mod")}
	names, err := l.e2eTests("./bar")
	if err != nil {
		t.Fatalf("e2eTests: %v", err)
	}
	found := false
	for _, name := range names {
		if name == "TestBar" {
			found = true
		}
		if name == "TestMain" {
			t.Errorf("e2eTests = %v, TestMain is not a test", names)
		}
	}
	if !found {
		t.Errorf("e2eTests = %v, missing TestBar", names)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Error("e2eTests ran the package's TestMain; it must read names without running a test binary")
	}
}
