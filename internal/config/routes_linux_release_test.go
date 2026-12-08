//go:build !peers_testenv && linux

package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// TestNetDirIgnoredInReleaseBuild checks that a release build keeps the real
// reader and the real interface lookup and never serves a PEERS_TEST_NET_DIR
// view.
func TestNetDirIgnoredInReleaseBuild(t *testing.T) {
	dir := t.TempDir()
	route := "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT\n" +
		"fictional0\t00000000\t0100000A\t0003\t0\t0\t0\t00000000\t0\t0\t0\n"
	if err := os.WriteFile(filepath.Join(dir, "route"), []byte(route), 0o644); err != nil {
		t.Fatalf("write route: %v", err)
	}
	t.Setenv("PEERS_TEST_NET_DIR", dir)

	if got, want := reflect.ValueOf(routeReadFile).Pointer(), reflect.ValueOf(os.ReadFile).Pointer(); got != want {
		t.Fatal("routeReadFile is not os.ReadFile in a release build")
	}
	if got, want := reflect.ValueOf(routeInterfaceAddrs).Pointer(), reflect.ValueOf(interfaceAddresses).Pointer(); got != want {
		t.Fatal("routeInterfaceAddrs is not interfaceAddresses in a release build")
	}

	if _, err := defaultRouteAddresses(); err != nil && strings.Contains(err.Error(), "fictional0") {
		t.Fatalf("release build read the PEERS_TEST_NET_DIR view: %v", err)
	}
}
