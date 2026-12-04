package harness

import (
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
)

// TestRenderNetView pins the rendered files for the empty view, an IPv4 default
// route, an IPv6 default route and an Addrs4 override.
func TestRenderNetView(t *testing.T) {
	ifaces := map[string]netViewIface{
		"net":  {name: "eth0", index: 2, ipv6: []netip.Prefix{netip.MustParsePrefix("fd00::2/64")}},
		"virt": {name: "eth1", index: 3},
	}
	resolve := func(network string, _ bool) (netViewIface, error) {
		face, ok := ifaces[network]
		if !ok {
			return netViewIface{}, fmt.Errorf("no network %q", network)
		}
		return face, nil
	}

	cases := []struct {
		name string
		view NetView
		want map[string]string
	}{
		{
			name: "empty view",
			view: NetView{},
			want: map[string]string{
				"route":   procNetRouteHeader,
				"ifaddrs": "",
			},
		},
		{
			name: "IPv4 default route",
			view: NetView{Default4: "net"},
			want: map[string]string{
				"route":   procNetRouteHeader + "eth0\t00000000\t00000000\t0001\t0\t0\t0\t00000000\t0\t0\t0\n",
				"ifaddrs": "",
			},
		},
		{
			name: "dual-stack default routes",
			view: NetView{Default4: "net", Default6: "net"},
			want: map[string]string{
				"route":      procNetRouteHeader + "eth0\t00000000\t00000000\t0001\t0\t0\t0\t00000000\t0\t0\t0\n",
				"ipv6_route": zeroHex32 + " 00 " + zeroHex32 + " 00 " + zeroHex32 + " 00000000 00000000 00000000 00000000 eth0\n",
				"if_inet6":   "fd000000000000000000000000000002 2 40 00 00 eth0\n",
				"ifaddrs":    "",
			},
		},
		{
			name: "IPv4 address override",
			view: NetView{Default4: "net", Addrs4: map[string][]netip.Prefix{
				"net":  {netip.MustParsePrefix("172.18.0.200/16")},
				"virt": {netip.MustParsePrefix("172.19.0.200/16")},
			}},
			want: map[string]string{
				"route":   procNetRouteHeader + "eth0\t00000000\t00000000\t0001\t0\t0\t0\t00000000\t0\t0\t0\n",
				"ifaddrs": "eth0 172.18.0.200/16\neth1 172.19.0.200/16\n",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			files, err := renderNetView(tc.view, resolve)
			if err != nil {
				t.Fatalf("renderNetView: %v", err)
			}
			if len(files) != len(tc.want) {
				t.Fatalf("rendered %d files %v, want %d", len(files), keysOf(files), len(tc.want))
			}
			for name, want := range tc.want {
				got, ok := files[name]
				if !ok {
					t.Fatalf("no %s file; got %v", name, keysOf(files))
				}
				if string(got) != want {
					t.Errorf("%s:\n got %q\nwant %q", name, got, want)
				}
			}
		})
	}
}

// TestRenderNetViewUnknownNetwork checks that a view naming a network the node
// does not have is an error rather than a silently empty view.
func TestRenderNetViewUnknownNetwork(t *testing.T) {
	resolve := func(network string, _ bool) (netViewIface, error) {
		return netViewIface{}, fmt.Errorf("no network %q", network)
	}
	for _, view := range []NetView{
		{Default4: "bogus"},
		{Default6: "bogus"},
		{Addrs4: map[string][]netip.Prefix{"bogus": {netip.MustParsePrefix("172.18.0.2/16")}}},
	} {
		if _, err := renderNetView(view, resolve); err == nil {
			t.Fatalf("renderNetView(%+v) succeeded, want an unknown-network error", view)
		}
	}
}

// TestWriteNetViewFilesReplacesWhole checks that a rewrite replaces every file
// of the previous view and removes the IPv6 files a smaller view does not set.
func TestWriteNetViewFilesReplacesWhole(t *testing.T) {
	dir := t.TempDir()
	first := map[string][]byte{
		"route":      []byte("first-route"),
		"ipv6_route": []byte("first-v6-route"),
		"if_inet6":   []byte("first-inet6"),
		"ifaddrs":    []byte("first-addrs"),
	}
	writeNetViewFiles(t, dir, first)

	second := map[string][]byte{
		"route":   []byte("second-route"),
		"ifaddrs": []byte("second-addrs"),
	}
	writeNetViewFiles(t, dir, second)

	for name, want := range map[string]string{"route": "second-route", "ifaddrs": "second-addrs"} {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("reading %s: %v", name, err)
		}
		if string(got) != want {
			t.Errorf("%s = %q, want %q; the rewrite must replace the file whole", name, got, want)
		}
	}
	for _, name := range []string{"ipv6_route", "if_inet6"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("%s remains after a rewrite without it: %v", name, err)
		}
	}
}

func keysOf(files map[string][]byte) []string {
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	return names
}
