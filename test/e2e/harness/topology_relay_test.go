package harness

import (
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// relayComposeDoc is the part of relay.yaml the topology tests read.
type relayComposeDoc struct {
	Services map[string]relayComposeService `yaml:"services"`
	Networks map[string]relayComposeNetwork `yaml:"networks"`
}

type relayComposeService struct {
	Image    string   `yaml:"image"`
	Hostname string   `yaml:"hostname"`
	Init     bool     `yaml:"init"`
	CapAdd   []string `yaml:"cap_add"`
	CapDrop  []string `yaml:"cap_drop"`
	Volumes  []string `yaml:"volumes"`
	Networks []string `yaml:"networks"`
	Profiles []string `yaml:"profiles"`
}

type relayComposeNetwork struct {
	Internal bool `yaml:"internal"`
}

func readRelayCompose(t *testing.T) relayComposeDoc {
	t.Helper()
	path, err := composeSourcePath("relay.yaml")
	if err != nil {
		t.Fatalf("locating relay.yaml: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading relay.yaml: %v", err)
	}
	var doc relayComposeDoc
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("parsing relay.yaml: %v", err)
	}
	return doc
}

// TestRelayComposeProfilesSelectTheTopoRelayNodes checks that the profile a
// TopoRelay starts with selects exactly the nodes it names, at every size.
func TestRelayComposeProfilesSelectTheTopoRelayNodes(t *testing.T) {
	doc := readRelayCompose(t)
	for brokers := 2; brokers <= 4; brokers++ {
		for relays := 1; relays <= 2; relays++ {
			t.Run(fmt.Sprintf("brokers=%d,relays=%d", brokers, relays), func(t *testing.T) {
				topo := TopoRelay(brokers, relays)
				active := map[string]bool{}
				for _, profile := range strings.Split(topo.env["COMPOSE_PROFILES"], ",") {
					if profile != "" {
						active[profile] = true
					}
				}
				var selected []string
				for service, def := range doc.Services {
					if len(def.Profiles) == 0 || anyProfileActive(active, def.Profiles) {
						selected = append(selected, service)
					}
				}
				sort.Strings(selected)
				want := append([]string(nil), topo.nodes...)
				sort.Strings(want)
				if !slices.Equal(selected, want) {
					t.Fatalf("COMPOSE_PROFILES=%q selects %v, want %v", topo.env["COMPOSE_PROFILES"], selected, want)
				}
			})
		}
	}
}

func anyProfileActive(active map[string]bool, profiles []string) bool {
	for _, profile := range profiles {
		if active[profile] {
			return true
		}
	}
	return false
}

// TestRelayComposeNodesShareTheFlatNetwork checks that every relay.yaml service
// runs the e2e image, mounts its control directory, sits on the internal net,
// adds no network capability and drops NET_RAW.
func TestRelayComposeNodesShareTheFlatNetwork(t *testing.T) {
	doc := readRelayCompose(t)
	network, ok := doc.Networks["net"]
	if !ok {
		t.Fatal("relay.yaml has no network net")
	}
	if !network.Internal {
		t.Fatal("network net is not internal")
	}
	for name, service := range doc.Services {
		upper := strings.ToUpper(name)
		if want := "${E2E_IMAGE}"; service.Image != want {
			t.Errorf("service %s: image = %q, want %q", name, service.Image, want)
		}
		if want := fmt.Sprintf("${%s_NAME:-%s}", upper, name); service.Hostname != want {
			t.Errorf("service %s: hostname = %q, want %q", name, service.Hostname, want)
		}
		if !service.Init {
			t.Errorf("service %s: init is not true", name)
		}
		for _, capability := range []string{"NET_ADMIN", "NET_RAW"} {
			if slices.Contains(service.CapAdd, capability) {
				t.Errorf("service %s: cap_add names %s", name, capability)
			}
		}
		if !slices.Contains(service.CapDrop, "NET_RAW") {
			t.Errorf("service %s: cap_drop lacks NET_RAW", name)
		}
		wantVolume := fmt.Sprintf("${CTL_%s}:/ctl", upper)
		if !slices.Contains(service.Volumes, wantVolume) {
			t.Errorf("service %s: volumes %v lack %q", name, service.Volumes, wantVolume)
		}
		if !slices.Equal(service.Networks, []string{"net"}) {
			t.Errorf("service %s: networks = %v, want [net]", name, service.Networks)
		}
	}
}

// TestTopoRelayPanicsOutsideTheRanges checks that brokers outside 2 to 4 and
// relays outside 1 to 2 panic.
func TestTopoRelayPanicsOutsideTheRanges(t *testing.T) {
	for _, tc := range []struct{ brokers, relays int }{
		{1, 1}, {5, 1}, {2, 0}, {2, 3},
	} {
		t.Run(fmt.Sprintf("brokers=%d,relays=%d", tc.brokers, tc.relays), func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("TopoRelay(%d, %d) did not panic", tc.brokers, tc.relays)
				}
			}()
			TopoRelay(tc.brokers, tc.relays)
		})
	}
}

// TestTopoRelaySelfSignedMatchesTopoRelay checks that the self-signed variant
// has TopoRelay's nodes, compose file and profiles and runs its relay nodes in
// self-signed mode where TopoRelay runs them behind the gateway.
func TestTopoRelaySelfSignedMatchesTopoRelay(t *testing.T) {
	for brokers := 2; brokers <= 4; brokers++ {
		for relays := 1; relays <= 2; relays++ {
			t.Run(fmt.Sprintf("brokers=%d,relays=%d", brokers, relays), func(t *testing.T) {
				gateway := TopoRelay(brokers, relays)
				signed := TopoRelaySelfSigned(brokers, relays)
				if !slices.Equal(gateway.nodes, signed.nodes) {
					t.Fatalf("nodes = %v, want TopoRelay's %v", signed.nodes, gateway.nodes)
				}
				if gateway.file != signed.file {
					t.Fatalf("compose file = %q, want TopoRelay's %q", signed.file, gateway.file)
				}
				if gateway.env["COMPOSE_PROFILES"] != signed.env["COMPOSE_PROFILES"] {
					t.Fatalf("profiles = %q, want TopoRelay's %q", signed.env["COMPOSE_PROFILES"], gateway.env["COMPOSE_PROFILES"])
				}
				if got := relayModeOfTopology(signed); got != RelayModeSelfSigned {
					t.Fatalf("self-signed topology mode = %q, want self_signed", got)
				}
				if got := relayModeOfTopology(gateway); got != RelayModeGateway {
					t.Fatalf("gateway topology mode = %q, want gateway", got)
				}
			})
		}
	}
}

// TestTopoRelaySelfSignedPanicsOutsideTheRanges checks that the self-signed
// variant panics on the same out-of-range sizes as TopoRelay.
func TestTopoRelaySelfSignedPanicsOutsideTheRanges(t *testing.T) {
	for _, tc := range []struct{ brokers, relays int }{
		{1, 1}, {5, 1}, {2, 0}, {2, 3},
	} {
		t.Run(fmt.Sprintf("brokers=%d,relays=%d", tc.brokers, tc.relays), func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("TopoRelaySelfSigned(%d, %d) did not panic", tc.brokers, tc.relays)
				}
			}()
			TopoRelaySelfSigned(tc.brokers, tc.relays)
		})
	}
}
