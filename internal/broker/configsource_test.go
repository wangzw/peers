package broker

import (
	"slices"
	"testing"

	"github.com/wangzw/peers/internal/config"
)

// TestPackageConfigSatisfiesConfigSource checks at compile time that
// PackageConfig implements ConfigSource.
func TestPackageConfigSatisfiesConfigSource(t *testing.T) {
	var _ = ConfigSource(PackageConfig())
}

// TestConfigSourceRelaysMatchConfig checks that PackageConfig forwards the relay
// entry list to the config package.
func TestConfigSourceRelaysMatchConfig(t *testing.T) {
	got := PackageConfig().Relays()
	want := config.Relays()
	if !slices.Equal(got, want) {
		t.Fatalf("PackageConfig().Relays() = %v, want config.Relays() %v", got, want)
	}
}
