package directory

import (
	"errors"
	"os"
	"testing"

	"github.com/wangzw/peers/internal/config"
)

// TestMain keeps direct writer tests that run without a loaded configuration
// working: EnsureStateDir reports ErrNotLoaded then, while tests that load a
// configuration exercise the real call.
func TestMain(m *testing.M) {
	ensureStateDir = func() error {
		err := config.EnsureStateDir()
		if errors.Is(err, config.ErrNotLoaded) {
			return nil
		}
		return err
	}
	os.Exit(m.Run())
}
