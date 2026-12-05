package relay

import (
	"math"
	"os"
	"strconv"
	"strings"
)

// availableMemory returns the bytes available to the relay, the source
// "cgroup" or "system", and an error naming the file or call it tried when the
// platform reading fails. A GOMEMLIMIT byte count smaller than the platform
// value replaces it; the source stays the platform's.
func availableMemory() (int64, string, error) {
	if n, source, ok, err := testMemoryOverride(); ok || err != nil {
		return n, source, err
	}
	n, source, err := readPlatformMemory()
	if err != nil {
		return 0, "", err
	}
	if limit, ok := memoryLimitFromEnv(os.Getenv("GOMEMLIMIT")); ok && limit < n {
		n = limit
	}
	return n, source, nil
}

// readPlatformMemory reads the memory available from the platform; tests
// replace it and production never does.
var readPlatformMemory = platformMemory

// memoryLimitFromEnv parses value in the runtime's GOMEMLIMIT syntax: a decimal
// byte count with an optional B, KiB, MiB, GiB or TiB suffix. off, empty and
// other values report no limit.
func memoryLimitFromEnv(value string) (int64, bool) {
	if value == "" || value == "off" {
		return 0, false
	}
	units := []struct {
		suffix string
		mult   int64
	}{
		{"TiB", 1 << 40},
		{"GiB", 1 << 30},
		{"MiB", 1 << 20},
		{"KiB", 1 << 10},
		{"B", 1},
	}
	mult := int64(1)
	number := value
	for _, unit := range units {
		if strings.HasSuffix(value, unit.suffix) {
			mult = unit.mult
			number = strings.TrimSuffix(value, unit.suffix)
			break
		}
	}
	n, err := strconv.ParseInt(number, 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64/mult {
		return 0, false
	}
	return n * mult, true
}
