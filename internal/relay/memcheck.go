package relay

import (
	"fmt"
	"log/slog"
	"math"
	"os"
	"runtime/debug"

	relayserver "github.com/wangzw/peers/pkg/relay"
)

// memoryShare is the percentage of the memory available to the relay that the
// connection caps may need.
const memoryShare = 50

// memoryAvailable is the seam the memory check reads the memory available
// through; tests replace it and production never does.
var memoryAvailable = availableMemory

// setMemoryLimit is the seam the memory check sets the Go runtime's soft
// memory limit through; tests replace it and production never does.
var setMemoryLimit = debug.SetMemoryLimit

// memoryCheck compares the memory the connection caps need in mode with the
// memory available. It returns the status record's memory object and the
// memory_caps message, empty while the caps stay within the share. It logs the
// Warn line when they do not and an Info line when the memory cannot be read,
// and sets the runtime's soft memory limit to 90% of a cgroup limit when
// GOMEMLIMIT does not. It never refuses a start and never changes a configured
// value.
func memoryCheck(cfg Config, mode relayserver.Mode, log *slog.Logger) (Memory, string) {
	perRelayed := relayserver.PerRelayedConnection(mode)
	perOther := relayserver.PerOtherConnection(mode)
	required := requiredMemory(cfg.maxRelayed, cfg.maxConns, perRelayed, perOther)

	available, source, err := memoryAvailable()
	if err != nil {
		log.Info("relay: available memory unknown", "error", err)
		return Memory{
			Source:               "unknown",
			Required:             required,
			Share:                memoryShare,
			PerRelayedConnection: perRelayed,
		}, ""
	}
	if source == "cgroup" {
		if os.Getenv("GOMEMLIMIT") == "" {
			setMemoryLimit(softMemoryLimit(available))
		}
	}

	m := Memory{
		Available:            available,
		Source:               source,
		Required:             required,
		Share:                memoryShare,
		PerRelayedConnection: perRelayed,
	}
	if required <= available/2 {
		return m, ""
	}
	key, suggested, ok := suggestedCap(cfg, perRelayed, perOther, available/2)
	attrs := []any{"required", required, "available", available, "source", source, "share", memoryShare}
	if ok {
		attrs = append(attrs, "key", key, "suggested", suggested)
	}
	log.Warn("relay: configured caps may exceed memory", attrs...)
	return m, memoryCapsMessage(cfg, m, key, suggested, ok)
}

// softMemoryLimit returns 90% of n without overflowing.
func softMemoryLimit(n int64) int64 {
	return n - n/10
}

// requiredMemory returns the bytes the caps need: the figure for a relayed
// connection for each relayed connection, plus the figure for every other
// connection for the connections beyond two per relayed connection. A negative
// second term counts as 0.
func requiredMemory(maxRelayed, maxConns int, perRelayed, perOther int64) int64 {
	required := saturatingMul(int64(maxRelayed), perRelayed)
	others := int64(maxConns) - 2*int64(maxRelayed)
	if others > 0 {
		required = saturatingAdd(required, saturatingMul(others, perOther))
	}
	return required
}

// suggestedCap returns the key whose term in the required memory is the larger
// and the largest value of at least 1 that keeps the need within share, with
// the other key unchanged. When that key has no such value it tries the other;
// when neither has one it reports false.
func suggestedCap(cfg Config, perRelayed, perOther, share int64) (string, int, bool) {
	relayedTerm := saturatingMul(int64(cfg.maxRelayed), perRelayed)
	otherTerm := saturatingMul(int64(cfg.maxConns)-2*int64(cfg.maxRelayed), perOther)
	if relayedTerm >= otherTerm {
		if n, ok := largestCap(int64(cfg.maxRelayed), share, func(n int64) int64 {
			return requiredMemory(int(n), cfg.maxConns, perRelayed, perOther)
		}); ok {
			return "relay.max_relayed_connections", n, true
		}
		if n, ok := largestCap(int64(cfg.maxConns), share, func(n int64) int64 {
			return requiredMemory(cfg.maxRelayed, int(n), perRelayed, perOther)
		}); ok {
			return "relay.max_connections", n, true
		}
		return "", 0, false
	}
	if n, ok := largestCap(int64(cfg.maxConns), share, func(n int64) int64 {
		return requiredMemory(cfg.maxRelayed, int(n), perRelayed, perOther)
	}); ok {
		return "relay.max_connections", n, true
	}
	if n, ok := largestCap(int64(cfg.maxRelayed), share, func(n int64) int64 {
		return requiredMemory(int(n), cfg.maxConns, perRelayed, perOther)
	}); ok {
		return "relay.max_relayed_connections", n, true
	}
	return "", 0, false
}

// largestCap returns the largest value in [1, upper] whose need is at most
// share. The need grows with either cap under the engine's stated figures, so a
// binary search finds it.
func largestCap(upper, share int64, need func(int64) int64) (int, bool) {
	if upper < 1 {
		return 0, false
	}
	lo, hi := int64(1), upper
	best := int64(0)
	for lo <= hi {
		mid := lo + (hi-lo)/2
		if need(mid) <= share {
			best = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	if best == 0 {
		return 0, false
	}
	return int(best), true
}

// memoryCapsMessage returns the memory_caps warning text for m.
func memoryCapsMessage(cfg Config, m Memory, key string, suggested int, hasKey bool) string {
	message := fmt.Sprintf("relay.max_relayed_connections %d and relay.max_connections %d need about %s, more than half of the %s available to the relay (%s)",
		cfg.maxRelayed, cfg.maxConns, FormatBytes(m.Required), FormatBytes(m.Available), m.Source)
	if hasKey {
		return fmt.Sprintf("%s; lower %s to %d or give the relay more memory", message, key, suggested)
	}
	return message + "; give the relay more memory"
}

// saturatingMul returns a*b, or the largest int64 on overflow. A non-positive
// factor gives 0.
func saturatingMul(a, b int64) int64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > math.MaxInt64/b {
		return math.MaxInt64
	}
	return a * b
}

// saturatingAdd returns a+b, or the largest int64 on overflow.
func saturatingAdd(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}
