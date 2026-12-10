package broker

import (
	"strings"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

// MaxSendFrameSize returns the encoded frame size of text under the longest
// sender field a sender named name with ref could get on any receiver.
func MaxSendFrameSize(name, ref, text string) int {
	// The alias the receiver uses is unknown, so every alias length from 1 to
	// config.AliasMaxLen is tried with and without the ref; frame sizes with a
	// short body rank them because JSON escaping is per character. The
	// fingerprint prefix is always 12 hex digits, so any fingerprint gives the
	// same length.
	var fp [32]byte
	best := ""
	bestSize := -1
	for aliasLen := 1; aliasLen <= config.AliasMaxLen; aliasLen++ {
		alias := strings.Repeat("a", aliasLen)
		for _, needRef := range []bool{true, false} {
			sig, ok := FormatSender(name, ref, alias, needRef, fp)
			if !ok {
				continue
			}
			if n := envelope.FrameSize(sig, "x"); n > bestSize {
				bestSize = n
				best = sig
			}
		}
	}
	if bestSize < 0 {
		return envelope.FrameSize("", text)
	}
	return envelope.FrameSize(best, text)
}
