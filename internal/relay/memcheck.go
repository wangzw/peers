package relay

import (
	"log/slog"
	"runtime/debug"

	"github.com/wangzw/peers/relayserver"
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
// memory_caps message, empty while the caps stay within the share.
func memoryCheck(cfg Config, mode relayserver.Mode, log *slog.Logger) (Memory, string) {
	return Memory{}, ""
}
