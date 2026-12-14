//go:build !peers_testenv

package transfer

import "time"

// finishedRetention is how long a finished transfer stays listed.
func finishedRetention() time.Duration { return time.Hour }
