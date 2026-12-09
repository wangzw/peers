//go:build !peers_testenv

package config

import "testing"

// TestAuditSizeUnitIsMiBInReleaseBuild checks that a release build reads the
// audit size unit as one MiB.
func TestAuditSizeUnitIsMiBInReleaseBuild(t *testing.T) {
	if auditSizeUnit != 1<<20 {
		t.Errorf("auditSizeUnit = %d, want %d in a release build", auditSizeUnit, int64(1<<20))
	}
}
