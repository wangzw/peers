package update

import (
	"fmt"
	"os"
	"path/filepath"
)

// backupTarget makes a hard link to target beside it and returns the link's
// path.
func backupTarget(target string) (string, error) {
	f, err := os.CreateTemp(filepath.Dir(target), ".peers-rollback-*")
	if err != nil {
		return "", fmt.Errorf("reserving a rollback name next to %s: %w", target, err)
	}
	name := f.Name()
	if err := f.Close(); err != nil {
		_ = os.Remove(name)
		return "", fmt.Errorf("closing %s: %w", name, err)
	}
	if err := os.Remove(name); err != nil {
		return "", fmt.Errorf("removing the reserved rollback name %s: %w", name, err)
	}
	if err := os.Link(target, name); err != nil {
		return "", fmt.Errorf("saving a rollback copy of %s: %w", target, err)
	}
	return name, nil
}

// restoreTarget renames backup over target and syncs target's directory.
func restoreTarget(backup, target string) error {
	if err := os.Rename(backup, target); err != nil {
		return fmt.Errorf("restoring %s from %s: %w", target, backup, err)
	}
	return syncDir(filepath.Dir(target))
}
