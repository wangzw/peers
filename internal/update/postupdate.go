package update

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// The staged file and the write probe are created by os.CreateTemp, whose
// random suffix is a run of decimal digits. The patterns are anchored so a
// similar-looking name is never removed.
var (
	stagedTempPattern = regexp.MustCompile(`^\.peers-update-[0-9]+$`)
	probeTempPattern  = regexp.MustCompile(`^\.peers-update-check-[0-9]+$`)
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

// leftoverFiles lists the files beside target that an earlier update left: its
// rollback links, its staged files and its write probes. Only regular files are
// listed, so a directory, symbolic link or other special file with a matching
// name is never removed. The paths are sorted by name.
func leftoverFiles(target string) ([]string, error) {
	dir := filepath.Dir(target)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", dir, err)
	}
	var files []string
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, rollbackLinkPrefix) ||
			stagedTempPattern.MatchString(name) ||
			probeTempPattern.MatchString(name) {
			files = append(files, filepath.Join(dir, name))
		}
	}
	sort.Strings(files)
	return files, nil
}

// isRollbackLink reports whether path names a rollback link leftoverFiles
// returns.
func isRollbackLink(path string) bool {
	return strings.HasPrefix(filepath.Base(path), rollbackLinkPrefix)
}

// removeIfPresent removes path. A file that no longer exists counts as
// removed, so a concurrent update's sweep does not fail this one.
func removeIfPresent(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// restoreTarget renames backup over target and syncs target's directory.
func restoreTarget(backup, target string) error {
	if err := os.Rename(backup, target); err != nil {
		return fmt.Errorf("restoring %s from %s: %w", target, backup, err)
	}
	return syncDir(filepath.Dir(target))
}
