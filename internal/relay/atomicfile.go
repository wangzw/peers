package relay

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// tempSuffixBytes is the number of random bytes in a temporary file's name; its
// hexadecimal spelling gives the eight random characters of the name.
const tempSuffixBytes = 4

// writeFileAtomic replaces path with data through a temporary file in the same
// directory. It writes and syncs the temporary file, renames it over path and
// syncs the directory, removing the temporary file and returning an error
// naming path when a step fails.
func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := writeTempFile(dir, filepath.Base(path), data)
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("cannot replace %s: %w", path, err)
	}
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("cannot write %s: %w", path, err)
	}
	return nil
}

// writeTempFile writes data to a synced temporary file for the file named name
// in dir and returns its path. It removes the temporary file and returns an
// error naming the target when a step fails.
func writeTempFile(dir, name string, data []byte) (string, error) {
	target := filepath.Join(dir, name)
	f, err := createTempFile(dir, name)
	if err != nil {
		return "", fmt.Errorf("cannot create a temporary file for %s: %w", target, err)
	}
	tmp := f.Name()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return "", fmt.Errorf("cannot write %s: %w", target, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return "", fmt.Errorf("cannot write %s: %w", target, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("cannot write %s: %w", target, err)
	}
	return tmp, nil
}

// createTempFile creates an exclusive temporary file for name in dir with mode
// 0600, retrying when the random name is taken.
func createTempFile(dir, name string) (*os.File, error) {
	for i := 0; i < 100; i++ {
		suffix, err := tempSuffix()
		if err != nil {
			return nil, err
		}
		path := filepath.Join(dir, "."+name+"."+suffix+".tmp")
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return nil, err
		}
	}
	return nil, errors.New("cannot choose a temporary file name")
}

// tempSuffix returns eight random hexadecimal characters.
func tempSuffix() (string, error) {
	b := make([]byte, tempSuffixBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// syncDir syncs the directory dir.
func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return f.Sync()
}

// linkReplace replaces dir/name with a hard link to source, creating the link
// under a temporary name in dir first.
func linkReplace(dir, name, source string) error {
	target := filepath.Join(dir, name)
	for i := 0; i < 100; i++ {
		suffix, err := tempSuffix()
		if err != nil {
			return err
		}
		tmp := filepath.Join(dir, "."+name+"."+suffix+".tmp")
		err = os.Link(source, tmp)
		if errors.Is(err, fs.ErrExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("cannot link %s: %w", source, err)
		}
		if err := os.Rename(tmp, target); err != nil {
			_ = os.Remove(tmp)
			return fmt.Errorf("cannot replace %s: %w", target, err)
		}
		return nil
	}
	return errors.New("cannot choose a temporary file name")
}

// removeTempFiles removes temporary files the writer left for name in dir,
// ignoring removal errors.
func removeTempFiles(dir, name string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	prefix := "." + name + "."
	for _, entry := range entries {
		n := entry.Name()
		if strings.HasPrefix(n, prefix) && strings.HasSuffix(n, ".tmp") &&
			len(n) == len(prefix)+2*tempSuffixBytes+len(".tmp") {
			_ = os.Remove(filepath.Join(dir, n))
		}
	}
}
