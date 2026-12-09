package progname

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// EnsureLinks makes the client binary at client available under Broker and
// Relay: beside it, each absent name becomes a symbolic link to client's base
// name, a symbolic link is replaced by an atomic rename, and any other file is
// refused with an error naming its path. A client whose base name is Broker or
// Relay is refused, and all names are inspected before any is changed, so a
// refusal changes neither.
func EnsureLinks(client string) error {
	base := filepath.Base(client)
	if base == Broker || base == Relay {
		return fmt.Errorf("progname: cannot link the program name %q to itself", base)
	}
	states := make([]linkState, 0, len(linkNames))
	for _, name := range linkNames {
		st, err := inspectLink(filepath.Join(filepath.Dir(client), name))
		if err != nil {
			return err
		}
		states = append(states, st)
	}
	for _, st := range states {
		switch {
		case !st.exists:
			if err := os.Symlink(base, st.path); err != nil {
				return err
			}
		case st.target == base:
			// No write here, so a user-level install beside a root-made link
			// succeeds.
		default:
			if err := replaceLink(st.path, base); err != nil {
				return err
			}
		}
	}
	return nil
}

// RemoveLinks removes the Broker and Relay links beside client when each is
// the same file as client, by file identity, and also a dangling link whose
// target is spelled as the base name of client. Any other file, a link to
// another file, a dangling link spelled otherwise and a link that cannot be
// resolved stay, without an error; an absent name is not an error. It never
// removes client.
func RemoveLinks(client string) error {
	base := filepath.Base(client)
	for _, name := range linkNames {
		path := filepath.Join(filepath.Dir(client), name)
		info, err := os.Lstat(path)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return err
		}
		if info.Mode()&os.ModeSymlink == 0 {
			continue
		}
		remove, err := linkIsClient(path, client, base)
		if err != nil {
			return err
		}
		if !remove {
			continue
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return nil
}

// linkNames are the program names created beside the client, in creation order.
var linkNames = []string{Broker, Relay}

// linkState is what inspectLink found at a link path.
type linkState struct {
	path   string
	exists bool
	target string
}

// inspectLink reports whether path is absent or a symbolic link and, when it
// is a link, its target text. Any other file is an error naming the path.
func inspectLink(path string) (linkState, error) {
	st := linkState{path: path}
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return st, nil
		}
		return st, err
	}
	if info.Mode()&os.ModeSymlink == 0 {
		return st, fmt.Errorf("progname: %s exists and is not a symbolic link", path)
	}
	target, err := os.Readlink(path)
	if err != nil {
		return st, err
	}
	st.exists = true
	st.target = target
	return st, nil
}

// renameLink renames the temporary link over the old one; a test replaces it
// to fail the rename without changing what replaceLink does.
var renameLink = os.Rename

// replaceLink atomically replaces path with a symbolic link to target: it
// creates the link under a temporary name in the same directory and renames it
// over path. A failure removes the temporary name it created.
func replaceLink(path, target string) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".peers-link-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Remove(tmp); err != nil {
		return err
	}
	if err := os.Symlink(target, tmp); err != nil {
		return err
	}
	if err := renameLink(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// linkIsClient reports whether the symbolic link at path is the same file as
// client, or a dangling link whose target text is base. A link that cannot be
// resolved for a reason other than absence, such as a loop, is not ours.
func linkIsClient(path, client, base string) (bool, error) {
	linkInfo, err := os.Stat(path)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		target, err := os.Readlink(path)
		if err != nil {
			return false, err
		}
		return target == base, nil
	}
	clientInfo, err := os.Stat(client)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return os.SameFile(linkInfo, clientInfo), nil
}
