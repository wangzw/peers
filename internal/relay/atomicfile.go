package relay

import "errors"

// writeFileAtomic replaces path with data through a temporary file in the same
// directory. It writes and syncs the temporary file, renames it over path and
// syncs the directory, removing the temporary file and returning an error
// naming path when a step fails.
func writeFileAtomic(path string, data []byte) error {
	return errors.New("not implemented")
}

// writeTempFile writes data to a synced temporary file for the file named name
// in dir and returns its path. It removes the temporary file and returns an
// error naming the target when a step fails.
func writeTempFile(dir, name string, data []byte) (string, error) {
	return "", errors.New("not implemented")
}

// syncDir syncs the directory dir.
func syncDir(dir string) error {
	return errors.New("not implemented")
}

// linkReplace replaces dir/name with a hard link to source, creating the link
// under a temporary name in dir first.
func linkReplace(dir, name, source string) error {
	return errors.New("not implemented")
}

// removeTempFiles removes temporary files the writer left for name in dir,
// ignoring removal errors.
func removeTempFiles(dir, name string) {}
