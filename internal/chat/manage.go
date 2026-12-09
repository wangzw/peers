package chat

import (
	"fmt"
	"io"
	"text/tabwriter"
	"time"
)

// List writes the chat sessions stored under dir to stdout as a table with the
// columns NAME, ID, RUNNING and CREATED, the creation time in UTC RFC 3339. A
// session that cannot be read is written to stderr as one line and left out of
// the table, and the listing still succeeds. It returns an error when the store
// cannot be opened or an output write fails.
func List(dir string, stdout, stderr io.Writer) error {
	listed, err := ListSessions(dir, stderr)
	if err != nil {
		return err
	}
	return writeSessionTable(stdout, listed)
}

// ListSessions returns the chat sessions stored under dir with their running
// state, ordered by name and then identifier. A session that cannot be read is
// written to stderr as one line and left out, and the listing still succeeds.
// It returns an error when the store cannot be opened or a stderr write fails.
func ListSessions(dir string, stderr io.Writer) ([]Listed, error) {
	store, err := Open(dir)
	if err != nil {
		return nil, err
	}
	listed, errs := store.List()
	for _, err := range errs {
		if _, writeErr := fmt.Fprintln(stderr, err); writeErr != nil {
			return nil, writeErr
		}
	}
	return listed, nil
}

// Rename changes the name of the session named or identified by nameOrID to
// newName under the chat directory dir. It returns the store's error unchanged.
func Rename(dir, nameOrID, newName string) error {
	store, err := Open(dir)
	if err != nil {
		return err
	}
	return store.Rename(nameOrID, newName)
}

// Delete removes the session named or identified by nameOrID and its message
// record under the chat directory dir. It returns the store's error unchanged.
func Delete(dir, nameOrID string) error {
	store, err := Open(dir)
	if err != nil {
		return err
	}
	return store.Delete(nameOrID)
}

func writeSessionTable(w io.Writer, listed []Listed) error {
	tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "  NAME\tID\tRUNNING\tCREATED"); err != nil {
		return err
	}
	for _, item := range listed {
		running := "no"
		if item.Running {
			running = "yes"
		}
		created := item.Session.CreatedAt.UTC().Format(time.RFC3339)
		if _, err := fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\n", item.Session.Name, item.Session.ID, running, created); err != nil {
			return err
		}
	}
	return tw.Flush()
}
