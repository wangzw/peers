package mcpserver

import (
	"io"
	"os"
)

// pollableFile returns the file the server reads MCP requests from. Only the
// process's own standard input is passed here.
func pollableFile(f *os.File) (*os.File, error) {
	return f, nil
}

// nopWriteCloser hands out the writer without owning its descriptor.
type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }
