//go:build peers_testenv

package inbox

import (
	"encoding/json"
	"os"
)

// testOpenRecordFileEnv names the test hook file that records each file this
// package opens to read; only a peers_testenv build reads it.
const testOpenRecordFileEnv = "PEERS_TEST_INBOX_OPEN_RECORD_FILE"

type openRecordEntry struct {
	PID    int    `json:"pid"`
	Path   string `json:"path"`
	Offset int64  `json:"offset"`
	Bytes  int64  `json:"bytes"`
}

// recordOpen appends one line for the read of path from offset over n bytes to
// the file PEERS_TEST_INBOX_OPEN_RECORD_FILE names.
func recordOpen(path string, offset, n int64) {
	recordFile := os.Getenv(testOpenRecordFileEnv)
	if recordFile == "" {
		return
	}
	line, err := json.Marshal(openRecordEntry{
		PID:    os.Getpid(),
		Path:   path,
		Offset: offset,
		Bytes:  n,
	})
	if err != nil {
		return
	}
	line = append(line, '\n')
	file, err := os.OpenFile(recordFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	_, _ = file.Write(line)
	_ = file.Close()
}
