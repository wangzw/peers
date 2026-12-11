//go:build e2e_darwin || !e2e

package dsutil

import "strings"

// DiagnosticOutput renders one diagnostic command's result for a failure dump:
// its output, "ok" when it printed nothing, and the error ahead of the output
// when the command failed.
func DiagnosticOutput(out []byte, err error) string {
	if err != nil {
		return err.Error() + "\n" + string(out)
	}
	if strings.TrimSpace(string(out)) == "" {
		return "ok"
	}
	return string(out)
}
