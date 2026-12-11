//go:build e2e_darwin || !e2e

package dsutil

import (
	"errors"
	"testing"
)

// TestDiagnosticOutput checks that a successful diagnostic command's dump
// carries no error text, so the dump cannot read as if every command failed.
func TestDiagnosticOutput(t *testing.T) {
	cases := []struct {
		name string
		out  []byte
		err  error
		want string
	}{
		{"success prints the output", []byte("pid = 42\n"), nil, "pid = 42\n"},
		{"success without output prints ok", nil, nil, "ok"},
		{"failure prints the error first", []byte("boom"), errors.New("exit status 1"), "exit status 1\nboom"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DiagnosticOutput(tc.out, tc.err); got != tc.want {
				t.Errorf("DiagnosticOutput(%q, %v) = %q, want %q", tc.out, tc.err, got, tc.want)
			}
		})
	}
}
