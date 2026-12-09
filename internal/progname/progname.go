// Package progname names the peers programs and finds the paths and commands
// they run from, and manages the program-name links beside the client binary.
package progname

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
)

// The program names. Client is the client program; Broker and Relay are names
// the client binary also answers to, through a link beside it.
const (
	Client = "peers"
	Broker = "peers-broker"
	Relay  = "peers-relay"
)

// Of returns the program name argv[0] runs as: Broker or Relay when the base
// name of argv0 matches exactly, otherwise Client. An empty argument, a test
// binary and a renamed copy therefore run the client.
func Of(argv0 string) string {
	switch filepath.Base(argv0) {
	case Broker:
		return Broker
	case Relay:
		return Relay
	default:
		return Client
	}
}

// Path returns the path prog runs from when the client binary is at client:
// client itself for Client and any name that is not Broker or Relay, and the
// link beside it for Broker and Relay.
func Path(client, prog string) string {
	switch prog {
	case Broker, Relay:
		return filepath.Join(filepath.Dir(client), prog)
	default:
		return client
	}
}

// Command builds a command that runs the client binary at client as prog, so
// the child selects prog's command tree. client is used unchanged as the
// command's path, a bare name being resolved through LookPath, and prog is
// argv[0]; the command sets nothing else.
func Command(ctx context.Context, client, prog string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, client, args...)
	cmd.Args = append([]string{prog}, args...)
	return cmd
}

// ClientBinary returns the client binary behind exe. When the base name of exe
// is Broker or Relay and exe is a symbolic link, it returns the link's fully
// resolved target; otherwise it returns exe unchanged. A failure of Lstat or
// EvalSymlinks on such a name is returned.
func ClientBinary(exe string) (string, error) {
	switch filepath.Base(exe) {
	case Broker, Relay:
	default:
		return exe, nil
	}
	info, err := os.Lstat(exe)
	if err != nil {
		return "", err
	}
	if info.Mode()&os.ModeSymlink == 0 {
		return exe, nil
	}
	target, err := filepath.EvalSymlinks(exe)
	if err != nil {
		return "", err
	}
	return target, nil
}
