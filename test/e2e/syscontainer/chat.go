//go:build e2e

package syscontainer

import (
	"testing"

	"github.com/wangzw/peers/test/e2e/node"
)

// ChatProc is one peers chat process running inside the container as an
// account.
type ChatProc = node.ChatProc

// StartChat starts "peers chat <args>" as account with workdir as its working
// directory; empty workdir uses the account home. The process is killed when
// the test ends.
func StartChat(t *testing.T, account, workdir string, args ...string) *ChatProc {
	t.Helper()
	if !InContainer() {
		t.Fatalf("syscontainer: StartChat runs inside the container")
	}
	cmd := Command(account, nil, peersBinary, append([]string{"chat"}, args...)...)
	if workdir != "" {
		cmd.Dir = workdir
	}
	proc, err := node.StartChatCmd(cmd, false)
	if err != nil {
		t.Fatalf("syscontainer: starting peers chat as %s: %v", account, err)
		return nil
	}
	t.Cleanup(proc.Kill)
	return proc
}
