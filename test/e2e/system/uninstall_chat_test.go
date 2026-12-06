//go:build e2e

package e2e

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// chatBound bounds every wait on a peers chat process, so a session that never
// answers fails the test instead of blocking it.
const chatBound = harness.EventTimeout

// chatLine is one line-mode output record of peers chat.
type chatLine map[string]any

// chatNext returns the next output record of p, failing the test when none
// arrives within chatBound.
func chatNext(t *testing.T, p *syscontainer.ChatProc) chatLine {
	t.Helper()
	line, err := p.WaitLine(chatBound, func(string) bool { return true })
	if err != nil {
		t.Fatalf("peers chat wrote no record within %s: %v; lines so far: %q", chatBound, err, p.Lines())
	}
	var record chatLine
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("peers chat wrote a line that is not a JSON record: %v; line: %q", err, line)
	}
	return record
}

// chatUntilType returns the next record of the given type.
func chatUntilType(t *testing.T, p *syscontainer.ChatProc, typ string) chatLine {
	t.Helper()
	for {
		line := chatNext(t, p)
		if line["type"] == typ {
			return line
		}
	}
}

// chatSession returns the identifier and name from the first record.
func chatSession(t *testing.T, p *syscontainer.ChatProc) (id, name string) {
	t.Helper()
	line := chatUntilType(t, p, "session")
	return chatString(line, "id"), chatString(line, "name")
}

// chatRegistered waits until the session holds a registration and returns its
// agent address.
func chatRegistered(t *testing.T, p *syscontainer.ChatProc) string {
	t.Helper()
	for {
		line := chatUntilType(t, p, "state")
		if registered, _ := line["registered"].(bool); registered {
			return chatString(line, "address")
		}
	}
}

// chatUntilResult returns the result record that echoes id.
func chatUntilResult(t *testing.T, p *syscontainer.ChatProc, id string) chatLine {
	t.Helper()
	for {
		line := chatUntilType(t, p, "result")
		if chatString(line, "id") == id {
			return line
		}
	}
}

// chatJoinTopic joins a topic and requires the result to succeed.
func chatJoinTopic(t *testing.T, p *syscontainer.ChatProc, id, topic string) {
	t.Helper()
	writeChatLine(t, p, map[string]any{"op": "join", "id": id, "name": topic})
	if result := chatUntilResult(t, p, id); result["ok"] != true {
		t.Fatalf("joining %q failed: %v", topic, result)
	}
}

// chatSend sends text to to and returns the result record.
func chatSend(t *testing.T, p *syscontainer.ChatProc, id, to, text string) chatLine {
	t.Helper()
	writeChatLine(t, p, map[string]any{"op": "send", "id": id, "to": to, "text": text})
	return chatUntilResult(t, p, id)
}

// chatWaitMessage waits for an arriving message with the given text.
func chatWaitMessage(t *testing.T, p *syscontainer.ChatProc, text string) {
	t.Helper()
	for {
		line := chatUntilType(t, p, "message")
		if chatString(line, "text") == text {
			return
		}
	}
}

// chatWaitRecord waits for the first record line written on resumption.
func chatWaitRecord(t *testing.T, p *syscontainer.ChatProc) chatLine {
	t.Helper()
	return chatUntilType(t, p, "record")
}

// chatQuit ends the session with the end of input and requires a clean exit.
func chatQuit(t *testing.T, p *syscontainer.ChatProc) {
	t.Helper()
	if err := p.CloseInput(); err != nil {
		t.Fatalf("closing the stdin of peers chat: %v", err)
	}
	exit, stderr, err := p.Wait(chatBound)
	if err != nil {
		t.Fatalf("peers chat did not end after the end of input: %v; stderr: %s", err, stderr)
	}
	if exit != 0 {
		t.Fatalf("peers chat: exit %d; stderr: %s", exit, stderr)
	}
}

// writeChatLine writes one JSON object and a newline to p's standard input.
func writeChatLine(t *testing.T, p *syscontainer.ChatProc, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encoding a chat operation: %v", err)
	}
	if err := p.WriteLine(string(data)); err != nil {
		t.Fatalf("writing a chat operation: %v", err)
	}
}

func chatString(line chatLine, key string) string {
	value, _ := line[key].(string)
	return value
}

// createChatPair creates the sessions alice and bob as account and has each
// send one message to the other, so each has one sent and one received record.
// It returns both session identifiers.
func createChatPair(t *testing.T, account string) (alice, bob string) {
	t.Helper()

	workdir := "/home/" + account
	bobProc := syscontainer.StartChat(t, account, workdir, "new", "bob")
	bob, _ = chatSession(t, bobProc)
	bobAddress := chatRegistered(t, bobProc)

	aliceProc := syscontainer.StartChat(t, account, workdir, "new", "alice")
	alice, _ = chatSession(t, aliceProc)
	aliceAddress := chatRegistered(t, aliceProc)

	// Two sessions see each other only when they share a topic.
	const topic = "chat-pair"
	chatJoinTopic(t, bobProc, "bob-join", topic)
	chatJoinTopic(t, aliceProc, "alice-join", topic)

	if result := chatSend(t, aliceProc, "alice-send", bobAddress, "hello from alice"); result["ok"] != true {
		t.Fatalf("alice's send failed: %v", result)
	}
	chatWaitMessage(t, bobProc, "hello from alice")
	if result := chatSend(t, bobProc, "bob-send", aliceAddress, "hello from bob"); result["ok"] != true {
		t.Fatalf("bob's send failed: %v", result)
	}
	chatWaitMessage(t, aliceProc, "hello from bob")

	chatQuit(t, aliceProc)
	chatQuit(t, bobProc)
	return alice, bob
}

// createChatSession creates one session as account and gives it one message
// record, then ends it. It returns the session identifier.
func createChatSession(t *testing.T, account, name string) string {
	t.Helper()

	p := syscontainer.StartChat(t, account, "/home/"+account, "new", name)
	id, _ := chatSession(t, p)
	address := chatRegistered(t, p)
	// A send to the session's own address still writes an out record, whatever
	// the Broker answers.
	chatSend(t, p, "record-send", address, "recorded")
	chatQuit(t, p)
	return id
}

// startChatUserManager starts the user manager of account, so that a user
// Broker can run as that account.
func startChatUserManager(t *testing.T, account string) {
	t.Helper()
	uid := syscontainer.AccountUID(t, account)
	waitUserManager(t, uid)
}

// installChatUserService installs the user-level service of account and waits
// for its Broker socket.
func installChatUserService(t *testing.T, account string, env []string, binary string) {
	t.Helper()
	res := runWithEnv(t, account, env, binary, "service", "install")
	if res.ExitCode != 0 {
		t.Fatalf("service install as %s: exit %d\nstdout: %s\nstderr: %s",
			account, res.ExitCode, strings.TrimSpace(res.Stdout), strings.TrimSpace(res.Stderr))
	}
	uid := syscontainer.AccountUID(t, account)
	syscontainer.WaitFor(t, "the "+account+" Broker socket", func() bool {
		_, err := os.Stat(filepath.Join("/tmp", "peers-"+strconv.FormatUint(uint64(uid), 10), "broker.sock"))
		return err == nil
	})
}

// requireNoSessionFiles searches the container's filesystem for a name that
// carries a chat session identifier and reports any it finds. The kernel
// filesystems and the directory holding the test binary are skipped.
func requireNoSessionFiles(t *testing.T, ids ...string) {
	t.Helper()
	skip := map[string]bool{"/proc": true, "/sys": true, "/dev": true}
	if exe, err := os.Executable(); err == nil {
		skip[filepath.Dir(exe)] = true
	}
	for _, id := range ids {
		var found []string
		_ = filepath.WalkDir("/", func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if entry.IsDir() && skip[path] {
				return filepath.SkipDir
			}
			if strings.Contains(entry.Name(), id) {
				found = append(found, path)
			}
			return nil
		})
		if len(found) > 0 {
			t.Errorf("files of chat session %s remain on the host: %v", id, found)
		}
	}
}

// chatDataEntry records the mode, size and content hash of one entry below a
// data directory.
type chatDataEntry struct {
	mode fs.FileMode
	size int64
	hash string
}

// snapshotChatData records every entry below dir.
func snapshotChatData(t *testing.T, dir string) map[string]chatDataEntry {
	t.Helper()
	snapshot := make(map[string]chatDataEntry)
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		got := chatDataEntry{mode: info.Mode()}
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			got.size = info.Size()
			got.hash = hex.EncodeToString(sum[:])
		}
		snapshot[rel] = got
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot of %s: %v", dir, err)
	}
	return snapshot
}

// TestUninstallREQBrokerConfig125Purge checks that a user-level uninstall with
// --purge removes the account's chat sessions.
func TestUninstallREQBrokerConfig125Purge(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("peer"))
		return
	}

	peerUID := syscontainer.AccountUID(t, "peer")
	_, peerGID := uninstallAccountIDs(t, "peer")
	env := uninstallUserEnv(peerUID)
	startUninstallUserManager(t, peerUID)
	installUninstallFakeClaude(t, uninstallPeerBinary)
	installUninstallBinary(t, releaseBinary, uninstallPeerBinary, peerUID, peerGID)
	installUninstallUserService(t, env, uninstallPeerBinary)

	alice, bob := createChatPair(t, "peer")

	res := runWithAnswer(t, "peer", env, "y\n", uninstallPeerBinary, "uninstall", "--purge")
	if res.ExitCode != 0 {
		t.Fatalf("uninstall --purge as peer: exit %d\n%s", res.ExitCode, res.Stdout)
	}
	for _, want := range []string{
		"Remove /home/peer/.peers, including the chat sessions and their message records? [y/N]",
		"removed /home/peer/.peers",
	} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("output does not contain %q:\n%s", want, res.Stdout)
		}
	}
	requireMissing(t, uninstallUserDataDir)
	requireNoSessionFiles(t, alice, bob)
}

// TestUninstallREQBrokerConfig125DataQuestion checks that answering the data
// question y removes the account's chat sessions.
func TestUninstallREQBrokerConfig125DataQuestion(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsUser("other"))
		return
	}

	otherUID := syscontainer.AccountUID(t, "other")
	_, otherGID := uninstallAccountIDs(t, "other")
	otherBinary := "/home/other/bin/peers"
	env := uninstallUserEnv(otherUID)
	startChatUserManager(t, "other")
	installUninstallFakeClaude(t, otherBinary)
	installUninstallBinary(t, releaseBinary, otherBinary, otherUID, otherGID)
	installChatUserService(t, "other", env, otherBinary)

	alice, bob := createChatPair(t, "other")

	res := runWithAnswer(t, "other", env, "y\n", otherBinary, "uninstall")
	if res.ExitCode != 0 {
		t.Fatalf("uninstall as other: exit %d\n%s", res.ExitCode, res.Stdout)
	}
	if want := "Also remove configuration, identity, audit and service logs, and the chat sessions and their message records in /home/other/.peers? [y/N]"; !strings.Contains(res.Stdout, want) {
		t.Errorf("output does not contain the data question %q:\n%s", want, res.Stdout)
	}
	requireMissing(t, filepath.Join("/home/other", ".peers"))
	requireNoSessionFiles(t, alice, bob)
}

// TestUninstallREQBrokerConfig126 checks that the confirmations name the chat
// sessions and their message records, and that a refusal removes nothing.
func TestUninstallREQBrokerConfig126(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd)
		return
	}

	t.Run("REQ-broker-config-126: the confirmations name the chat sessions", func(t *testing.T) {
		peerUID := syscontainer.AccountUID(t, "peer")
		_, peerGID := uninstallAccountIDs(t, "peer")
		env := uninstallUserEnv(peerUID)
		startUninstallUserManager(t, peerUID)
		installUninstallFakeClaude(t, uninstallPeerBinary)
		installUninstallBinary(t, releaseBinary, uninstallPeerBinary, peerUID, peerGID)
		installUninstallUserService(t, env, uninstallPeerBinary)

		id := createChatSession(t, "peer", "alice")
		sessionFile := filepath.Join(uninstallUserDataDir, "chat", id, "session.json")

		refused := runWithAnswer(t, "peer", env, "\n", uninstallPeerBinary, "uninstall", "--purge")
		if refused.ExitCode != 0 {
			t.Fatalf("refused uninstall --purge: exit %d\n%s", refused.ExitCode, refused.Stdout)
		}
		for _, want := range []string{
			"Remove /home/peer/.peers, including the chat sessions and their message records? [y/N]",
			"Nothing was removed.",
		} {
			if !strings.Contains(refused.Stdout, want) {
				t.Errorf("output does not contain %q:\n%s", want, refused.Stdout)
			}
		}
		requirePresent(t, uninstallPeerBinary)
		requirePresent(t, sessionFile)

		kept := runWithAnswer(t, "peer", env, "\n", uninstallPeerBinary, "uninstall")
		if kept.ExitCode != 0 {
			t.Fatalf("uninstall: exit %d\n%s", kept.ExitCode, kept.Stdout)
		}
		if want := "Also remove configuration, identity, audit and service logs, and the chat sessions and their message records in /home/peer/.peers? [y/N]"; !strings.Contains(kept.Stdout, want) {
			t.Errorf("output does not contain the data question %q:\n%s", want, kept.Stdout)
		}
		requirePresent(t, sessionFile)
	})
}

// TestUninstallREQBrokerConfig127 checks that an account whose only
// installation is gone can still purge its data, and that --purge --yes purges
// it before the sudo rerun.
func TestUninstallREQBrokerConfig127(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	t.Run("REQ-broker-config-127: a data-only purge removes the chat sessions", func(t *testing.T) {
		peerUID := syscontainer.AccountUID(t, "peer")
		_, peerGID := uninstallAccountIDs(t, "peer")
		env := uninstallUserEnv(peerUID)
		installUninstallBinary(t, releaseBinary, uninstallSystemCopy, 0, 0)
		installUninstallFakeClaude(t, "")
		installUninstallSystemService(t, uninstallSystemCopy)

		id := createChatSession(t, "peer", "alice")

		// Remove the system installation, leaving no peers service on the host.
		res := runWithEnv(t, "root", nil, uninstallSystemCopy, "uninstall", "--purge", "--yes")
		if res.ExitCode != 0 {
			t.Fatalf("system uninstall --purge: exit %d\nstdout: %s\nstderr: %s",
				res.ExitCode, res.Stdout, res.Stderr)
		}
		requireMissing(t, uninstallSystemUnit)

		// V runs a copy of the release binary outside the installation prefix.
		installUninstallBinary(t, releaseBinary, uninstallPeerBinary, peerUID, peerGID)
		res = runWithAnswer(t, "peer", env, "y\n", uninstallPeerBinary, "uninstall", "--purge")
		if res.ExitCode != 0 {
			t.Fatalf("data-only uninstall --purge: exit %d\n%s", res.ExitCode, res.Stdout)
		}
		if want := "Remove /home/peer/.peers, including the chat sessions and their message records? [y/N]"; !strings.Contains(res.Stdout, want) {
			t.Errorf("output does not contain the data question %q:\n%s", want, res.Stdout)
		}
		requireMissing(t, uninstallUserDataDir)
		requireNoSessionFiles(t, id)
	})

	t.Run("REQ-broker-config-127: --purge --yes purges before the sudo rerun", func(t *testing.T) {
		// diruser is the account the image gives sudo, so it can purge its own
		// data and then rerun through sudo to remove the system installation.
		diruserUID := syscontainer.AccountUID(t, installAccount)
		env := uninstallUserEnv(diruserUID)
		installUninstallBinary(t, releaseBinary, uninstallSystemCopy, 0, 0)
		installUninstallFakeClaude(t, releaseBinary)
		installUninstallSystemService(t, uninstallSystemCopy)

		id := createChatSession(t, installAccount, "alice")

		res := runWithEnv(t, installAccount, env, releaseBinary, "uninstall", "--purge", "--yes")
		if res.ExitCode != 0 {
			t.Fatalf("uninstall --purge --yes as %s: exit %d\nstdout: %s\nstderr: %s",
				installAccount, res.ExitCode, res.Stdout, res.Stderr)
		}
		requireMissing(t, filepath.Join(installHome, ".peers"))
		requireMissing(t, uninstallSystemUnit)
		requireNoSessionFiles(t, id)
	})
}

// TestUninstallREQBrokerConfig128 checks that a system-level uninstall with
// --purge leaves every account's chat data unchanged, and that the sessions
// still resume with their records.
func TestUninstallREQBrokerConfig128(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Systemd, syscontainer.AsRoot("REQ-broker-config-096"))
		return
	}

	t.Run("REQ-broker-config-128: a system uninstall leaves account chat data", func(t *testing.T) {
		installUninstallBinary(t, releaseBinary, uninstallSystemCopy, 0, 0)
		installUninstallFakeClaude(t, "")
		installUninstallSystemService(t, uninstallSystemCopy)

		createChatSession(t, "peer", "alice")
		createChatSession(t, "other", "bob")

		peerData := filepath.Join("/home/peer", ".peers")
		otherData := filepath.Join("/home/other", ".peers")
		beforePeer := snapshotChatData(t, peerData)
		beforeOther := snapshotChatData(t, otherData)

		res := runWithAnswer(t, "root", nil, "\n", uninstallSystemCopy, "uninstall", "--purge")
		if res.ExitCode != 0 {
			t.Fatalf("system uninstall --purge: exit %d\n%s", res.ExitCode, res.Stdout)
		}
		requireMissing(t, uninstallSystemUnit)
		requireMissing(t, uninstallSystemConfigDir)

		if after := snapshotChatData(t, peerData); !reflect.DeepEqual(after, beforePeer) {
			t.Errorf("peer's data directory changed:\nbefore = %#v\nafter = %#v", beforePeer, after)
		}
		if after := snapshotChatData(t, otherData); !reflect.DeepEqual(after, beforeOther) {
			t.Errorf("other's data directory changed:\nbefore = %#v\nafter = %#v", beforeOther, after)
		}

		// Once a Broker serves the accounts again, each session still resumes
		// with its record.
		installUninstallBinary(t, releaseBinary, uninstallSystemCopy, 0, 0)
		installUninstallSystemService(t, uninstallSystemCopy)
		for account, name := range map[string]string{"peer": "alice", "other": "bob"} {
			p := syscontainer.StartChat(t, account, "/home/"+account, "resume", name)
			record := chatWaitRecord(t, p)
			if text := chatString(record, "text"); text != "recorded" {
				t.Errorf("%s's record text = %q, want %q", account, text, "recorded")
			}
			chatQuit(t, p)
		}
	})
}
