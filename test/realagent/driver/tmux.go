package driver

import (
	"fmt"
	"strings"
	"time"
)

// TmuxSocket names the tmux server every session of one container uses, so
// scenarios never share a server with another container or the host account.
const TmuxSocket = "realagent"

// tmuxEnv points tmux at the mounted directory, which is writable inside the
// container and discarded with it.
func tmuxEnv() []string { return []string{"TMUX_TMPDIR=" + MountPath + "/tmux"} }

func (c *Container) tmux(args ...string) (string, error) {
	full := append([]string{"tmux", "-L", TmuxSocket}, args...)
	return c.Exec(tmuxEnv(), full[0], full[1:]...)
}

// NewSession starts a detached tmux session whose terminal runs command with
// env in dir. env is applied to the command itself, not to the tmux server, so
// two sessions of one container can differ.
func (c *Container) NewSession(session, dir string, env []string, command ...string) error {
	args := []string{"new-session", "-d", "-s", session, "-x", "160", "-y", "48", "-c", dir}
	if len(env) > 0 {
		args = append(args, "env")
		args = append(args, env...)
	}
	args = append(args, command...)
	out, err := c.tmux(args...)
	if err != nil {
		return fmt.Errorf("tmux new-session %s: %w: %s", session, err, strings.TrimSpace(out))
	}
	return nil
}

// Capture returns the visible screen and the last scrollback lines of a
// session.
func (c *Container) Capture(session string) (string, error) {
	return c.tmux("capture-pane", "-p", "-t", session, "-S", "-200")
}

// SendText types text into a session without pressing Enter.
func (c *Container) SendText(session, text string) error {
	out, err := c.tmux("send-keys", "-t", session, "-l", text)
	if err != nil {
		return fmt.Errorf("tmux send-keys %s: %w: %s", session, err, strings.TrimSpace(out))
	}
	return nil
}

// SendLine types text into a session, pauses so the program registers it, and
// presses Enter. The pause matches how a person types then submits, and keeps a
// prompt-based terminal from reading the Enter before the text.
func (c *Container) SendLine(session, text string) error {
	if err := c.SendText(session, text); err != nil {
		return err
	}
	time.Sleep(300 * time.Millisecond)
	return c.SendKey(session, "Enter")
}

// SendKey presses one named key, such as Enter, Escape or C-c.
func (c *Container) SendKey(session, key string) error {
	out, err := c.tmux("send-keys", "-t", session, key)
	if err != nil {
		return fmt.Errorf("tmux send-keys %s %s: %w: %s", session, key, err, strings.TrimSpace(out))
	}
	return nil
}

// Sessions returns the names of the tmux sessions in the container.
func (c *Container) Sessions() ([]string, error) {
	out, err := c.tmux("list-sessions", "-F", "#S")
	if err != nil {
		return nil, fmt.Errorf("tmux list-sessions: %w: %s", err, strings.TrimSpace(out))
	}
	var names []string
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			names = append(names, line)
		}
	}
	return names, nil
}

// HasSession reports whether a session exists. A stopped tmux server has no
// session either.
func (c *Container) HasSession(session string) (bool, error) {
	_, err := c.tmux("has-session", "-t", session)
	return err == nil, nil
}

// EndSession ends a session's terminal the way closing its window does, so the
// program inside it exits as it would when the user quits.
func (c *Container) EndSession(session string) error {
	out, err := c.tmux("kill-session", "-t", session)
	if err != nil {
		return fmt.Errorf("tmux kill-session %s: %w: %s", session, err, strings.TrimSpace(out))
	}
	return nil
}
