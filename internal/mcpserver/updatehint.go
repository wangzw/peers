package mcpserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

const (
	toolsCallMethod = "tools/call"
	// updateStatusTimeout bounds one UpdateStatus query; a timeout or error only
	// drops the hint.
	updateStatusTimeout   = 3 * time.Second
	updateRecheckInterval = 10 * time.Minute
)

type updateStatus struct {
	CurrentVersion   string
	AvailableVersion string
	ReleaseURL       string
	// System reports whether the answering Broker was selected as the system
	// Broker, whose update is run as root.
	System bool
}

type updateStatusSource func(ctx context.Context) (updateStatus, error)

// updateClientFromCall returns the Broker connection of the tool call's own
// registration, which the call-identity middleware put in the context.
func updateClientFromCall(ctx context.Context) (localpb.LocalClient, error) {
	access, ok := accessFromCall(ctx)
	if !ok {
		return nil, errors.New("no registration for this tool call")
	}
	return access.Client(ctx)
}

type updateHint struct {
	source          updateStatusSource
	timeout         time.Duration
	log             *slog.Logger
	fallbackCurrent string
	// A nil now means time.Now.
	now func() time.Time
	// notice returns the pending receiver notice of the registration the call
	// runs under, to append once to this result. It is nil for a server with no
	// registration.
	notice func(context.Context) (string, bool)

	// mu protects the fields below; a query runs outside the lock.
	mu              sync.Mutex
	checking        bool
	queried         bool
	lastQuery       time.Time
	notifiedVersion string
}

// middleware appends the notice after the wrapped handler returns, so the result
// is never replaced; the query runs before the result is returned, can delay it
// by up to updateStatusTimeout, and an error or timeout only drops the hint.
func (u *updateHint) middleware(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		res, err := next(ctx, method, req)
		if method != toolsCallMethod || err != nil || res == nil {
			return res, err
		}
		call, ok := res.(*mcp.CallToolResult)
		if !ok {
			return res, err
		}
		// A receiver notice comes before the update hint; a startup notice, when
		// one is present, follows the update hint.
		if u.notice != nil {
			if text, ok := u.notice(ctx); ok {
				call.Content = append(call.Content, &mcp.TextContent{Text: text})
			}
		}
		if text, ok := u.take(ctx); ok {
			call.Content = append(call.Content, &mcp.TextContent{Text: text})
		}
		return res, err
	}
}

// take returns the notice to append, if any. Only an answer from the Broker
// counts as a query, so any error leaves the process unchecked and the next
// tool call retries.
func (u *updateHint) take(ctx context.Context) (string, bool) {
	now := u.now
	if now == nil {
		now = time.Now
	}

	u.mu.Lock()
	at := now()
	if u.checking || (u.queried && at.Sub(u.lastQuery) < updateRecheckInterval) {
		u.mu.Unlock()
		return "", false
	}
	u.checking = true
	u.mu.Unlock()

	st, err := u.query(ctx)

	u.mu.Lock()
	u.checking = false
	if err == nil {
		u.queried = true
		u.lastQuery = at
	}
	if err != nil {
		u.mu.Unlock()
		if u.log != nil {
			u.log.Debug("the update check was skipped", "error", err)
		}
		return "", false
	}
	if st.AvailableVersion == "" {
		u.mu.Unlock()
		return "", false
	}
	if st.AvailableVersion == u.notifiedVersion {
		u.mu.Unlock()
		return "", false
	}
	u.notifiedVersion = st.AvailableVersion
	current := st.CurrentVersion
	if current == "" {
		current = u.fallbackCurrent
	}
	u.mu.Unlock()
	return hintText(st.AvailableVersion, current, st.System), true
}

// query runs the source with the query timeout; a panic in the source becomes
// an error rather than ending the MCP server.
func (u *updateHint) query(ctx context.Context) (st updateStatus, err error) {
	timeout := u.timeout
	if timeout <= 0 {
		timeout = updateStatusTimeout
	}
	qctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("the update check panicked: %v", r)
			if u.log != nil {
				u.log.Error("panic in the update check", "panic", r)
			}
		}
	}()
	return u.source(qctx)
}

func hintText(available, current string, system bool) string {
	command := "peers update"
	if system {
		command = "sudo peers update"
	}
	return fmt.Sprintf("peers %s is available (this Broker runs %s). "+
		"To update, the user runs `%s` in a terminal.", available, current, command)
}
