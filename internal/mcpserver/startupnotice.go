package mcpserver

import (
	"context"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// startupNotice appends the startup notice to the first tool result after its
// outcome source reports it, holding one tools/call for the outcome while the
// pending source still reports it. While that call is outstanding, other calls
// leave the outcome notice to it, and a call whose context is already done
// carries neither notice.
type startupNotice struct {
	notice  func() (text string, ok bool)
	pending func() (text string, pending bool)
	wait    func(ctx context.Context)

	mu               sync.Mutex
	sent             bool
	claimed          bool
	claimOutstanding bool
}

// middleware appends the notice after the wrapped handler returns, so the
// result is never replaced and a tool error stays a tool error. It asks the
// source before each tool result and appends the text once the source reports
// it, after any content an inner middleware appended; the waiting call's
// result carries the pending notice when the outcome is still unknown. A
// protocol error carries neither notice and ends the claim; a call whose
// context is already done carries neither notice and, if it claimed the wait,
// ends the claim.
func (s *startupNotice) middleware(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		claimant := method == toolsCallMethod && s.claim()
		if claimant {
			s.wait(ctx)
		}
		res, err := next(ctx, method, req)
		if method != toolsCallMethod || err != nil || res == nil {
			if claimant {
				s.endClaim()
			}
			return res, err
		}
		call, ok := res.(*mcp.CallToolResult)
		if !ok {
			if claimant {
				s.endClaim()
			}
			return res, err
		}
		if text, ok := s.take(ctx, claimant); ok {
			call.Content = append(call.Content, &mcp.TextContent{Text: text})
		}
		return res, err
	}
}

// claim reports whether this call takes the one wait for the startup outcome.
// The wait applies only when all three sources are set.
func (s *startupNotice) claim() bool {
	if s.notice == nil || s.pending == nil || s.wait == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claimed || s.sent {
		return false
	}
	if _, pending := s.pending(); !pending {
		return false
	}
	s.claimed = true
	s.claimOutstanding = true
	return true
}

// endClaim stops withholding the outcome notice from other calls when the
// claimant ends without a tool result.
func (s *startupNotice) endClaim() {
	s.mu.Lock()
	s.claimOutstanding = false
	s.mu.Unlock()
}

// take reports the notice to append, if any: the outcome text once, on the
// first result after the source reports ok once no claim is outstanding, or
// else the pending text on the claimant's result when the earlier pending read
// reported pending. Reaching take ends the claimant's claim; a call whose
// context is already done takes no notice. It reads pending before the outcome
// so an attempt ending between the two reads still leaves the claimant a
// notice. A nil outcome source reports nothing.
func (s *startupNotice) take(ctx context.Context, claimant bool) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if claimant {
		s.claimOutstanding = false
	}
	if ctx.Err() != nil {
		return "", false
	}
	var pendingText string
	pending := false
	if claimant && s.pending != nil {
		pendingText, pending = s.pending()
	}
	if s.notice != nil && !s.claimOutstanding {
		if text, ok := s.notice(); ok && !s.sent {
			s.sent = true
			return text, true
		}
	}
	if pending {
		return pendingText, true
	}
	return "", false
}
