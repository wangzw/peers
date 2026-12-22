package mcpserver

import (
	"context"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// startupNotice appends the notice of the process's startup, once, to the
// first tool result after the notice source reports it.
type startupNotice struct {
	notice func() (text string, ok bool)

	mu   sync.Mutex
	sent bool
}

// middleware appends the notice after the wrapped handler returns, so the
// result is never replaced and a tool error stays a tool error. It asks the
// source before each tool result and appends the text once the source reports
// it, after any content an inner middleware appended.
func (s *startupNotice) middleware(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		res, err := next(ctx, method, req)
		if method != toolsCallMethod || err != nil || res == nil {
			return res, err
		}
		call, ok := res.(*mcp.CallToolResult)
		if !ok {
			return res, err
		}
		if text, ok := s.take(); ok {
			call.Content = append(call.Content, &mcp.TextContent{Text: text})
		}
		return res, err
	}
}

// take reports the notice to append, if any: the source's text once, on the
// first result after the source reports ok. A nil source reports nothing.
func (s *startupNotice) take() (string, bool) {
	if s.notice == nil {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	text, ok := s.notice()
	if !ok || s.sent {
		return "", false
	}
	s.sent = true
	return text, true
}
