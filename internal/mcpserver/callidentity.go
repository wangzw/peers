package mcpserver

import (
	"context"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// firstCallRegisterWait bounds one tool call's wait for the registration that
// the call's own identity opened; it equals handlerRPCTimeout, so a first
// send_message takes at most 10 + 30 seconds.
const firstCallRegisterWait = 10 * time.Second

// callIdentity opens the registration for the identity a tools/call carries and
// waits for it before a tool that needs the agent identity.
type callIdentity struct {
	spec agentTypeSpec
	ctrl *registrationController
	env  typeEnv
}

func (c *callIdentity) middleware(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		if method != toolsCallMethod || c.spec.identityFromCall == nil {
			return next(ctx, method, req)
		}
		params, _ := req.GetParams().(*mcp.CallToolParamsRaw)
		var meta map[string]any
		name := ""
		if params != nil {
			meta = params.GetMeta()
			name = params.Name
		}
		if id, ok := c.spec.identityFromCall(meta, c.env); ok {
			c.ctrl.observeCallIdentity(id)
			if toolNeedsAgent[name] {
				c.ctrl.awaitRegistration(ctx, firstCallRegisterWait)
			}
		} else {
			c.ctrl.noCallIdentity()
		}
		return next(ctx, method, req)
	}
}
