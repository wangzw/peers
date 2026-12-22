package mcpserver

import (
	"context"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/peers/pkg/peers/localpb"
)

// firstCallRegisterWait bounds one tool call's wait for the registration that
// the call's own identity opened; it equals handlerRPCTimeout, so a first
// send_message takes at most 10 + 30 seconds.
const firstCallRegisterWait = 10 * time.Second

// callIdentity opens the registration for the identity a tools/call carries and
// puts it in the call's context, so every handler and preflight act for that
// registration.
type callIdentity struct {
	spec agentTypeSpec
	set  *registrationSet
	env  typeEnv
}

func (c *callIdentity) middleware(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		if method != toolsCallMethod {
			return next(ctx, method, req)
		}
		if c.spec.identityFromCall == nil {
			// A type registered at start has one registration for the process.
			if single, ok := c.set.singleRegistration(); ok {
				ctx = withCallAccess(ctx, single)
			}
			return next(ctx, method, req)
		}
		params, _ := req.GetParams().(*mcp.CallToolParamsRaw)
		var meta map[string]any
		name := ""
		if params != nil {
			meta = params.GetMeta()
			name = params.Name
		}
		id, ok := c.spec.identityFromCall(meta, c.env)
		if !ok {
			// A call without an identity changes no registration; it acts for the
			// process's only registration if exactly one exists.
			access := c.set.noIdentityAccess()
			if only, ok := c.set.only(); ok {
				access = only
			}
			return next(withCallAccess(ctx, access), method, req)
		}
		if c.spec.actingIdentity != nil {
			acted, err := c.spec.actingIdentity(c.env, id)
			if err != nil {
				return toolResultError(name, err), nil
			}
			id = acted
		}
		ctrl, err := c.set.resolve(id)
		if err != nil {
			return toolResultError(name, err), nil
		}
		ctx = withCallAccess(ctx, ctrl)
		if toolNeedsAgent[name] {
			ctrl.awaitRegistration(ctx, firstCallRegisterWait)
		}
		return next(ctx, method, req)
	}
}

// toolResultError renders a failure to resolve a call's registration as the
// tool error result the model reads.
func toolResultError(tool string, err error) *mcp.CallToolResult {
	text := toolError(openingPhrase(tool, toolCallKind(tool)), err.Error(),
		localpb.ErrorCode_ERROR_CODE_NOT_REGISTERED).Error()
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{Text: text}},
	}
}

// toolCallKind returns the kind of a tool's calls, which decides the opening
// phrase of an error that reaches the model before the handler.
func toolCallKind(tool string) callKind {
	switch tool {
	case "send_message":
		return callSend
	case "connect_broker":
		// Both forms keep the Not connected opening for errors before the
		// handler; the peer form's lost-contact text is chosen where the call is
		// made.
		return callConnect
	}
	return callGeneric
}
