package mcpserver

import "strings"

// opencodeAgentType is the --agent-type value for an opencode session.
const opencodeAgentType = "opencode"

// opencodeSessionMetaKey is the _meta member by which an opencode tool call
// names the session it belongs to.
const opencodeSessionMetaKey = "ai.opencode/sessionID"

// validOpencodeSessionID reports whether s is "ses_" followed by 1 to 64 ASCII
// letters and digits.
func validOpencodeSessionID(s string) bool {
	const prefix = "ses_"
	if !strings.HasPrefix(s, prefix) {
		return false
	}
	tail := s[len(prefix):]
	if len(tail) < 1 || len(tail) > 64 {
		return false
	}
	for i := 0; i < len(tail); i++ {
		c := tail[i]
		isDigit := '0' <= c && c <= '9'
		isLower := 'a' <= c && c <= 'z'
		isUpper := 'A' <= c && c <= 'Z'
		if !isDigit && !isLower && !isUpper {
			return false
		}
	}
	return true
}

// opencodeIdentityFromCall reads the opencode session id from a tool call's
// _meta. A value that validOpencodeSessionID refuses is missing, because the id
// later becomes a URL path segment.
func opencodeIdentityFromCall(meta map[string]any, env typeEnv) (identity, bool) {
	sessionID, ok := meta[opencodeSessionMetaKey].(string)
	if !ok || !validOpencodeSessionID(sessionID) {
		return identity{}, false
	}
	return identity{
		name:     opencodeAgentType,
		stableID: opencodeAgentType + ":" + sessionID,
	}, true
}
