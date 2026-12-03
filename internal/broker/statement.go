package broker

import (
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/envelope"
)

// maxStableIDBytes is the longest stable identifier string a registration
// statement may state.
const maxStableIDBytes = 512

// checkStatement derives the agent ID from a RegisterAgent statement, returning
// the cleaned inbox socket path in the socket form and "" in the plain form; a
// refusal has code invalid_argument and does no I/O. It checks the stable
// identifier, the inbox socket path and then the name, reporting the earliest.
func checkStatement(uid uint32, name, stableID, inboxSocketPath string) (id AgentID, socketPath string, err *Error) {
	if err := checkStableID(stableID); err != nil {
		return "", "", err
	}
	if inboxSocketPath == "" {
		input := "acct/" + strconv.FormatUint(uint64(uid), 10) + "/" + stableID
		sum := sha256.Sum256([]byte("session:" + input))
		id = AgentID(hex.EncodeToString(sum[:]))
	} else {
		if err := checkInboxSocketPath(inboxSocketPath, stableID); err != nil {
			return "", "", err
		}
		derived, cleaned, deriveErr := AgentIDFor(inboxSocketPath)
		if deriveErr != nil {
			return "", "", inboxSocketPathError()
		}
		id, socketPath = derived, cleaned
	}
	if nameErr := envelope.CheckName(name); nameErr != nil {
		return "", "", Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT, "%s", nameErr.Error())
	}
	return id, socketPath, nil
}

func checkStableID(stableID string) *Error {
	if len(stableID) < 1 || len(stableID) > maxStableIDBytes ||
		!utf8.ValidString(stableID) || hasControlOrFormatRune(stableID) {
		return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
			"the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters")
	}
	return nil
}

func checkInboxSocketPath(inboxSocketPath, stableID string) *Error {
	if !filepath.IsAbs(inboxSocketPath) || inboxSocketPath != stableID {
		return inboxSocketPathError()
	}
	for _, elem := range strings.Split(inboxSocketPath, "/") {
		if elem == ".." {
			return inboxSocketPathError()
		}
	}
	return nil
}

func inboxSocketPathError() *Error {
	return Errorf(localpb.ErrorCode_ERROR_CODE_INVALID_ARGUMENT,
		"the inbox socket path must be absolute, contain no \"..\", and equal the stable identifier string")
}

func hasControlOrFormatRune(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool {
		return unicode.IsControl(r) || unicode.Is(unicode.Cf, r)
	}) >= 0
}
