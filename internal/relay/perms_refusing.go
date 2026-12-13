package relay

import "github.com/wangzw/peers/pkg/macacl"

// relayRefusingRights is the macOS refusing set of a relay file. The users and
// keys file holds key hashes, so on macOS any allow entry of an account other
// than the owner refuses the file whatever right it grants, read included; the
// Linux check judges named POSIX entries by their mask instead. Every right
// bit is therefore refused.
const relayRefusingRights = macacl.Rights(^uint32(0))
