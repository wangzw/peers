package service

import (
	"context"
	"errors"
)

// relayAccountRecordPath is the file that records which of the relay account
// and its group a peers installation created.
const relayAccountRecordPath = "/var/lib/peers/relay-account"

// RelayAccount describes the unprivileged account a system-level relay runs as
// and the group of its own.
type RelayAccount struct {
	User    string // the account name
	Group   string // the relay group, the account's primary group
	UID     uint32 // the account's user id
	GID     uint32 // the relay group's group id
	Created bool   // this call created the account
}

// EnsureRelayAccount creates the relay group and account when they do not
// exist, reuses ones that satisfy the installation's rules, and records what
// the installation created. It runs at the system level as root only.
func EnsureRelayAccount(ctx context.Context, opts Options) (RelayAccount, error) {
	return RelayAccount{}, errors.New("EnsureRelayAccount is not implemented")
}
