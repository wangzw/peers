package relayserver

import (
	"sync"
)

func validConfig() Config {
	cfg := DefaultConfig()
	cfg.Address = "relay.example:443"
	cfg.Mode = ModeOff
	cfg.TLS = nil
	return cfg
}

func validDeps() Deps {
	var key [32]byte
	key[0] = 1
	return Deps{
		Users:        newMemUsers(),
		Limits:       fixedLimits{limits: DefaultLimits()},
		DialerTagKey: key,
	}
}

// fixedLimits is a LimitSource whose answers a test sets.
type fixedLimits struct {
	limits Limits
}

func (f fixedLimits) LimitsFor(string) Limits { return f.limits }

// memUsers is an in-memory UserSource.
type memUsers struct {
	mu    sync.RWMutex
	keys  map[[32]byte]KeyInfo
	users map[string]bool
}

func newMemUsers() *memUsers {
	return &memUsers{keys: map[[32]byte]KeyInfo{}, users: map[string]bool{}}
}

func (m *memUsers) add(hash [32]byte, info KeyInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.keys[hash] = info
	m.users[info.User] = true
}

func (m *memUsers) setUser(user string, present bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if present {
		m.users[user] = true
	} else {
		delete(m.users, user)
	}
}

func (m *memUsers) Lookup(hash [32]byte) (KeyInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	info, ok := m.keys[hash]
	return info, ok
}

func (m *memUsers) HasUser(user string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.users[user]
}
