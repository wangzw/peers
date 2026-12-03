package broker

import "github.com/wangzw/peers/internal/broker/localpb"

const agentLimitKey = "broker.max_agents_per_account"

const agentLimitDefault = 256

// agentLimitLocked refuses a new agent when caller's account already holds the
// limit. Callers hold Broker.mu and call it immediately before a new agent
// enters b.agents.
func (b *Broker) agentLimitLocked(caller Caller, accountKey uint32) *Error {
	limit := agentLimitDefault
	if v, err := b.deps.Config.Get(agentLimitKey); err != nil {
		b.log.Warn(EvAgentRegistered, "error", err, "key", agentLimitKey)
	} else if v.Int < 1 {
		b.log.Warn(EvAgentRegistered, "key", agentLimitKey, "value", v.Int)
	} else {
		limit = int(v.Int)
	}

	count := 0
	for _, a := range b.agents {
		if a.accountKey == accountKey {
			count++
		}
	}
	if count < limit {
		return nil
	}
	b.log.Warn(EvRegisterLimitReached, "uid", caller.UID, "limit", limit)
	return Errorf(localpb.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
		"cannot register: account %s already holds %d agents, the limit set by broker.max_agents_per_account",
		callerAccount(caller), count)
}
