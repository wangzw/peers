package broker

// Event names for the structured runtime log; each value is the "event" field
// of one log record.
const (
	EvBrokerStarted                 = "broker_started"
	EvBrokerStopping                = "broker_stopping"
	EvStartupFailed                 = "startup_failed"
	EvDegradedEntered               = "degraded_entered"
	EvDegradedLeft                  = "degraded_left"
	EvDegradedReasonChanged         = "degraded_reason_changed"
	EvLockLost                      = "account_lock_lost"
	EvAccountLockTouchFailed        = "account_lock_touch_failed"
	EvAccountLockTouchRecovered     = "account_lock_touch_recovered"
	EvRuntimeDirTouchFailed         = "runtime_dir_touch_failed"
	EvRuntimeDirTouchRecovered      = "runtime_dir_touch_recovered"
	EvLocalSocketTouchFailed        = "local_socket_touch_failed"
	EvLocalSocketTouchRecovered     = "local_socket_touch_recovered"
	EvRuntimeDirFallback            = "runtime_dir_fallback"
	EvLocalSocketBindRetry          = "local_socket_bind_retry"
	EvLocalSocketRebound            = "local_socket_rebound"
	EvLocalSocketRebindFailed       = "local_socket_rebind_failed"
	EvConnectionRejected            = "local_connection_rejected"
	EvHelloVersionMismatch          = "hello_version_mismatch"
	EvAgentRegistered               = "agent_registered"
	EvAgentUnregistered             = "agent_unregistered"
	EvRegistrationWaiting           = "registration_waiting"
	EvRegisterEventsOverflow        = "register_events_overflow"
	EvAgentRenamed                  = "agent_renamed"
	EvAgentSocketChanged            = "agent_socket_changed"
	EvRecordRereadFailed            = "session_record_reread_failed"
	EvRegistryWatchFailed           = "session_registry_watch_failed"
	EvLogLevelChanged               = "log_level_changed"
	EvUpdateCheckFailed             = "update_check_failed"
	EvRemoteMemberInvalid           = "remote_member_invalid"
	EvSessionProtocolUnrecognized   = "session_protocol_unrecognized"
	EvPeerDeliveryErrorUnrecognized = "peer_delivery_error_unrecognized"
	EvNameOwnerTableFull            = "name_owner_table_full"
	EvNameOwnersUnreadable          = "name_owners_unreadable"
	EvNameOwnersWriteFailed         = "name_owners_write_failed"
	EvDeliveryRefusedOwner          = "delivery_refused_owner"
)

// Event names of the local interface limits.
const (
	EvLocalConnectionLimitReached = "local_connection_limit_reached"
	EvRegisterLimitReached        = "register_limit_reached"
)
