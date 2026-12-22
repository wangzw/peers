package broker

// Event names for the structured runtime log; each value is the "event" field
// of one log record.
const (
	EvBrokerStarted                 = "broker_started"
	EvBrokerStopping                = "broker_stopping"
	EvStartupFailed                 = "startup_failed"
	EvStaleTempsSweepFailed         = "broker_stale_temps_sweep_failed"
	EvStateFileIgnored              = "state_file_ignored"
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
	EvRegisterEventsOverflow        = "register_events_overflow"
	EvSessionTopicDropped           = "session_topic_dropped"
	EvAgentRenamed                  = "agent_renamed"
	EvLogLevelChanged               = "log_level_changed"
	EvUpdateCheckFailed             = "update_check_failed"
	EvRemoteMemberInvalid           = "remote_member_invalid"
	EvPeerDeliveryErrorUnrecognized = "peer_delivery_error_unrecognized"
	EvNameOwnerTableFull            = "name_owner_table_full"
	EvNameOwnersUnreadable          = "name_owners_unreadable"
	EvNameOwnersWriteFailed         = "name_owners_write_failed"
	EvNameOwnersCorruptRemoved      = "broker_name_owners_corrupt_removed"
	EvDeliveryRefusedOwner          = "delivery_refused_owner"
	// EvFileTransferFinished is the run log line of one finished transfer.
	EvFileTransferFinished = "file_transfer_finished"
	// EvFilesAcceptFromUnresolved is the run log line of a files.accept_from
	// entry that does not resolve; EvFilesAcceptFromResolved is the line of one
	// that does, with its resolved form.
	EvFilesAcceptFromUnresolved = "files_accept_from_unresolved"
	EvFilesAcceptFromResolved   = "files_accept_from_resolved"
	// EvDirectHandoffUnavailable logs that the direct-handoff listener could not
	// be created, so local transfers splice instead.
	EvDirectHandoffUnavailable = "direct_handoff_unavailable"
	// EvDirectHandoffPermsApplied and EvDirectHandoffPermsFailed log applying
	// the local socket's permissions to the direct-handoff socket.
	EvDirectHandoffPermsApplied = "direct_handoff_perms_applied"
	EvDirectHandoffPermsFailed  = "direct_handoff_perms_failed"
)

// Event names of the local interface limits.
const (
	EvLocalConnectionLimitReached = "local_connection_limit_reached"
	EvRegisterLimitReached        = "register_limit_reached"
)
