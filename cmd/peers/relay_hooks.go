package main

import (
	"time"

	"github.com/wangzw/peers/internal/relay"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/service"
)

// bindRelayHooks completes base with the relay module's binding, keeping the
// Paths and ReadStatus hooks base already sets. The command line passes an
// empty base; the options seam of a test can replace those two hooks.
func bindRelayHooks(base service.RelayHooks, home string) service.RelayHooks {
	hooks := relayServiceHooks(home)
	if base.Paths != nil {
		hooks.Paths = base.Paths
	}
	if base.ReadStatus != nil {
		hooks.ReadStatus = base.ReadStatus
	}
	return hooks
}

// relayServiceHooks binds the relay module to the hooks the service package
// needs. home is the account home the paths function resolved; the system
// level ignores it.
func relayServiceHooks(home string) service.RelayHooks {
	return service.RelayHooks{
		Paths: func(euid int) service.RelayPaths {
			return relayPathsForService(relay.PathsFor(relayLevelForService(euid), home, service.RuntimeDir(euid)))
		},
		Account:        relay.Account,
		ConfigTemplate: relay.ConfigTemplate,
		UsersTemplate:  relayusers.Template,
		AddressSet: func(configFile string) (bool, error) {
			return relay.AddressSetInFile(configFile)
		},
		Listen: func(configFile string) (string, error) {
			config, err := relay.LoadConfig(configFile)
			if err != nil {
				return "", err
			}
			return config.Listen(), nil
		},
		DataDir: func(configFile string) (string, bool, error) {
			return relay.DataDirInFile(configFile)
		},
		ReadStatus: func(statusFile string) (service.RelayStatus, error) {
			status, err := relay.ReadStatus(statusFile)
			if err != nil {
				return service.RelayStatus{}, err
			}
			return relayStatusForService(status), nil
		},
		V1StatusFiles: func(level service.Level) []service.V1StatusFile {
			if level != service.LevelSystem {
				return nil
			}
			return []service.V1StatusFile{{
				Path: relay.V1SystemStatusFile(),
				Read: func(path string) (service.RelayStatus, error) {
					status, err := readV1SystemStatus(path)
					if err != nil {
						return service.RelayStatus{}, err
					}
					return relayStatusForService(status), nil
				},
			}}
		},
	}
}

// readV1SystemStatus reads a version 1 status record with its path's owner
// rule. A test replaces it with a record no test can own as root.
var readV1SystemStatus = relay.ReadV1SystemStatus

// relayLevelForService maps the effective uid a service command runs as to the
// level whose paths it uses: root for the system level, any other account for
// its user level.
func relayLevelForService(euid int) relay.Level {
	if euid == 0 {
		return relay.LevelSystem
	}
	return relay.LevelUser
}

// relayPathsForService copies the relay module's paths into the service
// package's own type.
func relayPathsForService(paths relay.Paths) service.RelayPaths {
	return service.RelayPaths{
		ConfigFile: paths.ConfigFile,
		UsersFile:  paths.UsersFile,
		DataDir:    paths.DataDir,
		LockFile:   paths.LockFile,
		StatusFile: paths.StatusFile,
	}
}

// derefTime returns the time t points at, or the zero time when t is nil.
func derefTime(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

// relayStatusForService copies the fields of a relay status record into the
// service package's own type.
func relayStatusForService(status relay.Status) service.RelayStatus {
	var warnings []service.RelayWarning
	for _, warning := range status.Warnings {
		warnings = append(warnings, service.RelayWarning{Code: warning.Code, Message: warning.Message})
	}
	return service.RelayStatus{
		PID:                       status.PID,
		Version:                   status.Version,
		AvailableVersion:          status.AvailableVersion,
		StartedAt:                 status.StartedAt,
		UpdatedAt:                 status.UpdatedAt,
		Listen:                    status.Listen,
		DataDir:                   status.DataDir,
		Address:                   status.Address,
		TLS:                       status.TLS,
		SelfSignedNotAfter:        derefTime(status.SelfSignedNotAfter),
		PendingRestart:            status.PendingRestart,
		ObsoleteKeys:              status.ObsoleteKeys,
		ConfigError:               status.ConfigError,
		UsersError:                status.UsersError,
		Users:                     status.Users,
		Keys:                      status.Keys,
		ConfigDigest:              status.ConfigDigest,
		Connections:               status.Connections,
		Unauthenticated:           status.Unauthenticated,
		Evictions:                 status.Evictions,
		Registrations:             status.Registrations,
		PendingDials:              status.PendingDials,
		RelayedConnections:        status.RelayedConnections,
		MaxRelayedConnections:     status.MaxRelayedConnections,
		ThrottledConnections:      status.ThrottledConnections,
		RelayThrottledConnections: status.RelayThrottledConnections,
		BytesForwarded:            status.BytesForwarded,
		Memory:                    relayMemoryForService(status.Memory),
		Usage:                     relayUsageForService(status.Usage),
		Warnings:                  warnings,
	}
}

// relayMemoryForService copies the relay status record's memory object into the
// service package's own type.
func relayMemoryForService(m relay.Memory) service.RelayMemory {
	return service.RelayMemory{
		Available:            m.Available,
		Source:               m.Source,
		Required:             m.Required,
		Share:                m.Share,
		PerRelayedConnection: m.PerRelayedConnection,
	}
}

// relayUsageForService copies the relay status record's usage records into the
// service package's own type, keeping the record's order. A record without
// usage maps to nil.
func relayUsageForService(usage []relay.UserUsage) []service.RelayUserUsage {
	if usage == nil {
		return nil
	}
	out := make([]service.RelayUserUsage, len(usage))
	for i, u := range usage {
		out[i] = service.RelayUserUsage{
			User:                     u.User,
			Registrations:            u.Registrations,
			RelayedConnections:       u.RelayedConnections,
			ControlConnections:       u.ControlConnections,
			BytesSent:                u.BytesSent,
			RelayedConnectionsOpened: u.RelayedConnectionsOpened,
			Throttled:                u.Throttled,
			Since:                    u.Since,
			Quota:                    u.Quota,
			QuotaUsed:                u.QuotaUsed,
			QuotaResetsAt:            u.QuotaResetsAt,
		}
	}
	return out
}
