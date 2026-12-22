package main

import (
	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/service"
)

// Help group IDs; every visible command belongs to one of the groups its tree
// registers. The IDs may repeat across trees because each root holds its own.
const (
	groupPairing   = "pairing"
	groupMessaging = "messaging"
	groupRelay     = "relay"
	groupInstall   = "install"
	groupService   = "service"
	groupBroker    = "broker"
	groupConfig    = "config"
	groupUsers     = "users"
)

// withGroup puts a command in the help group id and returns it, so a shared
// constructor can serve a tree that names its group differently.
func withGroup(cmd *cobra.Command, id string) *cobra.Command {
	cmd.GroupID = id
	return cmd
}

// addClientCommands builds the client tree: the pairing, messaging, relay,
// installation and hidden commands of the peers program.
func (a *app) addClientCommands(root *cobra.Command) {
	addPairingCommands(root, a)
	root.AddCommand(withGroup(a.newAddressCommand(), groupMessaging))
	root.AddCommand(withGroup(a.newChatCommand(), groupMessaging))
	root.AddCommand(withGroup(a.newConfigRelayCommand(), groupRelay))
	addInstallationCommands(root, a)
	a.addMCPCommand(root)
	a.addInternalCommands(root)
	if addGenManCommand != nil {
		addGenManCommand(root, a)
	}
}

// addBrokerCommands builds the peers-broker tree: the Broker service, its
// administration commands and its configuration.
func (a *app) addBrokerCommands(root *cobra.Command) {
	root.AddCommand(
		withGroup(a.serviceRunBrokerCommand(), groupService),
		withGroup(a.serviceInstallCommand(service.KindBroker), groupService),
		withGroup(a.serviceRemoveCommand(service.KindBroker), groupService),
		withGroup(a.serviceControlCommand(service.KindBroker, "start", "Start the local Broker service"), groupService),
		withGroup(a.serviceControlCommand(service.KindBroker, "stop", "Stop the local Broker service"), groupService),
		withGroup(a.serviceControlCommand(service.KindBroker, "restart", "Restart the local Broker service"), groupService),
		withGroup(a.serviceStatusBrokerCommand(), groupService),
		withGroup(a.serviceOnlineCommand(), groupBroker),
		withGroup(a.serviceOfflineCommand(), groupBroker),
		withGroup(a.serviceAuditCommand(), groupBroker),
		withGroup(a.newInitCommand(), groupConfig),
		withGroup(a.newConfigCommand(), groupConfig),
	)
}

// addRelayCommands builds the peers-relay tree: the relay service, its users
// and its API keys.
func (a *app) addRelayCommands(root *cobra.Command) {
	root.AddCommand(
		withGroup(a.serviceRunRelayCommand(), groupService),
		withGroup(a.serviceInstallCommand(service.KindRelay), groupService),
		withGroup(a.serviceRemoveCommand(service.KindRelay), groupService),
		withGroup(a.serviceControlCommand(service.KindRelay, "start", "Start the relay service"), groupService),
		withGroup(a.serviceControlCommand(service.KindRelay, "stop", "Stop the relay service"), groupService),
		withGroup(a.serviceControlCommand(service.KindRelay, "restart", "Restart the relay service"), groupService),
		withGroup(a.serviceStatusRelayCommand(), groupService),
		withGroup(a.newRelayUserCommand(), groupUsers),
		withGroup(a.newRelayKeyCommand(), groupUsers),
		withGroup(a.newRelayConfigCommand(), groupConfig),
	)
}

func addPairingCommands(root *cobra.Command, a *app) {
	a.addBrokerAndKeyCommands(root)
}

func addInstallationCommands(root *cobra.Command, a *app) {
	root.AddCommand(newUpdateCommand(a), newUninstallCommand(a))
}
