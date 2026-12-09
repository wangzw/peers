package service

import (
	"fmt"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/wangzw/peers/internal/progname"
)

const (
	// Label is the launchd label shared by the per-user agent and the system
	// daemon.
	Label = "io.github.wangzw.peers"
	// UnitName is the systemd unit name shared by the user and system units.
	UnitName = "peers.service"
)

const systemdUserTemplate = `[Unit]
Description=peers Broker for this account
Documentation=https://github.com/wangzw/peers

[Service]
Type=simple
ExecStart=%s run --allow-degraded
Restart=always
RestartSec=5
UMask=0077

[Install]
WantedBy=default.target
`

const systemdSystemTemplate = `[Unit]
Description=peers system Broker
Documentation=https://github.com/wangzw/peers
Wants=network-online.target
After=network-online.target

[Service]
Type=simple
ExecStart=%s run --allow-degraded
Restart=always
RestartSec=5
UMask=0022
NoNewPrivileges=yes
# Keep a runaway Broker from exhausting the host's PIDs.
TasksMax=8192
# Keep connections and access-check pipes from exhausting the host's
# descriptors.
LimitNOFILE=65536
# RegisterAgent's third step calls os.Lstat on the inbox socket a session
# registers, so the Broker must see the real /tmp and /run. Do not add
# ProtectHome, PrivateTmp or ProtectSystem.

[Install]
WantedBy=multi-user.target
`

const launchAgentTemplate = `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>io.github.wangzw.peers</string>
	<key>ProgramArguments</key>
	<array>
		<string>%s</string>
		<string>run</string>
		<string>--allow-degraded</string>
	</array>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
	<key>ProcessType</key>
	<string>Background</string>
	<key>Umask</key>
	<integer>63</integer>
	<key>StandardOutPath</key>
	<string>%s</string>
	<key>StandardErrorPath</key>
	<string>%s</string>
	<key>EnvironmentVariables</key>
	<dict>
		<key>PEERS_RUN_LOG</key>
		<string>%s</string>
	</dict>
</dict>
</plist>
`

const launchDaemonTemplate = `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>io.github.wangzw.peers</string>
	<key>ProgramArguments</key>
	<array>
		<string>%s</string>
		<string>run</string>
		<string>--allow-degraded</string>
	</array>
	<key>UserName</key>
	<string>root</string>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
	<key>Umask</key>
	<integer>18</integer>
	<key>StandardOutPath</key>
	<string>/var/log/peers/broker.log</string>
	<key>StandardErrorPath</key>
	<string>/var/log/peers/broker.log</string>
	<key>EnvironmentVariables</key>
	<dict>
		<key>PEERS_RUN_LOG</key>
		<string>/var/log/peers/broker.log</string>
	</dict>
</dict>
</plist>
`

const relaySystemdUserTemplate = `[Unit]
Description=peers relay for this account
Documentation=https://github.com/wangzw/peers

[Service]
Type=simple
ExecStart=%s run
Restart=always
RestartSec=5
UMask=0077
LimitNOFILE=65536

[Install]
WantedBy=default.target
`

const relaySystemdSystemTemplate = `[Unit]
Description=peers system relay
Documentation=https://github.com/wangzw/peers
Wants=network-online.target
After=network-online.target

[Service]
Type=simple
User=%s
Group=%s
ExecStart=%s run
Restart=always
RestartSec=5
UMask=0077
NoNewPrivileges=yes
AmbientCapabilities=CAP_NET_BIND_SERVICE
CapabilityBoundingSet=CAP_NET_BIND_SERVICE
TasksMax=4096
LimitNOFILE=65536
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
RuntimeDirectory=peers-relay
RuntimeDirectoryMode=0700
RuntimeDirectoryPreserve=yes
ReadWritePaths=/var/lib/peers-relay

[Install]
WantedBy=multi-user.target
`

const relayLaunchAgentTemplate = `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>io.github.wangzw.peers.relay</string>
	<key>ProgramArguments</key>
	<array>
		<string>%s</string>
		<string>run</string>
	</array>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
	<key>ProcessType</key>
	<string>Background</string>
	<key>Umask</key>
	<integer>63</integer>
	<key>SoftResourceLimits</key>
	<dict>
		<key>NumberOfFiles</key>
		<integer>65536</integer>
	</dict>
	<key>HardResourceLimits</key>
	<dict>
		<key>NumberOfFiles</key>
		<integer>65536</integer>
	</dict>
	<key>StandardOutPath</key>
	<string>%s</string>
	<key>StandardErrorPath</key>
	<string>%s</string>
	<key>EnvironmentVariables</key>
	<dict>
		<key>PEERS_RUN_LOG</key>
		<string>%s</string>
	</dict>
</dict>
</plist>
`

const relayLaunchDaemonTemplate = `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>io.github.wangzw.peers.relay</string>
	<key>ProgramArguments</key>
	<array>
		<string>%s</string>
		<string>run</string>
	</array>
	<key>UserName</key>
	<string>%s</string>
	<key>GroupName</key>
	<string>%s</string>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
	<key>Umask</key>
	<integer>63</integer>
	<key>SoftResourceLimits</key>
	<dict>
		<key>NumberOfFiles</key>
		<integer>65536</integer>
	</dict>
	<key>HardResourceLimits</key>
	<dict>
		<key>NumberOfFiles</key>
		<integer>65536</integer>
	</dict>
	<key>StandardOutPath</key>
	<string>/var/log/peers-relay/relay.log</string>
	<key>StandardErrorPath</key>
	<string>/var/log/peers-relay/relay.log</string>
	<key>EnvironmentVariables</key>
	<dict>
		<key>PEERS_RUN_LOG</key>
		<string>/var/log/peers-relay/relay.log</string>
	</dict>
</dict>
</plist>
`

// SystemdUserUnit returns the systemd user unit that starts the Broker when
// the account logs in. The unit runs the Broker through the peers-broker link
// beside exe.
func SystemdUserUnit(exe string) (string, error) {
	exec, err := systemdExecStart(progname.Path(exe, progname.Broker))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(systemdUserTemplate, exec), nil
}

// SystemdSystemUnit returns the systemd system unit that starts the system
// Broker when the machine boots. The unit runs the Broker through the
// peers-broker link beside exe.
func SystemdSystemUnit(exe string) (string, error) {
	exec, err := systemdExecStart(progname.Path(exe, progname.Broker))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(systemdSystemTemplate, exec), nil
}

// LaunchAgentPlist returns the launchd agent that starts the Broker when the
// account logs in, through the peers-broker link beside exe. Standard output
// and standard error go to logPath.
func LaunchAgentPlist(exe, logPath string) (string, error) {
	link := progname.Path(exe, progname.Broker)
	if err := validatePath("executable", link); err != nil {
		return "", err
	}
	if err := validatePath("log path", logPath); err != nil {
		return "", err
	}
	escapedExe := escapeXML(link)
	escapedLog := escapeXML(logPath)
	return fmt.Sprintf(launchAgentTemplate, escapedExe, escapedLog, escapedLog, escapedLog), nil
}

// LaunchDaemonPlist returns the launchd daemon that starts the system Broker
// when the machine boots, through the peers-broker link beside exe.
func LaunchDaemonPlist(exe string) (string, error) {
	link := progname.Path(exe, progname.Broker)
	if err := validatePath("executable", link); err != nil {
		return "", err
	}
	return fmt.Sprintf(launchDaemonTemplate, escapeXML(link)), nil
}

// RelaySystemdUserUnit returns the systemd user unit that starts the relay when
// the account logs in. The unit runs the relay through the peers-relay link
// beside exe.
func RelaySystemdUserUnit(exe string) (string, error) {
	exec, err := systemdExecStart(progname.Path(exe, progname.Relay))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(relaySystemdUserTemplate, exec), nil
}

// The relay account names this package renders when the relay hook is absent,
// as in the post-update step, which receives no relay hooks. The product names
// live in internal/relay and reach the installation through RelayHooks.Account.
const (
	relayAccountNameLinux  = "peers-relay"
	relayAccountNameDarwin = "_peers-relay"
)

// relayAccountNamesFor returns the relay account and group names to render for
// opts: the relay hook's when it is set, otherwise the platform's names.
func relayAccountNamesFor(opts Options) (user, group string) {
	if opts.Relay.Account != nil {
		return opts.Relay.Account()
	}
	if opts.GOOS == "darwin" {
		return relayAccountNameDarwin, relayAccountNameDarwin
	}
	return relayAccountNameLinux, relayAccountNameLinux
}

// RelaySystemdSystemUnit returns the systemd system unit that starts the system
// relay when the machine boots, as the relay account named by the platform.
func RelaySystemdSystemUnit(exe string) (string, error) {
	return relaySystemdSystemUnit(exe, relayAccountNameLinux, relayAccountNameLinux)
}

// relaySystemdSystemUnit renders the system unit that starts the relay as user
// and group, through the peers-relay link beside exe.
func relaySystemdSystemUnit(exe, user, group string) (string, error) {
	exec, err := systemdExecStart(progname.Path(exe, progname.Relay))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(relaySystemdSystemTemplate, user, group, exec), nil
}

// RelayLaunchAgentPlist returns the launchd agent that starts the relay when the
// account logs in, through the peers-relay link beside exe. Standard output and
// standard error go to logPath.
func RelayLaunchAgentPlist(exe, logPath string) (string, error) {
	link := progname.Path(exe, progname.Relay)
	if err := validatePath("executable", link); err != nil {
		return "", err
	}
	if err := validatePath("log path", logPath); err != nil {
		return "", err
	}
	escapedExe := escapeXML(link)
	escapedLog := escapeXML(logPath)
	return fmt.Sprintf(relayLaunchAgentTemplate, escapedExe, escapedLog, escapedLog, escapedLog), nil
}

// RelayLaunchDaemonPlist returns the launchd daemon that starts the system relay
// when the machine boots, as the relay account named by the platform.
func RelayLaunchDaemonPlist(exe string) (string, error) {
	return relayLaunchDaemonPlist(exe, relayAccountNameDarwin, relayAccountNameDarwin)
}

// relayLaunchDaemonPlist renders the daemon that starts the relay as user and
// group, through the peers-relay link beside exe.
func relayLaunchDaemonPlist(exe, user, group string) (string, error) {
	link := progname.Path(exe, progname.Relay)
	if err := validatePath("executable", link); err != nil {
		return "", err
	}
	return fmt.Sprintf(relayLaunchDaemonTemplate, escapeXML(link), escapeXML(user), escapeXML(group)), nil
}

func validatePath(kind, path string) error {
	if !filepath.IsAbs(path) {
		return fmt.Errorf("cannot write the %s %q: the path must be absolute", kind, path)
	}
	for _, r := range path {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("cannot write the %s: the path contains a control character", kind)
		}
	}
	return nil
}

// systemdExecStart renders path for an ExecStart= line, doubling percent signs
// and dollar signs and quoting a path that needs it.
func systemdExecStart(path string) (string, error) {
	if err := validatePath("executable", path); err != nil {
		return "", err
	}
	exec := strings.ReplaceAll(path, "%", "%%")
	exec = strings.ReplaceAll(exec, "$", "$$")
	if strings.ContainsAny(path, "\"'\\;") || strings.ContainsFunc(path, unicode.IsSpace) {
		exec = strings.ReplaceAll(exec, `\`, `\\`)
		exec = strings.ReplaceAll(exec, `"`, `\"`)
		return `"` + exec + `"`, nil
	}
	return exec, nil
}

// escapeXML escapes the five XML metacharacters in a single pass, so the
// ampersands it introduces are not escaped again.
func escapeXML(s string) string {
	return strings.NewReplacer(
		"&", "&amp;",
		"<", "&lt;",
		">", "&gt;",
		`"`, "&quot;",
		"'", "&apos;",
	).Replace(s)
}
