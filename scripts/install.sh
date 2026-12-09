#!/bin/sh
# Install peers from an extracted release archive.
#
# The archive keeps this script next to the peers binary. The script
# installs that binary, starts the Broker as a user or system
# service, and registers the MCP server for the account that runs it. It never
# downloads anything, so it works on a host without network access.
#
# Usage:
#   sh ./install.sh [--system | --user] [--prefix <dir>] [--no-service]
#                   [--no-mcp] [--admin-group <name>] [--join-admin-group]
#                   [--no-admin-group]
#
#   --system        install for the whole host. The script runs itself through
#                   sudo when it is not root. The binary goes to /usr/local/bin
#                   unless --prefix says otherwise, and the service runs at
#                   boot.
#   --user          install for the account that runs the script. The account
#                   must not be root.
#   --prefix <dir>  install the binary in <dir> instead of the default:
#                   $HOME/.local/bin for a user install and
#                   /usr/local/bin for a system install. Without it, when a
#                   service of the same level is installed, the binary goes
#                   into the directory of the binary that service runs.
#   --no-service    do not install the Broker service; the configuration file
#                   is still written.
#   --no-mcp        do not register the MCP server with any agent program.
#   --admin-group <name>
#                   manage the system Broker through <name> instead of
#                   the default peers group; passed to
#                   "peers-broker install".
#   --join-admin-group
#                   add the account that ran sudo to the admin group without
#                   asking.
#   --no-admin-group
#                   do not ask to add the account that ran sudo to the admin
#                   group.
#   -h, --help      print this help and exit.
#
# --via-sudo is internal to the re-exec through sudo: the outer run passes it
# to the inner run, which then reports a failed installation with status 4
# instead of 1, because sudo itself exits with 1 when it fails. It is not an
# option for callers and is absent from the usage text.
#
# Without --system or --user the script chooses the level itself. Root installs
# for every account without asking. An account without a controlling terminal
# gets a user install without waiting for input. An account with a
# controlling terminal is asked whether to install for every account, and is
# asked whether to upgrade the existing system installation when the host
# already has one; answering no to the upgrade leaves the host unchanged.
#
# A system install asks, on the controlling terminal, whether to add the
# account that ran sudo to the admin group, so that account can manage the
# Broker without sudo after logging in again. The answer defaults to no. The
# prompt is skipped when the answer cannot be read, and when the account is
# already in the group.
#
# Uninstall with "peers uninstall". This script does not uninstall
# anything.

set -eu

system=0
system_set=0
user_set=0
prefix=
prefix_set=0
install_service=1
install_mcp=1
admin_group=peers
admin_group_set=0
join_admin_group=0
no_admin_group=0
via_sudo=0

# fail reports the step that failed and exits. Every step that can fail calls
# it explicitly, so the message names the part of the installation that stopped
# rather than leaving the caller with a bare shell exit status.
fail() {
	printf 'install.sh: %s\n' "$1" >&2
	exit 1
}

# The completion writer stages generated content in a root-owned temporary file
# under /tmp before copying it into the target directory. Remove that file when
# the script exits or is interrupted, so an abort does not leave it behind.
# _write_stage names the current file and is empty when there is none.
_write_stage=
remove_stage() {
	if [ -n "$_write_stage" ]; then
		# Clear the name before removing the file. A signal that arrives while
		# rm runs then finds no name here, and the trap at exit never removes a
		# file another process created at the same path after the removal.
		_stage_path=$_write_stage
		_write_stage=
		rm -f "$_stage_path" || :
	fi
}
# on_exit removes the staging file and maps status 1 to 4 for the inner run
# under sudo; every other status is unchanged.
on_exit() {
	_exit_status=$?
	remove_stage
	if [ "$via_sudo" -eq 1 ] && [ "$_exit_status" -eq 1 ]; then
		exit 4
	fi
	exit "$_exit_status"
}
trap on_exit EXIT
trap 'remove_stage; trap - EXIT; exit 129' HUP
trap 'remove_stage; trap - EXIT; exit 130' INT
trap 'remove_stage; trap - EXIT; exit 143' TERM

# ask_tty writes the prompt to the controlling terminal and reads one line from
# it, never from stdin: when the script is piped into sh, stdin is the script
# itself. It prints the answer without its newline and returns 0 when a line was
# read, so an empty answer is distinct from a terminal that could not be read.
ask_tty() {
	printf '%s' "$1" 2>/dev/null >/dev/tty || return 1
	_reply=
	if ! _reply=$( { read -r _line && printf '%s' "$_line"; } 2>/dev/null </dev/tty ); then
		printf '\n' 2>/dev/null >/dev/tty || true
		return 1
	fi
	printf '\n' 2>/dev/null >/dev/tty || true
	printf '%s' "$_reply"
	return 0
}

# version_parts prints the three numeric fields of a release version of the
# form MAJOR.MINOR.PATCH, separated by spaces. It returns 1 for any other form,
# such as the development build "dev" or a pre-release, whose order this script
# does not try to establish.
version_parts() {
	case $1 in
		''|*[!0-9.]*) return 1 ;;
		.*|*.|*..*) return 1 ;;
	esac
	_rest=${1#*.}
	[ "$_rest" = "$1" ] && return 1
	_major=${1%%.*}
	_minor=${_rest%%.*}
	_patch=${_rest#*.}
	[ "$_patch" = "$_rest" ] && return 1
	case $_minor in
		''|*.*) return 1 ;;
	esac
	case $_patch in
		''|*.*) return 1 ;;
	esac
	printf '%s %s %s\n' "$_major" "$_minor" "$_patch"
}

# strip_leading_zeros removes the leading zeros from one numeric field, so the
# integer comparisons below do not depend on how the shell reads a value such
# as 08.
strip_leading_zeros() {
	_value=$1
	while :; do
		case $_value in
			0?*) _value=${_value#0} ;;
			*) break ;;
		esac
	done
	printf '%s\n' "$_value"
}

# compare_versions prints "newer" when $1 is a later release than $2, "older"
# when it is earlier, and "same" when they are equal. Two identical strings name
# the same version even without the release form, so replacing a development
# build or a pre-release with itself is a reinstall. Other fields are compared
# as numbers, so 0.10.0 is newer than 0.9.0. A version that does not have the
# release form prints "unknown"; the caller then reports a replacement rather
# than claim an order it cannot establish.
compare_versions() {
	if [ "$1" = "$2" ]; then
		printf 'same\n'
		return 0
	fi
	if ! _left=$(version_parts "$1") || ! _right=$(version_parts "$2"); then
		printf 'unknown\n'
		return 0
	fi
	_left_major=${_left%% *}
	_left=${_left#* }
	_left_minor=${_left%% *}
	_left_patch=${_left#* }
	_right_major=${_right%% *}
	_right=${_right#* }
	_right_minor=${_right%% *}
	_right_patch=${_right#* }
	_left_major=$(strip_leading_zeros "$_left_major")
	_left_minor=$(strip_leading_zeros "$_left_minor")
	_left_patch=$(strip_leading_zeros "$_left_patch")
	_right_major=$(strip_leading_zeros "$_right_major")
	_right_minor=$(strip_leading_zeros "$_right_minor")
	_right_patch=$(strip_leading_zeros "$_right_patch")

	_order=same
	if [ "$_left_major" -ne "$_right_major" ]; then
		if [ "$_left_major" -gt "$_right_major" ]; then _order=newer; else _order=older; fi
	elif [ "$_left_minor" -ne "$_right_minor" ]; then
		if [ "$_left_minor" -gt "$_right_minor" ]; then _order=newer; else _order=older; fi
	elif [ "$_left_patch" -ne "$_right_patch" ]; then
		if [ "$_left_patch" -gt "$_right_patch" ]; then _order=newer; else _order=older; fi
	fi
	printf '%s\n' "$_order"
}

# opencode_scan reads a JSON document on standard input and prints one line:
# "missing" when it holds no mcp.servers.peer server, "invalid" when it is not
# plain JSON (comments included), and otherwise "present" followed, field by
# field separated by a tab, by the type and command elements of that server.
# The awk program is a small JSON scanner that keeps the path of the value it
# reads, so no other tool is needed to inspect the configuration.
opencode_scan() {
	awk '
	BEGIN {
		SUBSEP = "\034"
		peerpath = "mcp" SUBSEP "servers" SUBSEP "peer"
		d = 0
		path[0] = ""
		done = 0
		bad = 0
		peer = 0
		ptype = ""
		ncmd = 0
	}
	{ buf = buf $0 "\n" }
	END {
		n = length(buf)
		i = 1
		while (i <= n && !bad) {
			c = substr(buf, i, 1)
			if (c == " " || c == "\t" || c == "\n" || c == "\r") { i++; continue }
			kind = ""
			tok = ""
			if (c == "{" || c == "}" || c == "[" || c == "]" || c == ":" || c == ",") {
				tok = c; kind = "p"; i++
			} else if (c == "\"") {
				j = i + 1
				while (j <= n) {
					ch = substr(buf, j, 1)
					if (ch == "\\") { tok = tok substr(buf, j + 1, 1); j += 2; continue }
					if (ch == "\"") break
					tok = tok ch; j++
				}
				if (j > n) { bad = 1; break }
				kind = "s"; i = j + 1
			} else if (c == "-" || c ~ /[0-9]/) {
				rest = substr(buf, i)
				if (!match(rest, /^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?/)) { bad = 1; break }
				tok = substr(rest, 1, RLENGTH); kind = "n"; i += RLENGTH
			} else if (substr(buf, i, 4) == "true") { tok = "true"; kind = "v"; i += 4 }
			else if (substr(buf, i, 5) == "false") { tok = "false"; kind = "v"; i += 5 }
			else if (substr(buf, i, 4) == "null") { tok = "null"; kind = "v"; i += 4 }
			else { bad = 1; break }

			if (d == 0) {
				if (done || (kind != "v" && kind != "n" && tok != "{" && tok != "[")) { bad = 1; break }
				consume(tok, kind)
			} else if (type[d] == "o") {
				if (st[d] == "key") {
					if (tok == "}") { if (need[d]) bad = 1; else pop() }
					else if (kind == "s") { key[d] = tok; st[d] = "colon"; need[d] = 0 }
					else bad = 1
				} else if (st[d] == "colon") {
					if (tok == ":") st[d] = "value"; else bad = 1
				} else if (st[d] == "value") {
					if (kind == "p" && tok != "{" && tok != "[") bad = 1
					else consume(tok, kind)
				} else {
					if (tok == ",") { st[d] = "key"; need[d] = 1 }
					else if (tok == "}") { if (need[d]) bad = 1; else pop() }
					else bad = 1
				}
			} else {
				if (st[d] == "value") {
					if (tok == "]") { if (need[d]) bad = 1; else pop() }
					else if (kind == "p" && tok != "{" && tok != "[") bad = 1
					else consume(tok, kind)
				} else {
					if (tok == ",") { st[d] = "value"; idx[d]++; need[d] = 1 }
					else if (tok == "]") pop()
					else bad = 1
				}
			}
		}
		if (bad || d != 0 || !done) { print "invalid"; exit }
		if (!peer) { print "missing"; exit }
		line = "present\t" ptype
		for (k = 0; k < ncmd; k++) line = line "\t" cmd[k]
		print line
	}
	function consume(t, k,   p) {
		p = valuepath()
		if (d > 0) need[d] = 0
		if (t == "{") push("o", p)
		else if (t == "[") push("a", p)
		else {
			scalar(t, p)
			if (d == 0) done = 1
			else st[d] = "sep"
		}
	}
	function valuepath(   p) {
		if (d == 0) return ""
		p = (type[d] == "o" ? key[d] : "[" idx[d] "]")
		if (path[d] == "") return p
		return path[d] SUBSEP p
	}
	function push(t, p) {
		d++
		type[d] = t
		path[d] = p
		key[d] = ""
		idx[d] = 0
		need[d] = 0
		st[d] = (t == "o" ? "key" : "value")
		if (t == "o" && p == peerpath) peer = 1
	}
	function pop() {
		d--
		if (d == 0) done = 1
		else st[d] = "sep"
	}
	function scalar(t, p,   cp, rest) {
		if (p == peerpath SUBSEP "type") ptype = t
		cp = peerpath SUBSEP "command"
		if (index(p, cp SUBSEP "[") == 1) {
			rest = substr(p, length(cp) + 2)
			if (substr(rest, length(rest), 1) != "]") return
			cmd[ncmd] = t
			ncmd++
		}
	}
	'
}

usage() {
	cat <<'EOF'
usage: sh ./install.sh [--system | --user] [--prefix <dir>] [--no-service]
                       [--no-mcp] [--admin-group <name>] [--join-admin-group]
                       [--no-admin-group]

Install peers from the extracted release archive.

  --system        install for the whole host; the script runs itself through
                  sudo when it is not root
  --user          install for the account that runs the script; the account
                  must not be root
  --prefix <dir>  install the binary in <dir> instead of $HOME/.local/bin
                  for a user install or /usr/local/bin for a
                  system install. Without it, when a service of the same
                  level is installed, the binary goes into the directory of
                  the binary that service runs.
  --no-service    do not install the Broker service; the configuration file
                  is still written
  --no-mcp        do not register the MCP server with any agent program
  --admin-group <name>
                  manage the system Broker through <name> instead of
                  the default peers group; passed to
                  "peers-broker install"
  --join-admin-group
                  add the account that ran sudo to the admin group without
                  asking
  --no-admin-group
                  do not ask to add the account that ran sudo to the admin
                  group
  -h, --help      print this help and exit

Uninstall with "peers uninstall". This script does not uninstall
anything.
EOF
}

# --via-sudo marks the inner run of a system install that the re-exec below
# started through sudo. Detect it before the script directory is resolved so
# every status-1 exit is mapped, including an early one. Only a root run
# honours it, so a caller that passes it to a non-root run keeps that run's own
# status and 4 never reaches the caller. The argument loop below consumes it.
_marker_root=0
if [ "$(id -u 2>/dev/null)" = 0 ]; then
	_marker_root=1
fi
for _argument in "$@"; do
	if [ "$_argument" = "--via-sudo" ] && [ "$_marker_root" -eq 1 ]; then
		via_sudo=1
	fi
done

# The archive root is the directory that holds this script. When $0 carries no
# slash, the caller reached the script through the current directory, as in
# "sh install.sh", so resolve it there rather than searching PATH for another
# file of the same name.
case $0 in
	*/*) _script_path=$0 ;;
	*) _script_path=./$0 ;;
esac
case $_script_path in
	*/*)
		if ! script_dir=$(CDPATH='' cd -P "${_script_path%/*}" && pwd); then
			fail "cannot resolve the directory that contains this script"
		fi
		;;
	*)
		if ! script_dir=$(CDPATH='' cd -P . && pwd); then
			fail "cannot resolve the current directory"
		fi
		;;
esac
archive_binary=$script_dir/peers

while [ "$#" -gt 0 ]; do
	case $1 in
		--system)
			system=1
			system_set=1
			;;
		--user)
			user_set=1
			;;
		--via-sudo)
			# Read by the loop above; consumed here.
			;;
		--prefix)
			if [ "$#" -lt 2 ]; then
				printf 'install.sh: --prefix needs a directory\n' >&2
				usage >&2
				exit 2
			fi
			prefix=$2
			prefix_set=1
			shift
			;;
		--prefix=*)
			prefix=${1#--prefix=}
			prefix_set=1
			;;
		--no-service)
			install_service=0
			;;
		--no-mcp)
			install_mcp=0
			;;
		--admin-group)
			if [ "$#" -lt 2 ]; then
				printf 'install.sh: --admin-group needs a group name\n' >&2
				usage >&2
				exit 2
			fi
			admin_group=$2
			admin_group_set=1
			shift
			;;
		--admin-group=*)
			admin_group=${1#--admin-group=}
			admin_group_set=1
			;;
		--join-admin-group)
			join_admin_group=1
			;;
		--no-admin-group)
			no_admin_group=1
			;;
		-h|--help)
			usage
			exit 0
			;;
		*)
			printf 'install.sh: unknown argument: %s\n' "$1" >&2
			usage >&2
			exit 2
			;;
	esac
	shift
done

if [ "$system_set" -eq 1 ] && [ "$user_set" -eq 1 ]; then
	printf 'install.sh: --system and --user cannot be used together\n' >&2
	usage >&2
	exit 2
fi

if [ "$prefix_set" -eq 1 ] && [ -z "$prefix" ]; then
	printf 'install.sh: --prefix needs a non-empty directory\n' >&2
	usage >&2
	exit 2
fi

if [ "$admin_group_set" -eq 1 ] && [ -z "$admin_group" ]; then
	printf 'install.sh: --admin-group needs a non-empty group name\n' >&2
	usage >&2
	exit 2
fi

# peers-broker install applies the same rule. A leading hyphen is rejected here
# so the name cannot be mistaken for an option, and the character set matches
# what Linux and macOS accept.
if ! printf '%s\n' "$admin_group" | LC_ALL=C grep -Eq '^[a-z_][a-z0-9_-]*$'; then
	printf 'install.sh: invalid --admin-group name: %s\n' "$admin_group" >&2
	usage >&2
	exit 2
fi

if [ "$join_admin_group" -eq 1 ] && [ "$no_admin_group" -eq 1 ]; then
	printf 'install.sh: --join-admin-group and --no-admin-group cannot be used together\n' >&2
	usage >&2
	exit 2
fi

if ! _current_uid=$(id -u); then
	fail "cannot determine the current user id"
fi

if ! _os=$(uname -s); then
	fail "cannot determine the operating system"
fi

# Choose the install level. An explicit option wins. Root installs for every
# account without asking. An account with a controlling terminal is asked
# whether to install for every account, and whether to upgrade the
# system installation when the host already has one. An account without a
# terminal gets a user install without waiting for input.
if [ "$system_set" -eq 1 ]; then
	system=1
elif [ "$user_set" -eq 1 ]; then
	system=0
elif [ "$_current_uid" -eq 0 ]; then
	system=1
elif true 2>/dev/null </dev/tty; then
	case $_os in
		Darwin) _definition=/Library/LaunchDaemons/io.github.wangzw.peers.plist ;;
		*) _definition=/etc/systemd/system/peers.service ;;
	esac
	_existing_system=0
	# stat takes a bare path on both platforms and succeeds only when it exists.
	if stat "$_definition" >/dev/null 2>&1; then
		_existing_system=1
	fi
	if [ "$_existing_system" -eq 1 ]; then
		_prompt='Upgrade the system installation? [Y/n] '
		_default=1
	else
		_prompt='Install for every account on this host? [y/N] '
		_default=0
	fi
	_choice=0
	if _answer=$(ask_tty "$_prompt"); then
		case $_answer in
			[yY]|[yY][eE][sS]) _choice=1 ;;
			'') _choice=$_default ;;
		esac
	fi
	if [ "$_choice" -eq 1 ]; then
		system=1
	else
		system=0
		if [ "$_existing_system" -eq 1 ]; then
			printf 'install.sh: the system installation was left unchanged.\n'
			exit 0
		fi
	fi
else
	system=0
fi

# A root account that asked for a user install is told to drop --user
# rather than silently installing for every account instead.
if [ "$system" -eq 0 ] && [ "$_current_uid" -eq 0 ]; then
	fail "a user install must not run as root; drop --user to install for every account"
fi

# The admin group belongs to a system install. Reject the options on a
# user install rather than silently doing nothing. The level is known
# only now: an account without --system may have chosen it at the prompt.
if [ "$system" -eq 0 ]; then
	if [ "$admin_group_set" -eq 1 ]; then
		printf 'install.sh: --admin-group is only valid with --system\n' >&2
		usage >&2
		exit 2
	fi
	if [ "$join_admin_group" -eq 1 ] || [ "$no_admin_group" -eq 1 ]; then
		printf 'install.sh: the admin group options are only valid with --system\n' >&2
		usage >&2
		exit 2
	fi
fi

if [ ! -f "$archive_binary" ]; then
	fail "no peers binary next to $0; extract the whole release archive and run sh ./install.sh from it"
fi

# A system install needs root. Recheck the same script under sudo with the
# options the caller gave, so a system choice made at the prompt and an
# explicit --system take the same path.
if [ "$system" -eq 1 ] && [ "$_current_uid" -ne 0 ]; then
	set -- --via-sudo --system
	if [ "$prefix_set" -eq 1 ]; then
		set -- "$@" --prefix "$prefix"
	fi
	if [ "$install_service" -eq 0 ]; then
		set -- "$@" --no-service
	fi
	if [ "$install_mcp" -eq 0 ]; then
		set -- "$@" --no-mcp
	fi
	if [ "$admin_group_set" -eq 1 ]; then
		set -- "$@" --admin-group "$admin_group"
	fi
	if [ "$join_admin_group" -eq 1 ]; then
		set -- "$@" --join-admin-group
	fi
	if [ "$no_admin_group" -eq 1 ]; then
		set -- "$@" --no-admin-group
	fi
	if ! command -v sudo >/dev/null 2>&1; then
		fail "a system install needs sudo, which was not found; install sudo, or pass --user for a user install"
	fi
	_sudo_status=0
	sudo sh "$script_dir/install.sh" "$@" || _sudo_status=$?
	case $_sudo_status in
		0|3)
			# The installation finished, or installed a degraded service that
			# has already explained itself.
			exit "$_sudo_status"
			;;
		4)
			# The inner run carries --via-sudo and exits with 4 where it would
			# exit with 1; an installation failure never leaves it as 1.
			printf 'install.sh: the system installation did not complete.\n' >&2
			printf 'Fix the error above and run the script again.\n' >&2
			exit 1
			;;
		1)
			# sudo itself failed and never ran the installer, for example on a
			# wrong password or a policy refusal.
			printf 'install.sh: the system installation did not complete: sudo did not run the installer.\n' >&2
			printf 'Fix the problem sudo reported above, or pass --user for a user install.\n' >&2
			exit 1
			;;
		*)
			printf 'install.sh: the system installation did not complete: the installer exited with status %d.\n' "$_sudo_status" >&2
			printf 'Fix the error above and run the script again.\n' >&2
			exit "$_sudo_status"
			;;
	esac
fi

# The directory test is sd_booted(3); PEERS_INSTALL_SYSTEMD_DIR lets the tests
# replace /run/systemd/system.
_no_service_reason=
if [ "$_os" != "Darwin" ] && [ "$install_service" -eq 1 ]; then
	_systemd_dir=/run/systemd/system
	if [ -n "${PEERS_INSTALL_SYSTEMD_DIR:-}" ]; then
		_systemd_dir=$PEERS_INSTALL_SYSTEMD_DIR
	fi
	if ! command -v systemctl >/dev/null 2>&1; then
		_no_service_reason="systemctl was not found"
	elif [ ! -d "$_systemd_dir" ]; then
		_no_service_reason="systemd is not running on this host"
	fi
	if [ -n "$_no_service_reason" ]; then
		install_service=0
	fi
fi

# service_definition_path prints the service definition for the level being
# installed, at the path peers-broker install writes. PEERS_INSTALL_SYSTEM_DEFINITION
# points the tests at a system definition inside their temporary tree; a real
# run leaves it unset and reads the real path. It returns 1 when a user
# definition path cannot be built because neither XDG_CONFIG_HOME nor HOME is
# set.
service_definition_path() {
	if [ "$system" -eq 1 ]; then
		if [ -n "${PEERS_INSTALL_SYSTEM_DEFINITION:-}" ]; then
			printf '%s\n' "$PEERS_INSTALL_SYSTEM_DEFINITION"
			return 0
		fi
		case $_os in
			Darwin) printf '%s\n' /Library/LaunchDaemons/io.github.wangzw.peers.plist ;;
			*) printf '%s\n' /etc/systemd/system/peers.service ;;
		esac
		return 0
	fi
	if [ "$_os" = "Darwin" ]; then
		if [ -z "${HOME:-}" ]; then
			return 1
		fi
		printf '%s\n' "$HOME/Library/LaunchAgents/io.github.wangzw.peers.plist"
		return 0
	fi
	_config_home=
	if [ -n "${XDG_CONFIG_HOME:-}" ]; then
		case $XDG_CONFIG_HOME in
			/*) _config_home=$XDG_CONFIG_HOME ;;
		esac
	fi
	if [ -z "$_config_home" ]; then
		if [ -z "${HOME:-}" ]; then
			return 1
		fi
		_config_home=$HOME/.config
	fi
	printf '%s\n' "$_config_home/systemd/user/peers.service"
}

# systemd_first_field prints the first field of a systemd ExecStart value the
# way systemd reads it: double quotes group, a backslash escapes the next
# character or stands for itself at the end, and unquoted whitespace separates
# fields. It returns 1 when the value holds no field.
systemd_first_field() {
	_field_rest=$1
	_field_out=
	_field_quoted=0
	_field_started=0
	while [ -n "$_field_rest" ]; do
		_field_char=${_field_rest%"${_field_rest#?}"}
		_field_rest=${_field_rest#?}
		case $_field_char in
			\\)
				if [ -n "$_field_rest" ]; then
					_field_char=${_field_rest%"${_field_rest#?}"}
					_field_rest=${_field_rest#?}
					case $_field_char in
						# A control character cannot appear in an installed
						# path; a hand-written unit may spell a space as \s
						# and a tab as \t.
						n) _field_char=$(printf '\nx'); _field_char=${_field_char%x} ;;
						t) _field_char='	' ;;
						r) _field_char=$(printf '\rx'); _field_char=${_field_char%x} ;;
						s) _field_char=' ' ;;
					esac
				fi
				_field_out="$_field_out$_field_char"
				_field_started=1
				;;
			'"')
				if [ "$_field_quoted" -eq 1 ]; then
					_field_quoted=0
				else
					_field_quoted=1
				fi
				_field_started=1
				;;
			' '|'	')
				if [ "$_field_quoted" -eq 1 ]; then
					_field_out="$_field_out$_field_char"
				elif [ "$_field_started" -eq 1 ]; then
					break
				fi
				;;
			*)
				_field_out="$_field_out$_field_char"
				_field_started=1
				;;
		esac
	done
	if [ "$_field_started" -eq 0 ]; then
		return 1
	fi
	printf '%s\n' "$_field_out"
}

# systemd_definition_binary prints the program a systemd unit runs: the first
# field of its ExecStart line, decoded from the forms peers-broker install writes,
# which double % and $. It returns 1 when the unit cannot be read or has no
# ExecStart line.
systemd_definition_binary() {
	if [ ! -r "$1" ]; then
		return 1
	fi
	_unit_found=0
	_unit_line=
	while IFS= read -r _unit_line || [ -n "$_unit_line" ]; do
		_unit_trimmed=$(printf '%s\n' "$_unit_line" | sed 's/^[[:space:]]*//; s/[[:space:]]*$//')
		case $_unit_trimmed in
			ExecStart=*)
				_unit_value=${_unit_trimmed#ExecStart=}
				_unit_found=1
				break
				;;
		esac
	done < "$1"
	if [ "$_unit_found" -eq 0 ]; then
		return 1
	fi
	_unit_value=$(printf '%s\n' "$_unit_value" | sed 's/^[[:space:]]*//')
	# systemd allows a run of prefix characters with special meanings.
	while :; do
		case $_unit_value in
			[-@+!:]*) _unit_value=${_unit_value#?} ;;
			*) break ;;
		esac
	done
	if ! _unit_field=$(systemd_first_field "$_unit_value"); then
		return 1
	fi
	printf '%s\n' "$_unit_field" | sed 's/%%/%/g; s/\$\$/$/g'
}

# service_binary_directory sets _definition_directory to the directory of the
# binary the service definition at $1 runs. It returns 1 with
# _definition_problem set when the definition cannot be read, names no absolute
# path, or names a directory that does not exist or, for a user installation,
# that this account cannot write or a binary another account owns.
service_binary_directory() {
	_definition_file=$1
	if [ "$_os" = "Darwin" ]; then
		if ! _definition_binary=$(plutil -extract ProgramArguments.0 raw -o - "$_definition_file" 2>/dev/null); then
			_definition_problem="the definition cannot be read"
			return 1
		fi
	elif ! _definition_binary=$(systemd_definition_binary "$_definition_file"); then
		_definition_problem="the definition cannot be read"
		return 1
	fi
	case $_definition_binary in
		/*) ;;
		*)
			_definition_problem="the definition names a relative path"
			return 1
			;;
	esac
	_definition_directory=$(dirname "$_definition_binary")
	if [ ! -d "$_definition_directory" ]; then
		_definition_problem="the directory $_definition_directory does not exist"
		return 1
	fi
	if [ "$system" -eq 0 ]; then
		if [ ! -w "$_definition_directory" ]; then
			_definition_problem="the directory $_definition_directory is not writable by this account"
			return 1
		fi
		# A definition can run another installation's binary, such as the
		# system installation's, in a directory this account can write. Copying
		# over it would let an uninstall of this account remove that file.
		if [ -e "$_definition_binary" ]; then
			if ! _definition_binary_uid=$(stat -L -c '%u' "$_definition_binary" 2>/dev/null); then
				if ! _definition_binary_uid=$(stat -L -f '%u' "$_definition_binary" 2>/dev/null); then
					_definition_problem="cannot read the owner of $_definition_binary"
					return 1
				fi
			fi
			if [ "$_definition_binary_uid" != "$_current_uid" ]; then
				_definition_problem="the binary $_definition_binary is owned by another account"
				return 1
			fi
		fi
	fi
	return 0
}

# same_directory returns 0 when its two arguments name the same directory after
# symbolic links are resolved. A definition holds the resolved path
# (os.Executable reads /proc/self/exe on Linux), while HOME, --prefix and PATH
# may keep a symbolic-link spelling, so the checks below compare locations
# rather than strings. A relative argument is left to the string comparison,
# and an argument that cannot be resolved is not the same.
same_directory() {
	case $1 in /*) ;; *) return 1 ;; esac
	case $2 in /*) ;; *) return 1 ;; esac
	if ! _same_left=$(CDPATH='' cd -P "$1" 2>/dev/null && pwd); then
		return 1
	fi
	if ! _same_right=$(CDPATH='' cd -P "$2" 2>/dev/null && pwd); then
		return 1
	fi
	[ "$_same_left" = "$_same_right" ]
}

# ensure_program_link creates the relative symbolic link $2 -> peers in $1, the
# way EnsureLinks in the program does: a name that is absent is created, a
# symbolic link whose target text is already "peers" is left alone, and any
# other symbolic link is replaced by removing it by name first, so a link that
# points at a directory is replaced rather than followed. The pre-install check
# refused everything that is not a symbolic link. ln -sf is never used here
# because it follows a link to a directory.
ensure_program_link() {
	_ensure_program_dir=$1
	_ensure_program_name=$2
	_ensure_program_link=$_ensure_program_dir/$_ensure_program_name
	if [ -L "$_ensure_program_link" ]; then
		if [ "$(readlink "$_ensure_program_link")" = peers ]; then
			return 0
		fi
		if ! rm -f "$_ensure_program_link"; then
			fail "cannot replace the $_ensure_program_name link at $_ensure_program_link"
		fi
	fi
	if ! ln -s peers "$_ensure_program_link"; then
		fail "cannot create the $_ensure_program_name link at $_ensure_program_link"
	fi
}

# Without --prefix, an installed service of the level being installed decides
# the directory: the binary goes where that service runs it, so a reinstall or
# upgrade keeps the directory an earlier --prefix chose and the reinstalled
# service and the MCP registration name the same binary. A definition the
# script cannot use is reported and the default directory applies.
if [ "$prefix_set" -eq 0 ]; then
	_definition_path=
	if _definition_path=$(service_definition_path); then
		if [ -f "$_definition_path" ]; then
			if service_binary_directory "$_definition_path"; then
				prefix=$_definition_directory
			else
				printf 'install.sh: warning: cannot use the service definition %s: %s; installing into the default directory.\n' \
					"$_definition_path" "$_definition_problem" >&2
			fi
		fi
	fi
fi

if [ "$system" -eq 1 ]; then
	if [ -z "$prefix" ]; then
		prefix=/usr/local/bin
	fi
	case $prefix in
		/*) ;;
		*) fail "a --prefix for the system installation must be an absolute path" ;;
	esac
else
	if [ -z "$prefix" ]; then
		if [ -z "${HOME:-}" ]; then
			fail "HOME is not set; pass --prefix with the directory to install into"
		fi
		prefix=$HOME/.local/bin
	fi
	if ! mkdir -p "$prefix"; then
		fail "cannot create the install directory $prefix"
	fi
fi

if [ "$system" -eq 1 ]; then
	if [ ! -d "$prefix" ]; then
		# mkdir -m sets only the final directory, so a umask of 022 makes the
		# parents that -p creates 0755 as well, whatever the caller's umask.
		if ! (umask 022 && mkdir -p "$prefix"); then
			fail "cannot create the system install directory $prefix"
		fi
	fi
	if ! prefix=$(CDPATH='' cd -P "$prefix" && pwd); then
		fail "cannot resolve the install directory $prefix"
	fi
fi

# The install leaves peers-broker and peers-relay beside the binary as symbolic
# links. A name that holds a regular file or a directory belongs to someone
# else; refuse it now, before the binary, the other link or the service changes
# anything.
for _link_name in peers-broker peers-relay; do
	_link_path=$prefix/$_link_name
	if { [ -e "$_link_path" ] || [ -L "$_link_path" ]; } && [ ! -L "$_link_path" ]; then
		fail "cannot create the $_link_name link: $_link_path exists and is not a symbolic link"
	fi
done

# The macOS release binaries are not signed or notarized. A browser download
# carries the quarantine attribute, and macOS blocks the binary until it is
# removed. The attribute is absent after a command-line download, and xattr
# then fails; that is not an error here.
if [ "$_os" = "Darwin" ]; then
	xattr -d com.apple.quarantine "$archive_binary" 2>/dev/null || true
fi

# Record the version of a binary already at the target path, so the summary can
# report an upgrade. Only the peers binary answers with the expected
# prefix; anything else is replaced without claiming an upgrade.
_previous_version=
if [ -f "$prefix/peers" ]; then
	if _previous_output=$("$prefix/peers" --version 2>/dev/null); then
		case $_previous_output in
			"peers "*) _previous_version=${_previous_output#peers } ;;
		esac
	fi
fi

# 1. Install the binary. A definition can name the archive's own binary; the
# copy would then replace the file with itself, which install refuses, so leave
# the binary in place when the target directory is the archive's.
_install_target=$prefix/peers
if [ -e "$_install_target" ] && same_directory "$prefix" "$script_dir"; then
	:
elif [ "$system" -eq 1 ]; then
	if ! install -o root -g 0 -m 0755 "$archive_binary" "$_install_target"; then
		fail "cannot install the binary to $prefix"
	fi
else
	if ! install -m 0755 "$archive_binary" "$_install_target"; then
		fail "cannot install the binary to $prefix"
	fi
fi

# 2. Check that the installed binary actually runs and identifies itself. A
# failure here usually means the archive was built for another platform.
if ! _version_output=$("$prefix/peers" --version 2>&1); then
	fail "cannot run $prefix/peers --version: the binary may have been built for another platform"
fi
case $_version_output in
	"peers "*) ;;
	*) fail "unexpected output from $prefix/peers --version: $_version_output" ;;
esac

# Report the version that was replaced before the service prints its summary;
# the service does not know what was installed before. The new version comes
# from the binary just installed, and the comparison decides whether this run
# upgraded, reinstalled or downgraded; a version whose order cannot be
# established is reported as a replacement.
_installed_version=${_version_output#peers }
if [ -n "$_previous_version" ]; then
	case $(compare_versions "$_installed_version" "$_previous_version") in
		older) printf 'Downgraded from %s.\n' "$_previous_version" ;;
		same) printf 'Reinstalled peers %s.\n' "$_installed_version" ;;
		newer) printf 'Upgraded from %s.\n' "$_previous_version" ;;
		*) printf 'Replaced peers %s.\n' "$_previous_version" ;;
	esac
fi

# The peers-broker and peers-relay links are created before the service step
# writes a definition that names the broker link. The version check above must
# pass first, so a binary that cannot run leaves no new links behind.
for _link_name in peers-broker peers-relay; do
	ensure_program_link "$prefix" "$_link_name"
done

# 3. Install the service. peers-broker install is repeatable: an existing service is
# restarted with the new binary, so the script does not check first. Exit status
# 3 means the service is installed and running, but the Broker runs degraded;
# peers-broker install has already printed the summary and the reason, so the script
# finishes the remaining steps and exits with 3 at the end.
_service_status=0
_service_degraded=0
_service_level="user"
if [ -n "$_no_service_reason" ]; then
	printf 'install.sh: no Broker service was registered: %s.\n' "$_no_service_reason"
fi
if [ "$install_service" -eq 1 ]; then
	if [ "$system" -eq 1 ]; then
		_service_level="system"
		if [ "$admin_group_set" -eq 1 ]; then
			"$prefix/peers-broker" install --admin-group "$admin_group" || _service_status=$?
		else
			"$prefix/peers-broker" install || _service_status=$?
		fi
	else
		"$prefix/peers-broker" install || _service_status=$?
	fi
	case $_service_status in
		0) ;;
		3) _service_degraded=1 ;;
		*) fail "cannot install the $_service_level service" ;;
	esac
fi

# 4. Install the shell completions, and for the system installation the man pages. The
# completion scripts come from the installed binary, so they always match it.
# This runs after the service so that a completion or man page that cannot be
# written does not fail an otherwise complete installation: each failure is a
# warning and the script keeps its exit status. A user install skips the
# zsh completion, because a user file only becomes active after the
# account adds it to fpath; the caller is told how. The fish completion is
# installed only when fish itself is installed. New files and directories are
# group- and world-readable regardless of root's umask. DESTDIR prefixes the
# system share directory, for staged installs and tests; production
# leaves it unset.
umask 022

# An installation that registers no service writes the configuration file
# itself; peers-broker install writes it otherwise. The command prints the path and
# whether it generated or kept the file, and the summary repeats that line.
_config_line=
if [ "$install_service" -eq 0 ]; then
	if ! _config_line=$("$prefix/peers" internal write-config); then
		fail "cannot write the configuration file"
	fi
fi

_share=${DESTDIR:-}/usr/local/share
_completion_bash_dir=
_completion_fish_dir=
if [ "$system" -eq 1 ]; then
	_completion_bash_dir=$_share/bash-completion/completions
	_completion_zsh_dir=$_share/zsh/site-functions
	_completion_fish_dir=$_share/fish/vendor_completions.d
elif [ -n "${HOME:-}" ]; then
	_completion_bash_dir=$HOME/.local/share/bash-completion/completions
	_completion_fish_dir=$HOME/.config/fish/completions
else
	printf 'install.sh: warning: HOME is not set; the shell completions were not installed\n' >&2
fi

# The owner of a directory the system installation writes into decides which
# account writes: the account that ran sudo when it owns the directory, root
# otherwise. Homebrew on Intel macOS owns the directories under
# /usr/local/share as the account that installed it, and having that account
# write there keeps root from creating files in a directory another process can
# redirect.
if [ "$system" -eq 1 ]; then
	_sudo_uid=
	if [ -n "${SUDO_USER:-}" ] && [ "$SUDO_USER" != "root" ]; then
		_sudo_uid=$(id -u "$SUDO_USER" 2>/dev/null) || _sudo_uid=
	fi
fi

# as_sudo_user runs a command as the account that ran sudo.
as_sudo_user() {
	sudo -u "$SUDO_USER" "$@"
}

# check_install_dir checks one directory the system installation writes into.
# It returns 0 when the directory exists and is not a symlink; otherwise it
# returns 1 and sets _dir_reason, which the caller turns into a warning. On
# success it sets _dir_needs_user to 1 when the account that ran sudo owns the
# directory, so the caller must write into it as that account. It reads the
# owner with the GNU stat form, falling back to the BSD form when GNU rejects
# it. The owner and the permission bits never cause a skip; only an unreadable
# owner does.
check_install_dir() {
	_check_dir=$1
	if [ -L "$_check_dir" ]; then
		_dir_reason="$_check_dir is a symbolic link"
		return 1
	fi
	if [ -e "$_check_dir" ] && [ ! -d "$_check_dir" ]; then
		_dir_reason="$_check_dir is not a directory"
		return 1
	fi
	if ! _dir_uid=$(stat -L -c '%u' "$_check_dir" 2>/dev/null); then
		if ! _dir_uid=$(stat -L -f '%u' "$_check_dir" 2>/dev/null); then
			_dir_reason="cannot read the owner of $_check_dir"
			return 1
		fi
	fi
	# A directory owned by the account that ran sudo can have an entry swapped
	# by another process of that account between this check and a later write.
	# Record the decision here, from the owner this check already read, so the
	# caller never has to stat the directory a second time; a second stat would
	# follow a link the account put in place after this check.
	_dir_needs_user=0
	if [ -n "${_sudo_uid:-}" ] && [ "$_dir_uid" = "$_sudo_uid" ]; then
		_dir_needs_user=1
	fi
	return 0
}

# ensure_install_dir checks every path component from ${DESTDIR:-}/usr/local
# down to $1 and creates the missing ones only after the component above them
# has passed. A symlink anywhere in the path is refused before anything is
# created through it. On success it sets _ensure_write_as_user to 1 when any
# component is owned by the account that ran sudo; the caller must then perform
# every later write into $1 (the temporary file, its content, its mode and the
# rename) as that account. Root writes directly when no component belongs to
# that account.
#
# A directory created below one owned by the account that ran sudo is created
# by that account with sudo -u; the decision comes from the accumulated walk,
# never from a second stat. That account can replace any component below the one
# it owns, so a root-owned immediate parent does not make root's mkdir safe.
ensure_install_dir() {
	_ensure_write_as_user=0
	_ensure_install_dir_walk "$1"
}

_ensure_install_dir_walk() {
	_ensure_stop=${DESTDIR:-}/usr/local
	if [ "$1" = "$_ensure_stop" ] || [ "$1" = "/" ]; then
		if [ ! -e "$1" ]; then
			# In production /usr/local exists; a staged installation under
			# DESTDIR may not have it yet.
			if [ "$1" = "/" ] || ! mkdir -p "$1"; then
				_dir_reason="$1 does not exist"
				return 1
			fi
		fi
		check_install_dir "$1" || return 1
		if [ "$_dir_needs_user" -eq 1 ]; then
			_ensure_write_as_user=1
		fi
		return 0
	fi
	_ensure_install_dir_walk "$(dirname "$1")" || return 1
	if [ -L "$1" ] || [ -e "$1" ]; then
		check_install_dir "$1" || return 1
		if [ "$_dir_needs_user" -eq 1 ]; then
			_ensure_write_as_user=1
		fi
		return 0
	fi
	# _ensure_write_as_user covers every component above this one. When any of
	# them belongs to the account that ran sudo, that account could swap a
	# lower component for a link after its check, so the account creates the
	# directory; root's mkdir would follow such a link.
	if [ "$_ensure_write_as_user" -eq 1 ]; then
		as_sudo_user mkdir -m 0755 "$1" || {
			_dir_reason="cannot create $1"
			return 1
		}
	elif ! mkdir -m 0755 "$1"; then
		_dir_reason="cannot create $1"
		return 1
	fi
	check_install_dir "$1" || return 1
	if [ "$_dir_needs_user" -eq 1 ]; then
		_ensure_write_as_user=1
	fi
	return 0
}

# install_completion writes one completion script, generated by the program
# named in $1, through a temporary file in the same directory. The rename
# replaces a symlink at the target instead of following it, so a link cannot
# redirect the write. A failed run removes the temporary file and leaves the
# target unchanged. It returns 0 on success, 1 when the file cannot be written,
# and 2 when a directory, not a symlink, sits at the target, which would swallow
# the rename; _completion_reason explains the skip in the last case.
#
# A directory the caller must write as the account that ran sudo ($5 is 1) is
# written by that account through sudo -u: it creates the temporary file, copies
# the generated content into it, sets the mode and renames it into place. The
# content is generated once into a root-owned temporary file under /tmp, whose
# sticky bit keeps the account from replacing it, and root never creates, writes
# or renames a file in the account's directory. $5 is decided once by
# ensure_install_dir from the owners it already read; this function never stats
# the directory again, because a second stat would follow a link the account
# swapped in after the check. Otherwise root writes there directly.
install_completion() {
	_write_program=$1
	_write_shell=$2
	_write_dir=$3
	_write_name=$4
	_write_as_user=$5
	_write_target=$_write_dir/$_write_name
	_completion_reason=
	if [ -d "$_write_target" ] && [ ! -L "$_write_target" ]; then
		_completion_reason="$_write_target is a directory"
		return 2
	fi
	if [ "$_write_as_user" -eq 1 ]; then
		# /tmp is sticky, so the account cannot replace this root-owned file
		# after mktemp creates it.
		_write_stage=$(mktemp /tmp/peers-completion-XXXXXX) || return 1
		if ! "$prefix/$_write_program" completion "$_write_shell" > "$_write_stage"; then
			remove_stage
			return 1
		fi
		if ! chmod 0644 "$_write_stage"; then
			remove_stage
			return 1
		fi
		_write_tmp=$(as_sudo_user mktemp "$_write_dir/.peers-XXXXXX") || {
			remove_stage
			return 1
		}
		if ! as_sudo_user cp "$_write_stage" "$_write_tmp"; then
			remove_stage
			as_sudo_user rm -f "$_write_tmp"
			return 1
		fi
		remove_stage
		if ! as_sudo_user chmod 0644 "$_write_tmp"; then
			as_sudo_user rm -f "$_write_tmp"
			return 1
		fi
		# mv follows a symlink that points at a directory and moves the file
		# inside it. Remove such a link first so the rename replaces the link
		# itself; rm removes the link, never what it points at.
		if [ -L "$_write_target" ] && [ -d "$_write_target" ]; then
			if ! as_sudo_user rm -f "$_write_target"; then
				as_sudo_user rm -f "$_write_tmp"
				return 1
			fi
		fi
		if ! as_sudo_user mv -f "$_write_tmp" "$_write_target"; then
			as_sudo_user rm -f "$_write_tmp"
			return 1
		fi
		return 0
	fi
	_write_tmp=$(mktemp "$_write_dir/.peers-XXXXXX") || return 1
	if ! "$prefix/$_write_program" completion "$_write_shell" > "$_write_tmp"; then
		rm -f "$_write_tmp"
		return 1
	fi
	if ! chmod 0644 "$_write_tmp"; then
		rm -f "$_write_tmp"
		return 1
	fi
	# mv follows a symlink that points at a directory and moves the file
	# inside it. Remove such a link first so the rename replaces the link
	# itself; rm removes the link, never what it points at.
	if [ -L "$_write_target" ] && [ -d "$_write_target" ]; then
		if ! rm -f "$_write_target"; then
			rm -f "$_write_tmp"
			return 1
		fi
	fi
	if ! mv -f "$_write_tmp" "$_write_target"; then
		rm -f "$_write_tmp"
		return 1
	fi
	return 0
}

# warn_completion_skipped reports a completion the installation left alone,
# naming the program, the reason and the command that installs it by hand.
warn_completion_skipped() {
	_warn_program=$1
	_warn_shell=$2
	_warn_target=$3
	_warn_reason=$4
	printf 'install.sh: warning: skipped the %s completion for %s: %s; install it with: %s completion %s > %s\n' \
		"$_warn_shell" "$_warn_program" "$_warn_reason" "$prefix/$_warn_program" "$_warn_shell" "$_warn_target" >&2
}

# place_completion installs one completion for the program named in $1. $5 is 1
# for a system installation, which checks and creates the directory tree first,
# and 0 for a user installation, which does not. For a system installation the
# write identity is the one ensure_install_dir decided while it walked the
# path; it is passed to install_completion unchanged. Every failure is a
# warning that names the program: the service is already installed, the other
# programs' completions are written, and the script keeps its exit status.
place_completion() {
	_place_program=$1
	_place_shell=$2
	_place_dir=$3
	_place_name=$4
	_place_check=$5
	_place_target=$_place_dir/$_place_name
	_place_as_user=0
	if [ "$_place_check" -eq 1 ]; then
		if ! ensure_install_dir "$_place_dir"; then
			warn_completion_skipped "$_place_program" "$_place_shell" "$_place_target" "$_dir_reason"
			return 0
		fi
		_place_as_user=$_ensure_write_as_user
	elif ! mkdir -p "$_place_dir"; then
		printf 'install.sh: warning: could not write the %s completion for %s to %s\n' "$_place_shell" "$_place_program" "$_place_target" >&2
		return 0
	fi
	_place_rc=0
	install_completion "$_place_program" "$_place_shell" "$_place_dir" "$_place_name" "$_place_as_user" || _place_rc=$?
	case $_place_rc in
		0) ;;
		2) warn_completion_skipped "$_place_program" "$_place_shell" "$_place_target" "$_completion_reason" ;;
		*) printf 'install.sh: warning: could not write the %s completion for %s to %s\n' "$_place_shell" "$_place_program" "$_place_target" >&2 ;;
	esac
	return 0
}

# Each program generates its own completion, so a command name completes as
# that program ships it. The file names are the contract with uninstall: the
# program name, with .fish for fish and a leading _ for zsh.
if [ -n "$_completion_bash_dir" ]; then
	for _program in peers peers-broker peers-relay; do
		place_completion "$_program" bash "$_completion_bash_dir" "$_program" "$system"
	done
fi
if [ -n "$_completion_fish_dir" ] && command -v fish >/dev/null 2>&1; then
	for _program in peers peers-broker peers-relay; do
		place_completion "$_program" fish "$_completion_fish_dir" "$_program.fish" "$system"
	done
fi

if [ "$system" -eq 1 ]; then
	for _program in peers peers-broker peers-relay; do
		place_completion "$_program" zsh "$_completion_zsh_dir" "_$_program" 1
	done
	# The client's man pages are in section 1 and the two service programs'
	# pages in section 8, so each section has its own directory.
	for _man_section in 1 8; do
		_man_dir=$_share/man/man$_man_section
		if ! ensure_install_dir "$_man_dir"; then
			# One warning for the man pages of this section, and only when the
			# archive carries some.
			for _page in "$script_dir"/man/*."$_man_section"; do
				[ -e "$_page" ] || continue
				printf 'install.sh: warning: skipped the man pages: %s; copy them from the man/ directory of the release archive into %s\n' \
					"$_dir_reason" "$_man_dir" >&2
				break
			done
			continue
		fi
		# The write identity comes from the walk above; it is never a second
		# stat of the destination, which a swapped ancestor could redirect to a
		# root-owned directory.
		_man_as_user=$_ensure_write_as_user
		_failed_pages=
		for _page in "$script_dir"/man/*."$_man_section"; do
			[ -e "$_page" ] || continue
			_page_target=$_man_dir/${_page##*/}
			_page_ok=1
			# A directory at the page's place swallows the write whatever
			# install(1) reports, so count it as not written without calling
			# install.
			if [ -d "$_page_target" ] && [ ! -L "$_page_target" ]; then
				_page_ok=0
			else
				# Remove a symbolic link at the page's place as the account that
				# writes the page. install(1) follows a link, a dangling one
				# included, and would create the file wherever it points; rm
				# removes the link, never what it points at.
				if [ -L "$_page_target" ]; then
					if [ "$_man_as_user" -eq 1 ]; then
						as_sudo_user rm -f "$_page_target" || _page_ok=0
					else
						rm -f "$_page_target" || _page_ok=0
					fi
				fi
				if [ "$_page_ok" -eq 1 ]; then
					if [ "$_man_as_user" -eq 1 ]; then
						# The account that owns the directory writes the page
						# itself, so root never creates a file there that a
						# swapped link could redirect.
						as_sudo_user install -m 0644 "$_page" "$_man_dir/" || _page_ok=0
					else
						install -o root -g 0 -m 0644 "$_page" "$_man_dir/" || _page_ok=0
					fi
				fi
			fi
			if [ "$_page_ok" -eq 0 ]; then
				_failed_pages="${_failed_pages:+$_failed_pages, }${_page##*/}"
			fi
		done
		if [ -n "$_failed_pages" ]; then
			printf 'install.sh: warning: could not write the man pages %s into %s; copy them from the man/ directory of the release archive\n' \
				"$_failed_pages" "$_man_dir" >&2
		fi
	done
else
	printf 'install.sh: the zsh completion was not installed; enable it with:\n'
	for _program in peers peers-broker peers-relay; do
		printf '  %s completion zsh > ~/.zfunc/_%s\n' "$prefix/$_program" "$_program"
	done
	printf '  (create ~/.zfunc and add it to fpath)\n'
fi

# 5. The system service creates the admin group. Put the account that ran
# sudo into it, so that account can manage the Broker without sudo after
# logging in again. The answer comes from the controlling terminal, never from
# stdin: when the script is piped into sh, stdin is the script itself. A
# missing terminal, an empty answer and any answer other than y or yes all
# leave the group alone and print the command that would join it. The account
# is added at most once.
_admin_group_user=
if [ "$system" -eq 1 ] && [ "$install_service" -eq 1 ] && [ "$no_admin_group" -eq 0 ]; then
	_sudo_user=${SUDO_USER:-}
	if [ -n "$_sudo_user" ] && [ "$_sudo_user" != "root" ]; then
		if ! _user_groups=$(id -Gn "$_sudo_user" 2>/dev/null); then
			fail "cannot list the groups of $_sudo_user"
		fi
		case " $_user_groups " in
			*" $admin_group "*) _in_admin_group=1 ;;
			*) _in_admin_group=0 ;;
		esac
		if [ "$_in_admin_group" -eq 0 ]; then
			_join=0
			if [ "$join_admin_group" -eq 1 ]; then
				_join=1
			# true, not the special builtin ":", so a missing terminal fails
			# this test instead of exiting the whole shell.
			elif true 2>/dev/null </dev/tty; then
				if printf 'Add %s to the %s group so %s can manage the Broker without sudo? [y/N] ' \
					"$_sudo_user" "$admin_group" "$_sudo_user" 2>/dev/null >/dev/tty; then
					if _answer=$( { read -r _reply && printf '%s' "$_reply"; } 2>/dev/null </dev/tty ); then
						case $_answer in
							[yY]|[yY][eE][sS]) _join=1 ;;
						esac
					fi
					printf '\n' 2>/dev/null >/dev/tty || true
				fi
			fi
			if [ "$_join" -eq 1 ]; then
				if [ "$_os" = "Darwin" ]; then
					if ! dseditgroup -o edit -a "$_sudo_user" -t user "$admin_group"; then
						fail "cannot add $_sudo_user to the $admin_group group"
					fi
				else
					if ! usermod -aG "$admin_group" "$_sudo_user"; then
						fail "cannot add $_sudo_user to the $admin_group group"
					fi
				fi
				_admin_group_user=$_sudo_user
			elif [ "$_os" = "Darwin" ]; then
				printf 'install.sh: to add %s to the %s group, run: sudo dseditgroup -o edit -a %s -t user %s\n' \
					"$_sudo_user" "$admin_group" "$_sudo_user" "$admin_group"
			else
				printf 'install.sh: to add %s to the %s group, run: sudo usermod -aG %s %s\n' \
					"$_sudo_user" "$admin_group" "$admin_group" "$_sudo_user"
			fi
		fi
	fi
fi

# 6. Register the MCP server with Claude Code. A system install registers
# it for the account that ran sudo; running the script directly as root leaves
# no account to register for, so it prints the command instead.
_mcp_state="skipped (--no-mcp)"
if [ "$install_mcp" -eq 1 ]; then
	_target_user=
	_find_claude=0
	if [ "$system" -eq 1 ]; then
		_target_user=${SUDO_USER:-}
		if [ -z "$_target_user" ] || [ "$_target_user" = "root" ]; then
			_mcp_state="skipped (no account to register for)"
			printf 'install.sh: register the MCP server for your account manually:\n'
			printf '  claude mcp add --scope user peer -- %s mcp --agent-type claude-code\n' "$prefix/peers"
		else
			_find_claude=1
		fi
	else
		if ! _target_user=$(id -un); then
			fail "cannot determine the current user"
		fi
		_find_claude=1
	fi

	if [ "$_find_claude" -eq 1 ]; then
		if [ "$system" -eq 1 ]; then
			# Resolve claude through the target account's own login shell. The
			# account may configure PATH in a zsh or bash profile that a plain
			# sh does not read. getent answers on Linux and dscl on macOS; when
			# neither knows the account, fall back to sh.
			_target_shell=
			if command -v getent >/dev/null 2>&1; then
				_target_shell=$(getent passwd "$_target_user" 2>/dev/null | cut -d: -f7)
			elif command -v dscl >/dev/null 2>&1; then
				_target_shell=$(dscl . -read "/Users/$_target_user" UserShell 2>/dev/null | sed -n 's/^UserShell: //p')
			fi
			[ -n "$_target_shell" ] || _target_shell=/bin/sh
			_claude_path=$(sudo -u "$_target_user" -H "$_target_shell" -lc 'command -v claude' 2>/dev/null) || _claude_path=
		else
			_claude_path=$(command -v claude 2>/dev/null) || _claude_path=
		fi

		if [ -z "$_claude_path" ]; then
			_mcp_state="skipped (claude not found)"
			printf 'install.sh: claude was not found; register the MCP server manually:\n'
			printf '  claude mcp add --scope user peer -- %s mcp --agent-type claude-code\n' "$prefix/peers"
		else
			if [ "$system" -eq 1 ]; then
				# The login shell resolved claude to an absolute path, so run
				# that path directly as the target account.
				_get_output=$(sudo -u "$_target_user" -H "$_claude_path" mcp get peer 2>&1) && _get_status=0 || _get_status=$?
			else
				_get_output=$("$_claude_path" mcp get peer 2>&1) && _get_status=0 || _get_status=$?
			fi

			if [ "$_get_status" -eq 0 ]; then
				_existing=$(printf '%s\n' "$_get_output" | sed -n 's/^[[:space:]]*Command:[[:space:]]*//p' | head -n 1)
				if [ -n "$_existing" ] && [ "$_existing" != "$prefix/peers" ] \
					&& { [ "${_existing##*/}" != peers ] || ! same_directory "$(dirname "$_existing")" "$prefix"; }; then
					_mcp_state="already registered with a different command; left unchanged"
					printf 'install.sh: the peer MCP server is already registered with %s; leaving it unchanged.\n' "$_existing"
					printf 'install.sh: to point it at this install, run "claude mcp remove -s user peer", then rerun this script.\n'
				else
					_mcp_state="already registered"
					printf 'install.sh: the peer MCP server is already registered; leaving it unchanged.\n'
				fi
			else
				if [ "$system" -eq 1 ]; then
					if ! sudo -u "$_target_user" -H "$_claude_path" mcp add --scope user peer -- "$prefix/peers" mcp --agent-type claude-code; then
						fail "cannot register the MCP server for $_target_user"
					fi
				else
					if ! "$_claude_path" mcp add --scope user peer -- "$prefix/peers" mcp --agent-type claude-code; then
						fail "cannot register the MCP server"
					fi
				fi
				_mcp_state="registered"
			fi
		fi
	fi
fi

# Register the MCP server with Codex CLI. It follows the Claude Code block
# above: a system install registers it for the account that ran sudo, a run
# directly as root has no account to register for, and an existing registration
# is left unchanged. The account is decided exactly as it is for Claude Code, so
# both programs register for the same account or skip it for the same reason.
# The registration names the installed binary and runs it with
# "mcp --agent-type codex".
_codex_mcp_state="skipped (--no-mcp)"
if [ "$install_mcp" -eq 1 ]; then
	_find_codex=0
	if [ "$system" -eq 1 ]; then
		if [ -z "$_target_user" ] || [ "$_target_user" = "root" ]; then
			_codex_mcp_state="skipped (no account to register for)"
			printf 'install.sh: register the peer MCP server with Codex CLI for your account manually:\n'
			printf '  codex mcp add peer -- %s mcp --agent-type codex\n' "$prefix/peers"
		else
			_find_codex=1
		fi
	else
		_find_codex=1
	fi

	if [ "$_find_codex" -eq 1 ]; then
		if [ "$system" -eq 1 ]; then
			# Resolve codex through the target account's own login shell, as for
			# claude: the account may configure PATH in a profile a plain sh does
			# not read.
			_codex_shell=
			if command -v getent >/dev/null 2>&1; then
				_codex_shell=$(getent passwd "$_target_user" 2>/dev/null | cut -d: -f7)
			elif command -v dscl >/dev/null 2>&1; then
				_codex_shell=$(dscl . -read "/Users/$_target_user" UserShell 2>/dev/null | sed -n 's/^UserShell: //p')
			fi
			[ -n "$_codex_shell" ] || _codex_shell=/bin/sh
			_codex_path=$(sudo -u "$_target_user" -H "$_codex_shell" -lc 'command -v codex' 2>/dev/null) || _codex_path=
		else
			_codex_path=$(command -v codex 2>/dev/null) || _codex_path=
		fi

		if [ -z "$_codex_path" ]; then
			_codex_mcp_state="skipped (codex not found)"
			printf 'install.sh: codex was not found; register the MCP server later with: codex mcp add peer -- %s mcp --agent-type codex\n' "$prefix/peers"
		else
			if [ "$system" -eq 1 ]; then
				_get_output=$(sudo -u "$_target_user" -H "$_codex_path" mcp get peer 2>&1) && _get_status=0 || _get_status=$?
			else
				_get_output=$("$_codex_path" mcp get peer 2>&1) && _get_status=0 || _get_status=$?
			fi

			if [ "$_get_status" -eq 0 ]; then
				_existing=$(printf '%s\n' "$_get_output" | sed -n 's/^[[:space:]]*command:[[:space:]]*//p' | head -n 1)
				if [ -n "$_existing" ] && [ "$_existing" != "$prefix/peers" ] \
					&& { [ "${_existing##*/}" != peers ] || ! same_directory "$(dirname "$_existing")" "$prefix"; }; then
					_codex_mcp_state="already registered with a different command; left unchanged"
					printf 'install.sh: the peer MCP server is already registered with Codex CLI as %s; leaving it unchanged.\n' "$_existing"
				else
					_codex_mcp_state="already registered"
					printf 'install.sh: the peer MCP server is already registered with Codex CLI; leaving it unchanged.\n'
				fi
			else
				if [ "$system" -eq 1 ]; then
					if ! sudo -u "$_target_user" -H "$_codex_path" mcp add peer -- "$prefix/peers" mcp --agent-type codex; then
						fail "cannot register the MCP server with Codex CLI for $_target_user"
					fi
				elif [ -n "${CODEX_HOME:-}" ]; then
					# A Codex session does not pass its CODEX_HOME to the MCP server
					# it starts, so a user installation whose environment sets it
					# records it in the registration.
					if ! "$_codex_path" mcp add peer --env "CODEX_HOME=$CODEX_HOME" -- "$prefix/peers" mcp --agent-type codex; then
						fail "cannot register the MCP server with Codex CLI"
					fi
				else
					if ! "$_codex_path" mcp add peer -- "$prefix/peers" mcp --agent-type codex; then
						fail "cannot register the MCP server with Codex CLI"
					fi
				fi
				_codex_mcp_state="registered"
				printf 'install.sh: registered the peer MCP server with Codex CLI.\n'
			fi
		fi
	fi
fi

# 6b. Register the MCP server with opencode. Its global configuration is read
# without starting the background service: a peer server already in it is left
# unchanged, and a configuration the script cannot read, or that carries
# comments, gets the command printed instead.
_opencode_state="skipped (--no-mcp)"
if [ "$install_mcp" -eq 1 ]; then
	_opencode_manual="opencode mcp add --global peer -- $prefix/peers mcp --agent-type opencode"
	_opencode_user=
	if [ "$system" -eq 1 ]; then
		_opencode_user=${SUDO_USER:-}
		if [ -z "$_opencode_user" ] || [ "$_opencode_user" = "root" ]; then
			_opencode_state="skipped (no account to register for)"
			printf 'install.sh: register the opencode MCP server for your account manually:\n'
			printf '  %s\n' "$_opencode_manual"
		fi
	else
		if ! _opencode_user=$(id -un); then
			fail "cannot determine the current user"
		fi
	fi

	if [ -n "$_opencode_user" ]; then
		_opencode_shell=${_target_shell:-/bin/sh}
		if [ "$system" -eq 1 ]; then
			_opencode_path=$(sudo -u "$_opencode_user" -H "$_opencode_shell" -lc 'command -v opencode' 2>/dev/null) || _opencode_path=
		else
			_opencode_path=$(command -v opencode 2>/dev/null) || _opencode_path=
		fi

		if [ -z "$_opencode_path" ]; then
			_opencode_state="skipped (opencode not found)"
			printf 'install.sh: opencode was not found; register the MCP server manually:\n'
			printf '  %s\n' "$_opencode_manual"
		else
			# shellcheck disable=SC2016 # The snippet expands in the target account's shell, not here.
			_opencode_locate='_dir=${XDG_CONFIG_HOME:-$HOME/.config}/opencode
if [ -f "$_dir/opencode.jsonc" ]; then printf "%s\n" "$_dir/opencode.jsonc"
elif [ -f "$_dir/opencode.json" ]; then printf "%s\n" "$_dir/opencode.json"
fi'
			if [ "$system" -eq 1 ]; then
				_opencode_file=$(sudo -u "$_opencode_user" -H "$_opencode_shell" -lc "$_opencode_locate") || _opencode_file=
			else
				_opencode_file=$(sh -c "$_opencode_locate") || _opencode_file=
			fi

			_opencode_add=0
			if [ -z "$_opencode_file" ]; then
				_opencode_add=1
			else
				if [ "$system" -eq 1 ]; then
					_opencode_content=$(sudo -u "$_opencode_user" -H "$_opencode_shell" -lc 'cat -- "$1"' sh "$_opencode_file" 2>/dev/null) && _opencode_read=0 || _opencode_read=1
				else
					_opencode_content=$(cat -- "$_opencode_file" 2>/dev/null) && _opencode_read=0 || _opencode_read=1
				fi
				if [ "$_opencode_read" -ne 0 ]; then
					_opencode_state="left unchanged (configuration could not be read)"
					printf 'install.sh: the opencode configuration %s could not be read; register the MCP server manually:\n' "$_opencode_file"
					printf '  %s\n' "$_opencode_manual"
				else
					_opencode_scan=$(printf '%s' "$_opencode_content" | opencode_scan)
					case $_opencode_scan in
					missing)
						_opencode_add=1
						;;
					present*)
						_opencode_type=$(printf '%s\n' "$_opencode_scan" | cut -f2)
						_opencode_command=$(printf '%s\n' "$_opencode_scan" | cut -f3- | tr '\t' ' ')
						if [ "$_opencode_type" = local ] && [ "$_opencode_command" = "$prefix/peers mcp --agent-type opencode" ]; then
							_opencode_state="already registered"
							printf 'install.sh: the peer MCP server is already registered with opencode; leaving it unchanged.\n'
						else
							_opencode_state="already registered with a different command; left unchanged"
							printf 'install.sh: the peer MCP server is already registered with opencode as %s; leaving it unchanged.\n' "$_opencode_command"
						fi
						;;
					*)
						_opencode_state="left unchanged (comments or invalid JSON)"
						printf 'install.sh: the opencode configuration %s has comments or is not valid JSON; register the MCP server manually:\n' "$_opencode_file"
						printf '  %s\n' "$_opencode_manual"
						;;
					esac
				fi
			fi

			if [ "$_opencode_add" -eq 1 ]; then
				if [ "$system" -eq 1 ]; then
					if ! sudo -u "$_opencode_user" -H "$_opencode_path" mcp add --global peer -- "$prefix/peers" mcp --agent-type opencode; then
						fail "cannot register the opencode MCP server for $_opencode_user"
					fi
				else
					if ! "$_opencode_path" mcp add --global peer -- "$prefix/peers" mcp --agent-type opencode; then
						fail "cannot register the opencode MCP server"
					fi
				fi
				_opencode_state="registered"
			fi

			case $_opencode_state in
			registered|already\ registered*)
				printf 'New opencode sessions get peers without restarting the background service.\n'
				;;
			esac
		fi
	fi
fi

# 7. A user prefix is often outside PATH. Say so instead of leaving the
# caller with "peers: command not found" in the next terminal. A PATH entry
# spelled through a symbolic link still names the prefix's directory.
if [ "$system" -eq 0 ]; then
	_prefix_on_path=0
	case ":${PATH:-}:" in
		*":$prefix:"*) _prefix_on_path=1 ;;
	esac
	_path_rest=${PATH:-}
	while [ "$_prefix_on_path" -eq 0 ] && [ -n "$_path_rest" ]; do
		_path_entry=${_path_rest%%:*}
		case $_path_rest in
			*:*) _path_rest=${_path_rest#*:} ;;
			*) _path_rest= ;;
		esac
		if same_directory "$_path_entry" "$prefix"; then
			_prefix_on_path=1
		fi
	done
	if [ "$_prefix_on_path" -eq 0 ]; then
		printf 'install.sh: %s is not on PATH; add it to PATH to run peers by name.\n' "$prefix"
	fi
fi

# 8. Summarize what the script alone knows. peers-broker install printed the binary,
# version, configuration, logs and service commands. Without a service, the
# script reports the binary, the configuration file it wrote and the command
# that starts the Broker in the foreground.
_start_sudo=
if [ "$system" -eq 1 ] && [ -n "${SUDO_USER:-}" ] && [ "$SUDO_USER" != "root" ]; then
	_start_sudo="sudo "
fi
if [ "$install_service" -eq 0 ]; then
	printf '\npeers %s installed (no service)\n' "${_version_output#peers }"
	printf '  %-12s%s\n' 'binary:' "$prefix/peers"
	printf '  %-12s%s\n' 'config:' "$_config_line"
	printf '  %-12s%s\n' 'start:' "${_start_sudo}$prefix/peers-broker run"
fi
printf '  %-12s%s\n' 'MCP:' "$_mcp_state"
printf '  %-12s%s\n' 'Codex:' "$_codex_mcp_state"
printf '  %-12s%s\n' 'opencode:' "$_opencode_state"
if [ -n "$_admin_group_user" ]; then
	printf "\n%s was added to the %s group; log in again or run \`newgrp %s\` to manage the Broker without sudo.\n" \
		"$_admin_group_user" "$admin_group" "$admin_group"
fi
if [ "$install_service" -eq 0 ]; then
	printf '\nNo service starts the Broker; run the start command in a terminal and leave it running.\n'
fi
printf '\nRestart any Claude Code session that is already running so it loads the peer MCP server.\n'

# A degraded service is installed and running, so the installation succeeded;
# the exit status tells the caller that the Broker needs attention.
if [ "$_service_degraded" -eq 1 ]; then
	exit 3
fi
