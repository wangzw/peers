#!/usr/bin/env bash
# lib.sh is sourced by every real-session probe script and provides the tmux,
# simulated Agent, peer host container and evidence helpers.

set -euo pipefail

: "${R:?lib.sh needs R}"
: "${PROBE:?lib.sh needs PROBE}"

OUT="$R/out/$PROBE"
WORK="$R/work/$PROBE"
TMUX_SERVER=peers-rs

# Resolve the compose file from this script's location, not the caller's working
# directory, so every probe finds it from any working directory.
RS_REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
RS_COMPOSE="$RS_REPO_ROOT/test/realsession/compose.yaml"

# Compose interpolates RS_ROOT for every command, not only up, so export it once
# and the exec calls carry it too.
export RS_ROOT="$R"

RS_BROKER_PID=""
RS_BROKER_HOOKED=0
RS_BROKER_LOG=""

# RS_CONTAINER_WAIT bounds how long a probe waits for a started process, on the
# host or inside the peer host container, to create its control socket; it
# covers a cold container start and an external process start, so it is not the
# Go tests' 3-second rule.
RS_CONTAINER_WAIT=10

# RS_HOLD_CALL_WAIT bounds the ref-clear probe's background send_message under
# the hold policy; whether the call returns at once is the observation, so the
# bound only prevents waiting forever.
RS_HOLD_CALL_WAIT="${RS_HOLD_CALL_WAIT:-10}"

# rs_on_exit registers a cleanup hook, run in registration order; a non-zero
# hook makes the exit status non-zero. Probes register cleanups here rather than
# installing their own EXIT trap, which would replace the library's.
RS_EXIT_HOOKS=()
rs_on_exit() {
	RS_EXIT_HOOKS+=("$1")
}

# rs_capture_fail_panes saves every window's text to $OUT/fail-<window>.txt, so
# a failing run leaves the screens behind for the evidence.
rs_capture_fail_panes() {
	local window
	[[ -d "$OUT" ]] || return 1
	while IFS= read -r window; do
		[[ -n "$window" ]] || continue
		tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" >"$OUT/fail-$window.txt" 2>/dev/null || true
	done < <(tmux -L "$TMUX_SERVER" list-windows -F '#{window_name}' 2>/dev/null || true)
}

# rs_run_exit_hooks is the only EXIT trap; on failure it captures every window
# into $OUT before the registered cleanups run, so a cleanup that scans the
# evidence sees the captures too. A hook that returns non-zero captures at once,
# before the remaining hooks run, and makes the exit status non-zero.
rs_run_exit_hooks() {
	local status=$? hook captured=0
	if ((status != 0)); then
		if rs_capture_fail_panes; then
			captured=1
		fi
	fi
	if ((${#RS_EXIT_HOOKS[@]} > 0)); then
		for hook in "${RS_EXIT_HOOKS[@]}"; do
			if ! "$hook"; then
				status=1
				if ((captured == 0)); then
					if rs_capture_fail_panes; then
						captured=1
					fi
				fi
			fi
		done
	fi
	exit "$status"
}
trap rs_run_exit_hooks EXIT

# rs_private_dir prints a fresh directory under $R named PREFIX.XXXXXX. It sits
# outside $OUT, $R/cfg, $R/home and the working directory, and mktemp gives it
# mode 0700.
rs_private_dir() {
	local prefix="$1"
	mktemp -d "$R/$prefix.XXXXXX"
}

# rs_remove_suffixes removes the files of DIR whose names end in one of the
# given suffixes, then DIR itself with rmdir. An empty DIR is refused. A
# directory that still holds another entry is left in place and the call fails.
rs_remove_suffixes() {
	local dir="$1"
	shift
	if [[ -z "$dir" ]]; then
		echo "rs_remove_suffixes: refusing an empty directory name" >&2
		return 1
	fi
	local suffix
	for suffix in "$@"; do
		rm -f -- "${dir:?}"/*"$suffix"
	done
	if ! rmdir "${dir:?}"; then
		echo "rs_remove_suffixes: $dir still holds other entries; left it in place" >&2
		return 1
	fi
}

# rs_withhold_out moves the evidence at $OUT into a fresh directory under $R,
# outside the upload path, and prints that directory's path. The probe still
# fails; rsprobe env clean removes the withheld directory later.
rs_withhold_out() {
	local withheld
	withheld="$(mktemp -d "$R/withheld-$PROBE.XXXXXX")" || return 1
	if ! mv "$OUT" "$withheld/out"; then
		rmdir "$withheld" || true
		return 1
	fi
	printf '%s\n' "$withheld"
}

rs_tmux_start() {
	"$R/run" tmux -L "$TMUX_SERVER" -f /dev/null new-session -d -s base -c "$WORK"
}

rs_window() {
	local window="$1"
	shift
	tmux -L "$TMUX_SERVER" new-window -d -n "$window" -c "$WORK" "$R/run" "$@"
}

rs_keys() {
	local window="$1"
	shift
	tmux -L "$TMUX_SERVER" send-keys -t "$window" "$@"
}

# rs_keys_literal sends text literally, without tmux key-name lookup, so spaces
# and shell punctuation are typed as written.
rs_keys_literal() {
	local window="$1" text="$2"
	tmux -L "$TMUX_SERVER" send-keys -t "$window" -l -- "$text"
}

rs_snap() {
	local window="$1" file="$2"
	tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" >"$OUT/$file"
}

# rs_grep_status prints grep's exit status over the pane text: 0 matched, 1 no
# match, and 2 or more when the search could not run. The pane goes through
# process substitution so the status is grep's own: under pipefail a plain
# "printf ... | grep -q" reports the writer's SIGPIPE when the pane has content
# after the match.
rs_grep_status() {
	local pane="$1" st=0
	shift
	grep "$@" < <(printf '%s\n' "$pane") || st=$?
	printf '%s\n' "$st"
}

# rs_sender_label_lines prints the lines Claude Code renders for a delivered
# message's sender, which begin with "› Message from "; a model reply that
# repeats the signature is not read.
rs_sender_label_lines() {
	local snapshot="$1" line
	[[ -f "$snapshot" ]] || return 0
	while IFS= read -r line; do
		case "$line" in
		'› Message from '*) printf '%s\n' "$line" ;;
		esac
	done <"$snapshot"
}

# rs_sender_label_display classifies how the sender label shows the signature:
# full-display when a label carries the whole rendered name, truncated-display
# when it carries a prefix of it, and not-shown otherwise. Claude Code renders
# the name with a leading @ and the name's own @ as -, then truncates it.
rs_sender_label_display() {
	local snapshot="$1" sender="$2"
	local rendered="@${sender//@/-}" line body prefix
	[[ -f "$snapshot" ]] || {
		printf 'not-shown\n'
		return 0
	}
	while IFS= read -r line; do
		body="${line#'› Message from '}"
		body="${body%:}"
		if [[ "$body" == *"$rendered"* ]]; then
			printf 'full-display\n'
			return 0
		fi
		prefix="${body%…}"
		if [[ -n "$prefix" && "$rendered" == "$prefix"* ]]; then
			printf 'truncated-display\n'
			return 0
		fi
	done < <(rs_sender_label_lines "$snapshot")
	printf 'not-shown\n'
}

rs_wait_pane() {
	local window="$1" pattern="$2" seconds="$3"
	local deadline=$((SECONDS + seconds))
	local pane=""
	while ((SECONDS < deadline)); do
		pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
		if [[ "$(rs_grep_status "$pane" -qE -- "$pattern")" == 0 ]]; then
			return 0
		fi
		sleep 0.2
	done
	pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
	printf '%s\n' "$pane" >"$OUT/timeout-$window.txt"
	return 1
}

rs_wait_pane_literal() {
	local window="$1" text="$2" seconds="$3"
	local deadline=$((SECONDS + seconds)) pane=""
	while ((SECONDS < deadline)); do
		pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
		if [[ "$(rs_grep_status "$pane" -qF -- "$text")" == 0 ]]; then
			return 0
		fi
		sleep 0.1
	done
	pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
	printf '%s\n' "$pane" >"$OUT/timeout-$window.txt"
	return 1
}

# rs_wait_turn_idle waits until no turn has been running for one second. It uses
# the "esc to interrupt" hint instead of a readiness criterion because Claude
# Code 2.1.311 rotates the idle footer hints, so a criterion can be absent while
# the session is idle.
rs_wait_turn_idle() {
	local window="$1" seconds="$2"
	local deadline=$((SECONDS + seconds)) pane="" quiet=0 st=0
	while ((SECONDS < deadline)); do
		pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
		st="$(rs_grep_status "$pane" -qF -- 'esc to interrupt')"
		case "$st" in
		0) quiet=0 ;;
		1)
			quiet=$((quiet + 1))
			if ((quiet >= 5)); then
				return 0
			fi
			;;
		# A search that could not run is no evidence of a quiet turn, so the
		# run of quiet polls restarts.
		*) quiet=0 ;;
		esac
		sleep 0.2
	done
	return 1
}

# rs_submit_line submits text to a session's composer: it waits for the previous
# turn to end, types literally, waits until the composer echoes NEEDLE, and sends
# Enter as a second tmux write. The separate write matters because Claude Code
# 2.1.311 folds a text-and-Enter burst into one paste, leaving a newline in the
# composer.
rs_submit_line() {
	local window="$1" text="$2" needle="$3" seconds="${4:-60}"
	if ! rs_wait_turn_idle "$window" "$seconds"; then
		rs_snap "$window" "prompt-busy-$window.txt"
		rs_obs "$window: previous turn still running after ${seconds}s, so the text was not typed"
		return 1
	fi
	rs_keys_literal "$window" "$text"
	if ! rs_wait_pane_literal "$window" "$needle" 10; then
		rs_obs "$window: the composer did not echo the typed text"
		return 1
	fi
	# Pause so the last keystroke and Enter arrive in separate reads and the TUI
	# does not fold them into one paste.
	sleep 0.3
	rs_keys "$window" Enter
}

# rs_send_prompt submits one prompt through rs_submit_line. NEEDLE defaults to
# the first 24 characters of PROMPT; a prompt whose beginning scrolls off the
# composer needs a NEEDLE taken from the part that stays visible.
rs_send_prompt() {
	local window="$1" prompt="$2" needle="${3:-}" seconds="${4:-60}"
	if [[ -z "$needle" ]]; then
		needle="${prompt:0:24}"
	fi
	rs_submit_line "$window" "$prompt" "$needle" "$seconds"
}

# rs_wait_shell_mode waits until the pane shows Claude Code's shell-mode
# indicator. The normal-mode footer also carries the hint "! for shell mode",
# so only a line with "shell mode" that is not that hint counts.
rs_wait_shell_mode() {
	local window="$1" seconds="$2"
	local deadline=$((SECONDS + seconds)) pane="" line
	while ((SECONDS < deadline)); do
		pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
		while IFS= read -r line; do
			case "$line" in
			*'for shell mode'*) continue ;;
			*'shell mode'*) return 0 ;;
			esac
		done <<<"$pane"
		sleep 0.1
	done
	return 1
}

# RS_SHELL_MODE records what the last rs_send_shell saw: shell-mode when the
# pane showed Claude Code's shell-mode indicator, unconfirmed when the command
# was typed without it. A caller that needs the mode reports this value; the
# command's effect is still visible in the session record's status.
RS_SHELL_MODE=unknown

# rs_send_shell submits one shell-mode command through the composer. Claude Code
# enters shell mode when "!" is the first character of an empty composer, so the
# "!" is sent as its own keystroke; the mode indicator is only recorded, not
# required, because the effect on the session record is what a caller measures.
# The "!" is not part of NEEDLE.
rs_send_shell() {
	local window="$1" command="$2" needle="${3:-}" seconds="${4:-60}"
	if [[ -z "$needle" ]]; then
		needle="${command:0:22}"
	fi
	RS_SHELL_MODE=unknown
	if ! rs_wait_turn_idle "$window" "$seconds"; then
		rs_snap "$window" "prompt-busy-$window.txt"
		rs_obs "$window: previous turn still running after ${seconds}s, so the shell command was not typed"
		return 1
	fi
	# Clear any leftover composer text so "!" is the first character.
	rs_keys "$window" C-u
	rs_keys_literal "$window" '!'
	if rs_wait_shell_mode "$window" 5; then
		RS_SHELL_MODE=shell-mode
	else
		rs_obs "$window: the shell-mode indicator did not appear after the leading !; typing the command anyway"
	fi
	rs_keys_literal "$window" "$command"
	if ! rs_wait_pane_literal "$window" "$needle" 10; then
		rs_obs "$window: the composer did not echo the typed shell command"
		return 1
	fi
	# Pause so the last keystroke and Enter arrive in separate reads.
	sleep 0.3
	rs_keys "$window" Enter
}

rs_wait_file() {
	local path="$1" seconds="$2"
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		if [[ -e "$path" ]]; then
			return 0
		fi
		sleep 0.2
	done
	if [[ -e "$path" ]]; then
		return 0
	fi
	return 1
}

rs_socket_of() {
	local name="$1" file
	for file in "$R"/cfg/sessions/*.json; do
		if [[ ! -e "$file" ]]; then
			continue
		fi
		if jq -e --arg name "$name" 'select(.name == $name) | .messagingSocketPath' "$file" >/dev/null 2>&1; then
			jq -r --arg name "$name" 'select(.name == $name) | .messagingSocketPath' "$file"
			return 0
		fi
	done
	return 1
}

rs_agent() {
	local name="$1" dir="${2:-$WORK}"
	"$R/run" rsprobe agent run \
		--config-dir "$R/cfg" \
		--name "$name" \
		--cwd "$dir" \
		--ctl "$R/ctl/$name.sock" \
		--recv-log "$OUT/$name.recv.jsonl" \
		--peers "$R/bin/peers" \
		>>"$OUT/agents.log" 2>&1 &
	rs_wait_file "$R/ctl/$name.sock" "$RS_CONTAINER_WAIT"
}

rs_call() {
	local name="$1" tool="$2" args="${3-}" reply
	if [[ -z "$args" ]]; then
		args='{}'
	fi
	reply="$("$R/run" rsprobe agent call --ctl "$R/ctl/$name.sock" "$tool" "$args")"
	printf '%s\n' "$reply" >>"$OUT/calls.jsonl"
	printf '%s\n' "$reply"
}

# rs_session_pid_of prints the pid of the session record in $R/cfg/sessions
# whose name equals NAME, or returns 1 when no record carries that name.
rs_session_pid_of() {
	local name="$1" file pid
	for file in "$R"/cfg/sessions/*.json; do
		if [[ ! -e "$file" ]]; then
			continue
		fi
		pid="$(jq -r --arg name "$name" 'select(.name == $name) | .pid // empty' "$file" 2>/dev/null || true)"
		if [[ -n "$pid" ]]; then
			printf '%s\n' "$pid"
			return 0
		fi
	done
	return 1
}

# rs_adapter_pids prints one pid per direct child of SESSION_PID whose command
# line runs the session's MCP adapter, or returns 1 when there is none. A
# tracer carries the target's arguments in its own command line, so a child
# that is strace is searched one level down and never reported itself.
rs_adapter_pids() {
	local session_pid="$1" child found=1
	while IFS= read -r child; do
		if [[ -z "$child" ]]; then
			continue
		fi
		if rs_adapter_pid_under "$child"; then
			found=0
		fi
	done < <(ps -eo pid=,ppid= 2>/dev/null | awk -v parent="$session_pid" '$2 == parent { print $1 }')
	return "$found"
}

# rs_adapter_pid_under prints PID when it runs the adapter, or its adapter child
# when PID is the tracer strace placed between the session and the adapter.
rs_adapter_pid_under() {
	local pid="$1" cmd first child
	cmd="$(rs_proc_cmdline "$pid" 2>/dev/null || true)"
	if [[ -z "$cmd" ]]; then
		return 1
	fi
	first="${cmd%% *}"
	if [[ "${first##*/}" == strace ]]; then
		while IFS= read -r child; do
			if [[ -z "$child" ]]; then
				continue
			fi
			cmd="$(rs_proc_cmdline "$child" 2>/dev/null || true)"
			case "$cmd" in
			*"mcp --agent-type claude-code"*)
				printf '%s\n' "$child"
				return 0
				;;
			esac
		done < <(ps -eo pid=,ppid= 2>/dev/null | awk -v parent="$pid" '$2 == parent { print $1 }')
		return 1
	fi
	case "$cmd" in
	*"mcp --agent-type claude-code"*)
		printf '%s\n' "$pid"
		return 0
		;;
	esac
	return 1
}

# rs_adapter_mcp_config writes an --mcp-config file whose only server, peer,
# starts the session's MCP adapter. VARIANT without-token runs the binary
# through sh after unsetting the child token; the sh execs the binary in place,
# so the adapter keeps the shell's pid and stays the session's direct child.
# TRACE_DIR, when given on Linux, routes the start through rsprobe traced-exec
# and puts RS_TRACE_DIR in the server entry, so tracing does not depend on what
# the session forwards. macOS writes the untraced form.
rs_adapter_mcp_config() {
	local file="$1" variant="$2" trace_dir="${3-}"
	local bin="$R/bin/peers" probe="$R/bin/rsprobe" traced=0
	if [[ -n "$trace_dir" && "$(uname -s)" == Linux ]]; then
		traced=1
	fi
	case "$variant" in
	with-token)
		if ((traced)); then
			jq -n --arg probe "$probe" --arg bin "$bin" --arg dir "$trace_dir" \
				'{mcpServers: {peer: {command: $probe, args: ["traced-exec", "--", $bin, "mcp", "--agent-type", "claude-code"], env: {RS_TRACE_DIR: $dir}}}}' >"$file"
		else
			jq -n --arg bin "$bin" \
				'{mcpServers: {peer: {command: $bin, args: ["mcp", "--agent-type", "claude-code"]}}}' >"$file"
		fi
		;;
	without-token)
		if ((traced)); then
			jq -n --arg probe "$probe" --arg bin "$bin" --arg dir "$trace_dir" \
				--arg script 'unset CLAUDE_CODE_MESSAGING_TOKEN; exec "$0" traced-exec -- "$1" mcp --agent-type claude-code' \
				'{mcpServers: {peer: {command: "/bin/sh", args: ["-c", $script, $probe, $bin], env: {RS_TRACE_DIR: $dir}}}}' >"$file"
		else
			jq -n --arg bin "$bin" \
				--arg script 'unset CLAUDE_CODE_MESSAGING_TOKEN; exec "$0" mcp --agent-type claude-code' \
				'{mcpServers: {peer: {command: "/bin/sh", args: ["-c", $script, $bin]}}}' >"$file"
		fi
		;;
	*)
		printf 'rs_adapter_mcp_config: unknown variant %s\n' "$variant" >&2
		return 1
		;;
	esac
}

# rs_agent_list_text prints the list_agents result object the sender sees and
# returns 1 when the call fails or its text is not such an object.
rs_agent_list_text() {
	local reply text
	reply="$(rs_call "$1" list_agents '{}' 2>/dev/null || true)"
	text="$(printf '%s\n' "$reply" | jq -er '.text // empty' 2>/dev/null || true)"
	if [[ -z "$text" ]]; then
		return 1
	fi
	printf '%s\n' "$text" | jq -ce 'if type == "object" then . else empty end' 2>/dev/null
}

# rs_wait_agent prints the address the sender lists for session NAME in either
# address form, or timeout; it returns 1 on timeout.
rs_wait_agent() {
	local sender="$1" name="$2" seconds="$3"
	local deadline=$((SECONDS + seconds)) list address
	while ((SECONDS < deadline)); do
		if list="$(rs_agent_list_text "$sender")"; then
			address="$(printf '%s\n' "$list" | jq -r --arg name "$name" '
				[.agents[]? | .address | select(startswith($name + "@") or startswith($name + " ["))]
				| first // empty' 2>/dev/null || true)"
			if [[ -n "$address" ]]; then
				printf '%s\n' "$address"
				return 0
			fi
		fi
		sleep 0.5
	done
	printf '%s\n' timeout
	return 1
}

# rs_wait_agent_gone prints the milliseconds from its first list_agents call
# until the sender no longer lists ADDRESS, or timeout; it always returns 0.
rs_wait_agent_gone() {
	local sender="$1" address="$2" seconds="$3"
	local start deadline=$((SECONDS + seconds)) list present
	start="$(rs_now_ms)"
	while ((SECONDS < deadline)); do
		if list="$(rs_agent_list_text "$sender")"; then
			present="$(printf '%s\n' "$list" | jq -r --arg address "$address" '[.agents[]? | select(.address == $address)] | length' 2>/dev/null || true)"
			if [[ "$present" == 0 ]]; then
				printf '%s\n' "$(( $(rs_now_ms) - start ))"
				return 0
			fi
		fi
		sleep 0.5
	done
	printf '%s\n' timeout
	return 0
}

# rs_agent_status prints ADDRESS's status as the sender lists it, <empty> when
# the entry carries none, or absent when the sender does not list it.
rs_agent_status() {
	local sender="$1" address="$2" list
	if ! list="$(rs_agent_list_text "$sender")"; then
		printf '%s\n' absent
		return 0
	fi
	if ! printf '%s\n' "$list" | jq -r --arg address "$address" '
		[.agents[]? | select(.address == $address)] | first
		| if . == null then "absent"
		  elif ((.status // "") | length) == 0 then "<empty>"
		  else .status end' 2>/dev/null; then
		printf '%s\n' absent
	fi
	return 0
}

# rs_send sends MESSAGE from SENDER to ADDRESS, appends the raw reply to
# $OUT/FILE and prints sent, not-sent, delivery-unknown or error. It reads the
# reply whatever the call's status and always returns 0.
rs_send() {
	local sender="$1" address="$2" message="$3" file="$4" reply ok text class args
	args="$(jq -cn --arg to "$address" --arg message "$message" '{to: $to, message: $message}')"
	reply="$(rs_call "$sender" send_message "$args" 2>/dev/null || true)"
	printf '%s\n' "$reply" >>"$OUT/$file"
	ok="$(printf '%s\n' "$reply" | jq -r '.ok // false' 2>/dev/null || true)"
	text="$(printf '%s\n' "$reply" | jq -r '.text // empty' 2>/dev/null || true)"
	if [[ "$ok" == true ]]; then
		class=sent
	elif [[ "$text" == "Not sent"* ]]; then
		class=not-sent
	elif [[ "$text" == "Delivery unknown"* ]]; then
		class=delivery-unknown
	else
		class=error
	fi
	printf '%s\n' "$class"
	return 0
}

rs_excerpt() {
	local marker="$1" file="$2" src
	: >"$OUT/$file"
	: >"$OUT/$file.debug"
	while IFS= read -r -d '' src; do
		grep -F -- "$marker" "$src" >>"$OUT/$file" || true
	done < <(find "$R/cfg/projects" -type f -name '*.jsonl' -print0 2>/dev/null)
	if [[ -d "$R/debug" ]]; then
		grep -RhF -- "$marker" "$R/debug" >>"$OUT/$file.debug" 2>/dev/null || true
	fi
}

# rs_reply_excerpt writes the raw assistant records whose text contains marker;
# only assistant records are read, because a prompt that asks for a string is
# echoed in a user record and matching the whole transcript would take the
# prompt for the answer.
rs_reply_excerpt() {
	local marker="$1" file="$2" src
	: >"$OUT/$file"
	while IFS= read -r -d '' src; do
		jq -Rrc --arg marker "$marker" '
			fromjson?
			| select(type == "object")
			| select(.type == "assistant")
			| . as $record
			| ((.message.content? // empty)
				| if type == "string" then .
				  elif type == "array" then [.[] | select(.type == "text") | .text] | join("\n")
				  else "" end) as $text
			| select($text | contains($marker))
			| $record
		' "$src" >>"$OUT/$file" 2>/dev/null || true
	done < <(find "$R/cfg/projects" -type f -name '*.jsonl' -print0 2>/dev/null)
}

rs_assistant_text_present() {
	local src
	while IFS= read -r -d '' src; do
		if jq -Re '
			fromjson?
			| select(type == "object")
			| select(.type == "assistant")
			| ((.message.content? // empty)
				| if type == "string" then .
				  elif type == "array" then [.[] | select(.type == "text") | .text] | join("\n")
				  else "" end)
			| select(length > 0)
		' "$src" >/dev/null 2>&1; then
			return 0
		fi
	done < <(find "$R/cfg/projects" -type f -name '*.jsonl' -print0 2>/dev/null)
	return 1
}

# rs_wait_reply polls the session transcripts until MIN (default 1) assistant
# records contain marker and writes them to $OUT/$file. The pane is not
# consulted, because it can show the prompt that echoes the requested string; it
# returns 0 on a match, 1 when assistant text was read but the marker never
# appeared, and 2 when no assistant text could be read at all.
rs_wait_reply() {
	local marker="$1" file="$2" seconds="$3" min="${4:-1}"
	local deadline=$((SECONDS + seconds)) count=0
	while ((SECONDS < deadline)); do
		rs_reply_excerpt "$marker" "$file"
		count="$(wc -l <"$OUT/$file" | tr -d ' ')"
		if ((count >= min)); then
			return 0
		fi
		sleep 0.2
	done
	rs_reply_excerpt "$marker" "$file"
	count="$(wc -l <"$OUT/$file" | tr -d ' ')"
	if ((count >= min)); then
		return 0
	fi
	if rs_assistant_text_present; then
		return 1
	fi
	return 2
}

# rs_now_ms prints milliseconds since the Unix epoch. GNU date carries
# nanoseconds; BSD date has no sub-second format, so perl's Time::HiRes takes
# over there, and a host with neither falls back to whole seconds.
rs_now_ms() {
	local ns
	if ns="$(date +%s%N 2>/dev/null)" && [[ "$ns" =~ ^[0-9]{16,19}$ ]]; then
		printf '%s\n' "$((10#$ns / 1000000))"
		return 0
	fi
	if command -v perl >/dev/null 2>&1; then
		perl -MTime::HiRes=time -e 'printf "%.0f\n", time * 1000'
		return 0
	fi
	printf '%s000\n' "$(date +%s)"
}

# rs_iso_to_ms converts one RFC 3339 timestamp, with up to nine fractional
# digits, to milliseconds since the epoch. It prints nothing and fails on a
# value it cannot parse; the offset is applied, so the instant is absolute.
rs_iso_to_ms() {
	local ts="$1"
	local re='^([0-9]{4})-([0-9]{2})-([0-9]{2})[Tt]([0-9]{2}):([0-9]{2}):([0-9]{2})(\.([0-9]{1,9}))?([Zz]|[+-][0-9]{2}:[0-9]{2})$'
	if [[ ! "$ts" =~ $re ]]; then
		return 1
	fi
	local year=$((10#${BASH_REMATCH[1]})) month=$((10#${BASH_REMATCH[2]})) day=$((10#${BASH_REMATCH[3]}))
	local hour=$((10#${BASH_REMATCH[4]})) minute=$((10#${BASH_REMATCH[5]})) second=$((10#${BASH_REMATCH[6]}))
	local frac="${BASH_REMATCH[8]}" zone="${BASH_REMATCH[9]}"
	local dim
	case "$month" in
	1 | 3 | 5 | 7 | 8 | 10 | 12) dim=31 ;;
	4 | 6 | 9 | 11) dim=30 ;;
	2)
		if (((year % 4 == 0 && year % 100 != 0) || year % 400 == 0)); then
			dim=29
		else
			dim=28
		fi
		;;
	*) return 1 ;;
	esac
	if ((day < 1 || day > dim || hour > 23 || minute > 59 || second > 59)); then
		return 1
	fi
	local offset=0
	if [[ "$zone" != z && "$zone" != Z ]]; then
		local sign=1
		if [[ "${zone:0:1}" == "-" ]]; then
			sign=-1
		fi
		local off_hour=$((10#${zone:1:2})) off_minute=$((10#${zone:4:2}))
		if ((off_hour > 23 || off_minute > 59)); then
			return 1
		fi
		offset=$((sign * (off_hour * 3600 + off_minute * 60)))
	fi
	local millis=0
	if [[ -n "$frac" ]]; then
		local padded="$frac"
		while ((${#padded} < 3)); do
			padded="${padded}0"
		done
		millis=$((10#${padded:0:3}))
	fi
	# Days since 1970-01-01 from the proleptic Gregorian date, then the clock and
	# the offset; the same arithmetic works on every host, unlike date's parser.
	local y=$year m=$month
	if ((m <= 2)); then
		y=$((y - 1))
	fi
	local era yoe mp doy
	if ((y >= 0)); then
		era=$((y / 400))
	else
		era=$(((y - 399) / 400))
	fi
	yoe=$((y - era * 400))
	if ((m > 2)); then
		mp=$((m - 3))
	else
		mp=$((m + 9))
	fi
	doy=$(((153 * mp + 2) / 5 + day - 1))
	local days=$((era * 146097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719468))
	printf '%s\n' "$(((days * 86400 + hour * 3600 + minute * 60 + second - offset) * 1000 + millis))"
}

# rs_sha256 prints one file's lowercase hex SHA-256 and nothing else. macOS
# ships shasum rather than coreutils' sha256sum; both print the same digest.
rs_sha256() {
	local file="$1" sum
	if command -v sha256sum >/dev/null 2>&1; then
		sum="$(sha256sum -- "$file")" || return 1
	elif command -v shasum >/dev/null 2>&1; then
		sum="$(shasum -a 256 -- "$file")" || return 1
	else
		echo "rs_sha256: neither sha256sum nor shasum is installed" >&2
		return 1
	fi
	printf '%s\n' "${sum%% *}"
}

# rs_proc_cmdline prints a process's command line with its arguments separated
# by single spaces. Linux reads /proc/<pid>/cmdline; elsewhere ps reports the
# fields already joined. A pid that names no process fails with no output.
rs_proc_cmdline() {
	local pid="$1" raw
	if [[ "$(uname -s)" == Darwin ]]; then
		ps -o command= -p "$pid" 2>/dev/null || return 1
		return 0
	fi
	if [[ ! -r "/proc/$pid/cmdline" ]]; then
		return 1
	fi
	raw="$(tr '\0' ' ' <"/proc/$pid/cmdline")" || return 1
	printf '%s\n' "${raw% }"
}

# rs_proc_vars prints selected variables of a process: a missing variable prints
# as "<NAME> absent" and an empty one as "<NAME>=". Linux only, since it reads
# /proc/<pid>/environ.
rs_proc_vars() {
	local pid="$1" var line environ
	shift
	for var in "$@"; do
		if [[ ! "$var" =~ ^[A-Z0-9_]+$ ]]; then
			echo "rs_proc_vars: refusing to read variable name $var" >&2
			return 1
		fi
		if [[ "$var" == "CLAUDE_CODE_OAUTH_TOKEN" ]]; then
			echo "rs_proc_vars: refusing to read CLAUDE_CODE_OAUTH_TOKEN" >&2
			return 1
		fi
	done
	environ="$(tr '\0' '\n' <"/proc/$pid/environ")"
	for var in "$@"; do
		line="$(printf '%s\n' "$environ" | grep -E -m1 -- "^${var}=" || true)"
		if [[ "$line" == "$var="* ]]; then
			printf '%s=%s\n' "$var" "${line#"$var="}"
		else
			printf '%s absent\n' "$var"
		fi
	done
}

# rs_proc_var_present prints one line per variable: "<NAME> present", "<NAME>
# empty" or "<NAME> absent", never a value. It refuses the names rs_proc_vars
# refuses. Linux only, since it reads /proc/<pid>/environ.
rs_proc_var_present() {
	local pid="$1" var line environ
	shift
	for var in "$@"; do
		if [[ ! "$var" =~ ^[A-Z0-9_]+$ ]]; then
			echo "rs_proc_var_present: refusing to read variable name $var" >&2
			return 1
		fi
		if [[ "$var" == "CLAUDE_CODE_OAUTH_TOKEN" ]]; then
			echo "rs_proc_var_present: refusing to read CLAUDE_CODE_OAUTH_TOKEN" >&2
			return 1
		fi
	done
	environ="$(tr '\0' '\n' <"/proc/$pid/environ")"
	for var in "$@"; do
		line="$(printf '%s\n' "$environ" | grep -E -m1 -- "^${var}=" || true)"
		if [[ "$line" == "$var=" ]]; then
			printf '%s empty\n' "$var"
		elif [[ "$line" == "$var="* ]]; then
			printf '%s present\n' "$var"
		else
			printf '%s absent\n' "$var"
		fi
	done
}

# socket_owner_pid prints the pid of the process listening on the Unix socket at
# path. On macOS lsof marks a connected client's name with a leading "->", and
# only the exact bound name matches, so a client that merely holds the socket is
# not mistaken for the listener.
socket_owner_pid() {
	local path="$1"
	if [[ "$(uname -s)" == Darwin ]]; then
		lsof -U -Fpn 2>/dev/null | awk -v s="$path" '
			/^p/ { pid = substr($0, 2) }
			$0 == "n" s { print pid; exit }'
		return
	fi
	ss -xlpn 2>/dev/null | awk -v s="$path" '
		index($0, s) {
			if (match($0, /pid=[0-9]+/)) {
				print substr($0, RSTART + 4, RLENGTH - 4)
				exit
			}
		}'
}

# rs_start_broker starts the account's user Broker and waits for the socket it
# serves. Every probe that uses a Broker calls it before starting a session, and
# the Broker is stopped when the probe exits.
rs_start_broker() {
	local log="${RS_BROKER_LOG:-$OUT/broker.log}"
	local sock deadline owner
	sock="/tmp/peers-$(id -u)/broker.sock"
	mkdir -p "$OUT"
	"$R/run" peers-broker run >>"$log" 2>&1 &
	RS_BROKER_PID=$!
	if ((RS_BROKER_HOOKED == 0)); then
		rs_on_exit rs_stop_broker
		RS_BROKER_HOOKED=1
	fi
	deadline=$((SECONDS + 15))
	while ((SECONDS < deadline)); do
		if [[ -S "$sock" ]]; then
			if ! kill -0 "$RS_BROKER_PID" 2>/dev/null; then
				echo "rs_start_broker: the socket $sock is served by another process; the started Broker exited (see $log)" >&2
				return 1
			fi
			owner="$(socket_owner_pid "$sock" || true)"
			if [[ "$owner" == "$RS_BROKER_PID" ]]; then
				rs_obs "Broker ready at $sock (pid $RS_BROKER_PID)"
				return 0
			fi
			# The socket is stale or served by another process; wait for the
			# started Broker to bind it.
			sleep 0.2
			continue
		fi
		if ! kill -0 "$RS_BROKER_PID" 2>/dev/null; then
			wait "$RS_BROKER_PID" 2>/dev/null || true
			RS_BROKER_PID=""
			echo "rs_start_broker: the Broker exited before its socket appeared (see $log)" >&2
			return 1
		fi
		sleep 0.2
	done
	echo "rs_start_broker: the Broker socket $sock did not appear within 15s (see $log)" >&2
	return 1
}

rs_stop_broker() {
	if [[ -n "${RS_BROKER_PID:-}" ]]; then
		kill "$RS_BROKER_PID" 2>/dev/null || true
		wait "$RS_BROKER_PID" 2>/dev/null || true
		RS_BROKER_PID=""
	fi
}

rs_hosta_up() {
	docker compose -f "$RS_COMPOSE" up -d
	HOSTA_IP="$(docker compose -f "$RS_COMPOSE" exec -T hosta /hosta-init.sh)"
}

rs_hosta_agent() {
	local name="$1" deadline
	docker compose -f "$RS_COMPOSE" exec -d -T hosta \
		/usr/local/bin/rsprobe agent run \
		--config-dir /rs/cfg \
		--name "$name" \
		--cwd /rs/work \
		--ctl "/rs/$name.ctl" \
		--recv-log "/rs/$name.recv.jsonl" \
		--peers /usr/local/bin/peers
	deadline=$((SECONDS + RS_CONTAINER_WAIT))
	while ((SECONDS < deadline)); do
		if docker compose -f "$RS_COMPOSE" exec -T hosta test -S "/rs/$name.ctl"; then
			return 0
		fi
		sleep 0.2
	done
	docker compose -f "$RS_COMPOSE" exec -T hosta test -S "/rs/$name.ctl"
}

rs_hosta_call() {
	local name="$1" tool="$2" args="${3-}" reply
	if [[ -z "$args" ]]; then
		args='{}'
	fi
	reply="$(docker compose -f "$RS_COMPOSE" exec -T hosta \
		/usr/local/bin/rsprobe agent call --ctl "/rs/$name.ctl" "$tool" "$args")"
	printf '%s\n' "$reply"
}

# rs_artifact_label percent-encodes every byte outside [A-Za-z0-9._-], because an
# upload-artifact name rejects characters such as "<" and Windows unpacking
# rejects a backslash; distinct names stay distinct.
rs_artifact_label() {
	local s="$1" out="" ch enc i
	local LC_ALL=C
	for ((i = 0; i < ${#s}; i++)); do
		ch="${s:i:1}"
		case "$ch" in
			[A-Za-z0-9._-]) out+="$ch" ;;
			*)
				printf -v enc '%%%02X' "'$ch"
				out+="$enc"
				;;
		esac
	done
	printf '%s\n' "$out"
}

# rs_hosta_recv copies a container-side receive log out, naming the local file
# through rs_artifact_label so the Agent name cannot break the upload.
rs_hosta_recv() {
	local name="$1"
	docker compose -f "$RS_COMPOSE" exec -T hosta cat "/rs/$name.recv.jsonl" \
		>"$OUT/hosta-$(rs_artifact_label "$name").recv.jsonl"
}

# rs_pair_text prints a tool reply's .text for diagnostics with pairing keys
# redacted, so a failure never writes a whole key to the probe log.
rs_pair_text() {
	printf '%s' "$1" | sed -E 's/("key"[[:space:]]*:[[:space:]]*")[^"]*(")/\1<redacted>\2/g'
}

# rs_pair_hosta pairs the runner Broker with hosta and checks its alias. Both
# tools return a JSON object in .text; anything else fails the probe rather than
# using whatever text arrived.
rs_pair_hosta() {
	local key reply text alias
	rs_hosta_agent pairer
	reply="$(rs_hosta_call pairer create_pairing_key '{}')"
	if ! text="$(printf '%s' "$reply" | jq -er '.text')"; then
		echo "rs_pair_hosta: create_pairing_key reply has no text field" >&2
		return 1
	fi
	if ! key="$(printf '%s' "$text" | jq -er '.key // empty')" || [[ -z "$key" ]]; then
		echo "rs_pair_hosta: create_pairing_key .text is not a key object; got: $(rs_pair_text "$text")" >&2
		return 1
	fi
	rs_agent pairer-b
	reply="$(rs_call pairer-b connect_broker "{\"address\":\"$HOSTA_IP:17443\",\"key\":\"$key\"}")"
	if ! text="$(printf '%s\n' "$reply" | jq -er '.text')"; then
		echo "rs_pair_hosta: connect_broker reply has no text field" >&2
		return 1
	fi
	if ! alias="$(printf '%s' "$text" | jq -er '.alias // empty')" || [[ -z "$alias" ]]; then
		echo "rs_pair_hosta: connect_broker .text is not an alias object; got: $(rs_pair_text "$text")" >&2
		return 1
	fi
	if [[ "$alias" != "hostA" ]]; then
		echo "rs_pair_hosta: expected alias hostA, got: $alias" >&2
		return 1
	fi
}

rs_obs() {
	printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >>"$OUT/observations.txt"
}

# rs_require_model_turn fails a probe when its prompts never reached the model:
# the environment's model-call counter must be at least MIN (default 1) and some
# transcript must hold a user record containing MARKER. Probes call it last, so a
# run whose prompt never submitted cannot pass on a pane capture alone.
rs_require_model_turn() {
	local marker="$1" min="${2:-1}"
	local usage total found=no src
	if [[ -z "$marker" || ! "$min" =~ ^[0-9]+$ ]]; then
		rs_obs "model-turn check: bad arguments marker=\"$marker\" min=\"$min\""
		return 1
	fi
	usage="$("$R/run" rsprobe env usage --root "$R" 2>/dev/null || true)"
	total="$(printf '%s\n' "$usage" | sed -n 's/^total //p' | tail -n 1)"
	if [[ ! "$total" =~ ^[0-9]+$ ]]; then
		total=unreadable
	fi
	while IFS= read -r -d '' src; do
		if jq -Rre --arg marker "$marker" '
			fromjson?
			| select(type == "object" and .type == "user")
			| (.message.content // empty)
			| if type == "string" then .
			  elif type == "array" then [.[] | (.text // "")] | join("\n")
			  else "" end
			| select(contains($marker))
		' "$src" >/dev/null 2>&1; then
			found=yes
			break
		fi
	done < <(find "$R/cfg/projects" -type f -name '*.jsonl' -print0 2>/dev/null)
	rs_obs "model-turn check: marker=\"$marker\" user_record=$found usage_total=$total (want >= $min)"
	if [[ "$found" != yes ]]; then
		rs_obs "model-turn check failed: no user record contains \"$marker\""
		return 1
	fi
	if [[ "$total" == unreadable ]] || ((total < min)); then
		rs_obs "model-turn check failed: usage total $total is below $min"
		return 1
	fi
	return 0
}

# RS_READY_DIALOG_RE matches the startup dialogs and selection menus that must
# not be on screen when a session is called ready.
RS_READY_DIALOG_RE='Quick safety check|Yes, I trust this folder|Do you trust the files|Yes, I trust|Yes, I accept|Enter to confirm'

# rs_ready_criterion prints the readiness criterion the pane satisfies and
# returns 0, or 1 when the pane shows no composer or still shows a dialog. The
# three criteria are "? for shortcuts", "(shift+tab to cycle)" and a Try "
# placeholder; a bare "❯" is not one, since it is visible behind a dialog too.
rs_ready_criterion() {
	local pane="$1" st=0
	st="$(rs_grep_status "$pane" -qiE -- "$RS_READY_DIALOG_RE")"
	case "$st" in
	0) return 1 ;;
	1) ;;
	# A search that could not run cannot rule out a dialog, so the pane is not
	# ready.
	*) return 1 ;;
	esac
	if [[ "$(rs_grep_status "$pane" -qF -- '? for shortcuts')" == 0 ]]; then
		printf '%s\n' '? for shortcuts'
		return 0
	fi
	if [[ "$(rs_grep_status "$pane" -qF -- "(shift+tab to cycle)")" == 0 ]]; then
		printf '%s\n' "(shift+tab to cycle)"
		return 0
	fi
	if [[ "$(rs_grep_status "$pane" -qF -- 'Try "')" == 0 ]]; then
		printf '%s\n' 'Try " placeholder'
		return 0
	fi
	return 1
}

# RS_TRUST_DIALOG_RE matches the workspace trust dialog.
RS_TRUST_DIALOG_RE='Quick safety check|Yes, I trust this folder|Do you trust the files|Yes, I trust'

# RS_TRUST_DIALOG_RESEND_BUDGET bounds, in seconds, how long
# rs_dismiss_trust_dialog keeps resending when the caller passes no bound. Keep
# it under half of the smallest readiness budget a probe passes, so a timeout
# there still leaves time for one retry.
RS_TRUST_DIALOG_RESEND_BUDGET=10

# rs_accept_trust_dialog sends the keys that answer the workspace trust dialog.
# It returns 0 after pressing, 2 without pressing when the dialog is on screen
# but neither option carries the cursor, and 3 when a search over the pane could
# not run. The dialog focuses "No, exit" when the probe root resolves through a
# symlink, as /tmp does on macOS (/private/tmp), so Enter alone would end the
# session; the cursor moves to the trust entry only when the marker sits on the
# refusal.
rs_accept_trust_dialog() {
	local window="$1" pane="$2" st=0
	st="$(rs_grep_status "$pane" -qF -- '❯ No, exit')"
	case "$st" in
	0)
		rs_keys "$window" Down Enter
		return 0
		;;
	1) ;;
	*) return 3 ;;
	esac
	st="$(rs_grep_status "$pane" -qF -- '❯ Yes, I trust this folder')"
	case "$st" in
	0)
		rs_keys "$window" Enter
		return 0
		;;
	1) return 2 ;;
	*) return 3 ;;
	esac
}

# rs_dismiss_trust_dialog sends the trust keys until the dialog leaves the pane
# and prints how many key bursts that took. It returns 0 once the dialog is gone,
# 1 when it is still there at the deadline, and 2 when a recognized dialog
# carries the cursor on neither known option.
#
# Capture the pane again before every send: Claude Code may discard a burst that
# arrives while it switches the terminal to raw mode, and a stale capture could
# send the next burst to the following screen.
#
# Check the deadline only after a burst has been sent: SECONDS counts wall-clock
# time and can step behind the deadline before the first iteration, so one
# attempt is always made.
#
# A failed capture or a search that could not run says nothing about the dialog,
# so neither ends the wait; only a search that ran and found no match reports the
# dialog gone.
rs_dismiss_trust_dialog() {
	local window="$1" seconds="${2:-$RS_TRUST_DIALOG_RESEND_BUDGET}" deadline pane="" sends=0 rc=0 st=0
	deadline=$((SECONDS + seconds))
	while :; do
		if ! pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null)"; then
			if ((SECONDS >= deadline)); then
				printf '%s\n' "$sends"
				return 1
			fi
			sleep 0.5
			continue
		fi
		st="$(rs_grep_status "$pane" -qiE -- "$RS_TRUST_DIALOG_RE")"
		if ((st >= 2)); then
			if ((SECONDS >= deadline)); then
				printf '%s\n' "$sends"
				return 1
			fi
			sleep 0.5
			continue
		fi
		if ((st == 1)); then
			printf '%s\n' "$sends"
			return 0
		fi
		rc=0
		rs_accept_trust_dialog "$window" "$pane" || rc=$?
		if ((rc == 3)); then
			if ((SECONDS >= deadline)); then
				printf '%s\n' "$sends"
				return 1
			fi
			sleep 0.5
			continue
		fi
		if ((rc == 2)); then
			printf '%s\n' "$sends"
			return 2
		fi
		sends=$((sends + 1))
		if ((SECONDS >= deadline)); then
			break
		fi
		sleep 0.5
	done
	printf '%s\n' "$sends"
	return 1
}

# rs_wait_ready polls a window until the TUI reaches its input composer and no
# dialog is on screen. The bypass-permissions warning opens focused on "No,
# exit", so it is accepted with Down then Enter, and the matching criterion is
# written to observations.txt.
rs_wait_ready() {
	local window="$1" seconds="${2:-60}"
	local deadline=$((SECONDS + seconds)) pane="" criterion="" dialogs=0 dialog_bursts=0
	while ((SECONDS < deadline)); do
		pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
		if [[ "$(rs_grep_status "$pane" -qF -- 'Yes, I accept')" == 0 ]]; then
			dialogs=$((dialogs + 1))
			printf '%s\n' "$pane" >"$OUT/dialog-$window-$dialogs.txt"
			rs_keys "$window" Down Enter
			sleep 1
			continue
		fi
		if [[ "$(rs_grep_status "$pane" -qiE -- "$RS_TRUST_DIALOG_RE")" == 0 ]]; then
			dialogs=$((dialogs + 1))
			printf '%s\n' "$pane" >"$OUT/dialog-$window-$dialogs.txt"
			rs_obs "$window: workspace trust dialog on screen; macOS resolves /tmp to /private/tmp and Claude Code keys trust by the resolved path, so an entry written for the literal path can miss"
			local bursts=0 rc=0
			bursts="$(rs_dismiss_trust_dialog "$window")" || rc=$?
			if ((rc == 2)); then
				rs_obs "$window: the trust dialog is on screen but the cursor is on neither known option; not pressing keys"
				return 1
			elif ((rc == 1)); then
				rs_obs "$window: the trust dialog was still on screen after $bursts key bursts; retrying"
			else
				dialog_bursts=$((dialog_bursts + bursts))
			fi
			continue
		fi
		if criterion="$(rs_ready_criterion "$pane")"; then
			if ((dialog_bursts == 1)); then
				rs_obs "$window: the trust dialog was dismissed with one key burst"
			elif ((dialog_bursts > 1)); then
				rs_obs "$window: the trust dialog took $dialog_bursts key bursts in all; the TUI discarded a burst sent while it was starting"
			fi
			rs_obs "$window: ready; matched criterion: $criterion"
			return 0
		fi
		sleep 0.2
	done
	printf '%s\n' "$pane" >"$OUT/timeout-$window.txt"
	rs_obs "$window: not ready within ${seconds}s (see timeout-$window.txt)"
	return 1
}

# rs_mode_text prints the permission-mode line from a window's bottom bar.
# Claude Code 2.1.311 writes a line ending in "(shift+tab to cycle)"; older
# versions wrote "? for shortcuts" with no mode, and an empty result means no
# mode line was printed.
rs_mode_text() {
	local window="$1" pane line=""
	pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
	line="$(printf '%s\n' "$pane" | grep -F -- "(shift+tab to cycle)" | tail -n 1 || true)"
	if [[ -z "$line" ]]; then
		line="$(printf '%s\n' "$pane" | grep -F -- '? for shortcuts' | tail -n 1 || true)"
	fi
	printf '%s\n' "$line" | sed -E 's/^[[:space:]]+//; s/[[:space:]]+$//'
}

rs_obs_mode() {
	local window="$1" line
	line="$(rs_mode_text "$window")"
	if [[ -z "$line" ]]; then
		rs_obs "$window: bottom bar shows no permission-mode text"
	else
		rs_obs "$window: bottom bar mode text: $line"
	fi
}

# rs_pane_idle waits until the window is back at its composer and no turn is
# running; the "esc to interrupt" hint marks a running turn, which the readiness
# criteria alone do not exclude.
rs_pane_idle() {
	local window="$1" seconds="$2"
	local deadline=$((SECONDS + seconds)) pane="" st=0
	while ((SECONDS < deadline)); do
		pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
		st="$(rs_grep_status "$pane" -qF -- 'esc to interrupt')"
		# Only a search that ran and found the hint absent, with a ready
		# composer, means idle; a match or a search that could not run leaves the
		# turn possibly running.
		if ((st == 1)) && rs_ready_criterion "$pane" >/dev/null; then
			return 0
		fi
		sleep 0.5
	done
	return 1
}

RS_HANDSHAKE_TITLE='Held message from another session'

# pane_handshake_state prints present, clear or unknown from the pane: present
# when the handshake dialog title or a Held notice is on screen, clear only when
# both searches ran and found neither, and unknown when either could not run.
pane_handshake_state() {
	local window="$1" pane st_title st_held
	if ! pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null)"; then
		printf 'unknown\n'
		return 0
	fi
	st_title="$(rs_grep_status "$pane" -qF -- "$RS_HANDSHAKE_TITLE")"
	st_held="$(rs_grep_status "$pane" -qF -- 'Held')"
	if ((st_title == 0 || st_held == 0)); then
		printf 'present\n'
	elif ((st_title == 1 && st_held == 1)); then
		printf 'clear\n'
	else
		printf 'unknown\n'
	fi
}

# wait_handshake_clear waits until neither the handshake dialog title nor a
# Held notice is on the pane; it returns 0 once clear and 1 at the deadline.
wait_handshake_clear() {
	local window="$1" seconds="$2" state
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		state="$(pane_handshake_state "$window")"
		if [[ "$state" == clear ]]; then
			return 0
		fi
		sleep 0.2
	done
	return 1
}

# rs_wait_socket waits up to SECONDS for the session named NAME to register its
# messaging socket.
rs_wait_socket() {
	local name="$1" seconds="$2"
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		if rs_socket_of "$name" >/dev/null 2>&1; then
			return 0
		fi
		sleep 0.2
	done
	return 1
}

# rs_session_id_of prints the sessionId of the registry entry named NAME and
# fails when no entry matches.
rs_session_id_of() {
	local name="$1" file
	for file in "$R"/cfg/sessions/*.json; do
		[[ -e "$file" ]] || continue
		if jq -e --arg name "$name" '.name == $name' "$file" >/dev/null 2>&1; then
			jq -r '.sessionId // ""' "$file"
			return 0
		fi
	done
	return 1
}

# rs_has_peer_turn reports whether FILE holds a delivered peer turn whose text
# contains MARKER. A delivered turn is a user record with a peer origin or a
# queued_command attachment that names a peer origin; a headless session
# absorbs a write that arrives mid-turn as the latter.
rs_has_peer_turn() {
	local file="$1" marker="$2"
	jq -Rre --arg marker "$marker" '
		fromjson?
		| select(type == "object")
		| if .type == "user" then
			select((.turnOrigin // "") == "peer" or (.origin.kind? // "") == "peer")
			| (.message.content // empty)
			| if type == "string" then .
			  elif type == "array" then [.[] | (.text // "")] | join("\n")
			  else "" end
		elif .type == "attachment" and (.attachment.type? // "") == "queued_command" then
			select((.attachment.origin.kind? // "") == "peer")
			| (.attachment.prompt // "")
		else empty end
		| select(contains($marker))
	' "$file" >/dev/null 2>&1
}

# rs_wait_peer_turn waits up to SECONDS for session SID to record MARKER as a
# delivered peer turn, copying the records to $OUT/FILE.
rs_wait_peer_turn() {
	local sid="$1" marker="$2" file="$3" seconds="$4"
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		rs_excerpt "$sid" "$file"
		if rs_has_peer_turn "$OUT/$file" "$marker"; then
			return 0
		fi
		sleep 0.5
	done
	return 1
}

# rs_peer_turn_origin prints the origin fields of the last delivered peer turn
# in FILE whose text contains MARKER, for a user record and for a queued_command
# attachment alike.
rs_peer_turn_origin() {
	local file="$1" marker="$2"
	jq -Rr --arg marker "$marker" '
		fromjson?
		| select(type == "object")
		| if .type == "user" then
			select((.turnOrigin // "") == "peer" or (.origin.kind? // "") == "peer")
			| (.message.content // empty) as $content
			| (if ($content | type) == "string" then $content
			   elif ($content | type) == "array" then [$content[] | (.text // "")] | join("\n")
			   else "" end) as $text
			| select($text | contains($marker))
			| (.origin // {}) as $origin
			| "from=\($origin.from // "") pid=\($origin.verifiedPeerPid // "") name=\($origin.name // "")"
		elif .type == "attachment" and (.attachment.type? // "") == "queued_command" then
			select((.attachment.origin.kind? // "") == "peer")
			| .attachment
			| select((.prompt // "") | contains($marker))
			| (.origin // {}) as $origin
			| "from=\($origin.from // "") pid=\($origin.verifiedPeerPid // "") name=\($origin.name // "")"
		else empty end
	' "$file" 2>/dev/null | tail -n 1
}

# rs_wait_held_or_peer_turn waits up to SECONDS for WINDOW to show the handshake
# dialog or for session SID to record MARKER as a peer turn, and prints "held",
# "accepted" or "timeout"; it always returns 0.
rs_wait_held_or_peer_turn() {
	local window="$1" sid="$2" marker="$3" file="$4" seconds="$5"
	local deadline=$((SECONDS + seconds)) pane
	while ((SECONDS < deadline)); do
		pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
		if [[ "$(rs_grep_status "$pane" -qF -- "$RS_HANDSHAKE_TITLE")" == 0 ]]; then
			printf 'held\n'
			return 0
		fi
		rs_excerpt "$sid" "$file"
		if rs_has_peer_turn "$OUT/$file" "$marker"; then
			printf 'accepted\n'
			return 0
		fi
		sleep 1
	done
	printf 'timeout\n'
	return 0
}

RS_INBOUND_SETTINGS_BACKUP=""
RS_INBOUND_SETTINGS_HOOKED=0

# rs_restore_inbound_settings restores the shared settings file from the backup
# and fails when the restored sha256 differs from the recorded one.
rs_restore_inbound_settings() {
	local ok=0 before after
	if ((RS_INBOUND_SETTINGS_HOOKED == 1)); then
		if ! cp "$RS_INBOUND_SETTINGS_BACKUP" "$R/cfg/settings.json"; then
			rs_obs "failed to restore settings.json"
			ok=1
		fi
		before="$(awk '{print $1}' "$OUT/settings.before.sha256")"
		after="$(sha256sum "$R/cfg/settings.json" | awk '{print $1}')"
		printf '%s\n' "$after" >"$OUT/settings.after.sha256"
		if [[ "$before" != "$after" ]]; then
			rs_obs "settings.json sha256 differs after restore: before=$before after=$after"
			ok=1
		else
			rs_obs "settings.json restored with sha256 $after"
		fi
	fi
	return "$ok"
}

# rs_set_inbound_policy writes VALUE as crossSessionInbound in the shared
# settings file, or removes the key for "none", always rewriting from the
# untouched backup. The first call backs up the file and registers the restore.
rs_set_inbound_policy() {
	local value="$1" sha built
	case "$value" in
	hold|accept|refuse|none) ;;
	*)
		echo "rs_set_inbound_policy: refusing unknown value $value" >&2
		return 1
		;;
	esac
	if ((RS_INBOUND_SETTINGS_HOOKED == 0)); then
		RS_INBOUND_SETTINGS_BACKUP="$OUT/settings.before.json"
		if ! cp "$R/cfg/settings.json" "$RS_INBOUND_SETTINGS_BACKUP"; then
			echo "rs_set_inbound_policy: failed to back up settings.json" >&2
			return 1
		fi
		sha="$(sha256sum "$R/cfg/settings.json" | awk '{print $1}')"
		printf '%s\n' "$sha" >"$OUT/settings.before.sha256"
		rs_on_exit rs_restore_inbound_settings
		rs_obs "backed up settings.json with sha256 $sha"
		RS_INBOUND_SETTINGS_HOOKED=1
	fi
	built="$WORK/settings.$value.json"
	if [[ "$value" == none ]]; then
		if ! jq 'del(.crossSessionInbound)' "$RS_INBOUND_SETTINGS_BACKUP" >"$built"; then
			rs_obs "jq failed to build settings with crossSessionInbound removed"
			return 1
		fi
	else
		if ! jq --arg value "$value" '.crossSessionInbound = $value' "$RS_INBOUND_SETTINGS_BACKUP" >"$built"; then
			rs_obs "jq failed to build settings with crossSessionInbound=$value"
			return 1
		fi
	fi
	cp "$built" "$R/cfg/settings.json"
	rs_obs "settings.json crossSessionInbound=$value"
}
