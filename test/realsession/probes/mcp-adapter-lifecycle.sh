#!/usr/bin/env bash
# shellcheck source-path=SCRIPTDIR
# shellcheck source=lib.sh
#
# Question: does the real MCP adapter (peers mcp --agent-type claude-code)
# leave the Broker's list at each ending, and does it follow a rename? In a
# fresh ordinary session listed by a fake peer sender: SIGKILL the adapter
# while the session keeps running, see the agent leave, send to its old address,
# then watch whether Claude Code restarts the adapter while idle and after one
# mcp__peer__list_agents tool call; /rename the session and wait for the new
# name with the old one as previous_name; then, each in another fresh session,
# end the session with /exit, SIGTERM and SIGKILL to the session's claude
# process, and /mcp disable peer, measuring the agent's removal and the adapter
# process's end for each.
#
# Output ($OUT/summary.txt):
#   platform
#   kill_agent_gone_ms      milliseconds, timeout, or unknown
#   kill_send_result        sent, not-sent, delivery-unknown, error, or unknown
#   kill_send_ms            milliseconds or unknown
#   kill_restarted          no, idle, on-tool-call, or unknown
#   kill_new_adapter_pid    the restarted adapter's pid, none, or unknown
#   kill_agent_back         yes, no, or unknown
#   rename_listed           yes (new name with the old one as previous_name),
#                           listed-no-previous, no, or unknown
#   rename_ms               milliseconds, timeout, or unknown
#   rename_previous_name    the previous_name seen, <empty>, absent, or unknown
#   {exit,session_sigterm,session_sigkill,mcp_disable}_agent_gone_ms
#                           milliseconds, timeout, or unknown
#   {exit,session_sigterm,session_sigkill,mcp_disable}_adapter_gone_ms
#                           milliseconds, still-running, or unknown
#
# No key is Linux only: every step uses the portable helpers, so this probe
# answers on Linux and on macOS. A session that was never ready and listed
# leaves that step's keys unknown, with the reason in observations.txt.
source "$(dirname "$0")/lib.sh"

mkdir -p "$OUT"

platform="$(uname -s)"
SENDER='lc-sender'
RENAME_FROM='lc-rename'
RENAME_TO='lc-renamed'

# Every answer starts as unknown and every key is written on every exit path.
kill_agent_gone_ms=unknown
kill_send_result=unknown
kill_send_ms=unknown
kill_restarted=unknown
kill_new_adapter_pid=unknown
kill_agent_back=unknown
rename_listed=unknown
rename_ms=unknown
rename_previous_name=unknown
exit_agent_gone_ms=unknown
exit_adapter_gone_ms=unknown
session_sigterm_agent_gone_ms=unknown
session_sigterm_adapter_gone_ms=unknown
session_sigkill_agent_gone_ms=unknown
session_sigkill_adapter_gone_ms=unknown
mcp_disable_agent_gone_ms=unknown
mcp_disable_adapter_gone_ms=unknown

lc_write_summary() {
	[[ -d "$OUT" ]] || return 0
	{
		printf 'platform=%s\n' "$platform"
		printf 'kill_agent_gone_ms=%s\n' "$kill_agent_gone_ms"
		printf 'kill_send_result=%s\n' "$kill_send_result"
		printf 'kill_send_ms=%s\n' "$kill_send_ms"
		printf 'kill_restarted=%s\n' "$kill_restarted"
		printf 'kill_new_adapter_pid=%s\n' "$kill_new_adapter_pid"
		printf 'kill_agent_back=%s\n' "$kill_agent_back"
		printf 'rename_listed=%s\n' "$rename_listed"
		printf 'rename_ms=%s\n' "$rename_ms"
		printf 'rename_previous_name=%s\n' "$rename_previous_name"
		printf 'exit_agent_gone_ms=%s\n' "$exit_agent_gone_ms"
		printf 'exit_adapter_gone_ms=%s\n' "$exit_adapter_gone_ms"
		printf 'session_sigterm_agent_gone_ms=%s\n' "$session_sigterm_agent_gone_ms"
		printf 'session_sigterm_adapter_gone_ms=%s\n' "$session_sigterm_adapter_gone_ms"
		printf 'session_sigkill_agent_gone_ms=%s\n' "$session_sigkill_agent_gone_ms"
		printf 'session_sigkill_adapter_gone_ms=%s\n' "$session_sigkill_adapter_gone_ms"
		printf 'mcp_disable_agent_gone_ms=%s\n' "$mcp_disable_agent_gone_ms"
		printf 'mcp_disable_adapter_gone_ms=%s\n' "$mcp_disable_adapter_gone_ms"
	} >"$OUT/summary.txt"
}
rs_on_exit lc_write_summary

# lc_set_gone writes one ending's two keys, keeping the summary free of an
# associative array so the same script also runs on the bash macOS ships.
lc_set_gone() {
	case "$1" in
	exit)
		exit_agent_gone_ms="$2"
		exit_adapter_gone_ms="$3"
		;;
	session_sigterm)
		session_sigterm_agent_gone_ms="$2"
		session_sigterm_adapter_gone_ms="$3"
		;;
	session_sigkill)
		session_sigkill_agent_gone_ms="$2"
		session_sigkill_adapter_gone_ms="$3"
		;;
	mcp_disable)
		mcp_disable_agent_gone_ms="$2"
		mcp_disable_adapter_gone_ms="$3"
		;;
	esac
}

lc_pid_alive() {
	[[ -n "${1:-}" && "$1" != "0" ]] && kill -0 "$1" 2>/dev/null
}

# lc_cmdline_has confirms through rs_proc_cmdline that a recorded pid still
# names the process about to be signalled, so a recycled pid is never signalled.
lc_cmdline_has() {
	local pid="$1" needle="$2" cmd
	cmd="$(rs_proc_cmdline "$pid" 2>/dev/null || true)"
	[[ -n "$cmd" && "$cmd" == *"$needle"* ]]
}

lc_kill_window() {
	tmux -L "$TMUX_SERVER" kill-window -t "$1" 2>/dev/null || true
}

# lc_listed_entry prints one JSON object for the agent whose address starts with
# the session name, or nothing. rs_call exits non-zero on a tool error, so the
# reply is read whatever its status.
lc_listed_entry() {
	local name="$1" reply entry
	reply="$(rs_call "$SENDER" list_agents 2>/dev/null || true)"
	entry="$(printf '%s\n' "$reply" | jq -rc --arg name "$name" '
		(.text // "") | fromjson?
		| .agents[]?
		| select((.address // "") | (startswith($name + "@") or startswith($name + " [")))
	' 2>/dev/null | sed -n '1p')"
	[[ -n "$entry" ]] || return 1
	printf '%s\n' "$entry"
}

# lc_wait_session_pid waits for the session record that names the session
# process; the adapter runs as that process's direct child.
lc_wait_session_pid() {
	local name="$1" seconds="$2" deadline pid
	deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		pid="$(rs_session_pid_of "$name" 2>/dev/null || true)"
		if [[ -n "$pid" ]]; then
			printf '%s\n' "$pid"
			return 0
		fi
		sleep 0.2
	done
	return 1
}

# lc_wait_adapter_pid waits for the adapter process under a session pid and
# returns the first one. The caller confirms its command line again before a
# signal.
lc_wait_adapter_pid() {
	local session_pid="$1" seconds="$2" deadline pids first
	deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		pids="$(rs_adapter_pids "$session_pid" 2>/dev/null || true)"
		first="$(printf '%s\n' "$pids" | sed -n '1p')"
		if [[ -n "$first" ]]; then
			printf '%s\n' "$first"
			return 0
		fi
		sleep 0.2
	done
	return 1
}

# lc_new_adapter_pid prints an adapter pid under the session pid other than the
# one that was killed, or nothing.
lc_new_adapter_pid() {
	local session_pid="$1" old="$2" current candidate
	current="$(rs_adapter_pids "$session_pid" 2>/dev/null || true)"
	while IFS= read -r candidate; do
		if [[ -n "$candidate" && "$candidate" != "$old" ]]; then
			printf '%s\n' "$candidate"
			return 0
		fi
	done <<<"$current"
	return 1
}

# LC_SESSION_PID, LC_ADDRESS: the started step's record pid and listed address.
LC_SESSION_PID=""
LC_ADDRESS=""

# lc_start_session starts one ordinary session with its name in $WORK, waits for
# its composer and its session record, and waits for the sender to list it.
lc_start_session() {
	local name="$1"
	LC_SESSION_PID=""
	LC_ADDRESS=""
	rs_window "$name" claude --model haiku -n "$name" --permission-mode default
	if ! rs_wait_ready "$name" 60; then
		rs_snap "$name" "timeout-ready-$name.txt" 2>/dev/null || true
		rs_obs "$name: the input prompt did not appear within 60 s"
		return 1
	fi
	rs_obs_mode "$name"
	LC_SESSION_PID="$(lc_wait_session_pid "$name" 30 || true)"
	if [[ -z "$LC_SESSION_PID" ]]; then
		rs_obs "$name: no session record named $name appeared within 30 s"
		return 1
	fi
	LC_ADDRESS="$(rs_wait_agent "$SENDER" "$name" 30 || true)"
	if [[ -z "$LC_ADDRESS" || "$LC_ADDRESS" == timeout ]]; then
		LC_ADDRESS=""
		rs_obs "$name: the sender did not list $name within 30 s"
		return 1
	fi
	rs_obs "$name: session pid $LC_SESSION_PID listed as $LC_ADDRESS"
	return 0
}

lc_signal_session() {
	local key="$1" sig="$2"
	if [[ -z "$LC_SESSION_PID" ]]; then
		rs_obs "$key: the session pid is unknown; not signalling"
		return 1
	fi
	if ! lc_cmdline_has "$LC_SESSION_PID" claude; then
		rs_obs "$key: pid $LC_SESSION_PID does not name the session's claude process; not signalling"
		return 1
	fi
	kill -s "$sig" "$LC_SESSION_PID"
	rs_obs "$key: sent SIG$sig to the session's claude process pid $LC_SESSION_PID"
}

# lc_wait_pids_gone prints the milliseconds from since_ms until every pid has
# gone, or still-running when one is left at the 30 s bound.
lc_wait_pids_gone() {
	local seconds="$1" since_ms="$2"
	shift 2
	local deadline pid alive now
	deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		alive=0
		for pid in "$@"; do
			if lc_pid_alive "$pid"; then
				alive=1
			fi
		done
		if ((alive == 0)); then
			now="$(rs_now_ms)"
			printf '%s\n' "$((now - since_ms))"
			return 0
		fi
		sleep 0.2
	done
	printf 'still-running\n'
}

# lc_wait_rename waits for the new name in the sender's list. It reports the
# first listing's address, previous_name and elapsed milliseconds, with a
# verdict: yes when previous_name is the old name, listed-no-previous when the
# name is listed without it, no when it was never listed.
lc_wait_rename() {
	local name="$1" previous="$2" start_ms="$3" seconds="$4"
	local deadline entry address prev first_ms="" first_prev="" now
	deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		if entry="$(lc_listed_entry "$name")"; then
			address="$(printf '%s\n' "$entry" | jq -r '.address // empty')"
			prev="$(printf '%s\n' "$entry" | jq -r '.previous_name // empty')"
			now="$(rs_now_ms)"
			if [[ -z "$first_ms" ]]; then
				first_ms=$((now - start_ms))
				first_prev="$prev"
			fi
			if [[ "$prev" == "$previous" ]]; then
				printf '%s\t%s\t%s\tyes\n' "$address" "$prev" "$((now - start_ms))"
				return 0
			fi
		fi
		sleep 0.2
	done
	if [[ -n "$first_ms" ]]; then
		printf '\t%s\t%s\tlisted-no-previous\n' "$first_prev" "$first_ms"
	else
		printf '\t\ttimeout\tno\n'
	fi
	return 0
}

# lc_agent_back_check reports whether a restarted adapter put the agent back on
# the sender's list within 30 s.
lc_agent_back_check() {
	local name="$1" listed
	listed="$(rs_wait_agent "$SENDER" "$name" 30 || true)"
	if [[ -n "$listed" && "$listed" != timeout ]]; then
		kill_agent_back=yes
		rs_obs "kill: the agent is listed again as $listed"
	else
		kill_agent_back=no
		rs_obs "kill: the agent was not listed again within 30 s of the adapter restart"
	fi
}

# Step kill: SIGKILL the adapter while the session keeps running, see the agent
# leave, send to its old address, then watch 60 s idle and 60 s around one
# mcp__peer__list_agents tool call for a restarted adapter.
lc_kill_step() {
	local name='lc-kill' address session_pid adapter_pid
	local new_pid restarted deadline
	if ! lc_start_session "$name"; then
		rs_obs "kill: the session was not ready and listed; kill keys stay unknown"
		lc_kill_window "$name"
		return 0
	fi
	address="$LC_ADDRESS"
	session_pid="$LC_SESSION_PID"
	adapter_pid="$(lc_wait_adapter_pid "$session_pid" 30 || true)"
	if [[ -z "$adapter_pid" ]]; then
		rs_obs "kill: no mcp --agent-type claude-code process under session pid $session_pid within 30 s; not signalling"
		lc_kill_window "$name"
		return 0
	fi
	if ! lc_cmdline_has "$adapter_pid" 'mcp --agent-type claude-code'; then
		rs_obs "kill: pid $adapter_pid no longer names the adapter process; not signalling"
		lc_kill_window "$name"
		return 0
	fi
	kill -KILL "$adapter_pid"
	rs_obs "kill: sent SIGKILL to adapter pid $adapter_pid; session pid $session_pid kept running"

	kill_agent_gone_ms="$(rs_wait_agent_gone "$SENDER" "$address" 30)"
	rs_obs "kill: the agent left the sender's list after $kill_agent_gone_ms"

	local send_start send_end
	send_start="$(rs_now_ms)"
	kill_send_result="$(rs_send "$SENDER" "$address" "lifecycle kill after adapter SIGKILL in $name" kill-send.json)"
	send_end="$(rs_now_ms)"
	kill_send_ms=$((send_end - send_start))
	rs_obs "kill: send to the removed address returned $kill_send_result after $kill_send_ms ms"

	restarted=no
	new_pid=none
	deadline=$((SECONDS + 60))
	while ((SECONDS < deadline)); do
		new_pid="$(lc_new_adapter_pid "$session_pid" "$adapter_pid" || true)"
		if [[ -n "$new_pid" ]]; then
			restarted=idle
			break
		fi
		if ! lc_pid_alive "$session_pid"; then
			restarted=unknown
			rs_obs "kill: the session process died during the idle wait; restart is unknown"
			break
		fi
		sleep 0.5
	done
	if [[ "$restarted" == idle ]]; then
		rs_obs "kill: a new adapter pid $new_pid started within 60 s while the session was idle"
	elif [[ "$restarted" == no ]]; then
		rs_obs "kill: no new adapter process within 60 s while the session was idle"
	fi
	if [[ "$restarted" == idle ]]; then
		lc_agent_back_check "$name"
	fi

	local prompt='Call the mcp__peer__list_agents tool once, then reply done.'
	if rs_send_prompt "$name" "$prompt" 'Call the mcp__peer__list_agents tool' 60; then
		if ! rs_wait_turn_idle "$name" 120; then
			rs_obs "kill: the list_agents turn did not go idle within 120 s"
		fi
	else
		rs_obs "kill: the list_agents prompt was not submitted"
	fi

	if [[ "$restarted" == no ]]; then
		deadline=$((SECONDS + 60))
		while ((SECONDS < deadline)); do
			new_pid="$(lc_new_adapter_pid "$session_pid" "$adapter_pid" || true)"
			if [[ -n "$new_pid" ]]; then
				restarted=on-tool-call
				break
			fi
			if ! lc_pid_alive "$session_pid"; then
				restarted=unknown
				rs_obs "kill: the session process died during the tool-call wait; restart is unknown"
				break
			fi
			sleep 0.5
		done
		if [[ "$restarted" == on-tool-call ]]; then
			rs_obs "kill: a new adapter pid $new_pid started within 60 s after the list_agents call"
			lc_agent_back_check "$name"
		fi
	fi
	kill_restarted="$restarted"
	kill_new_adapter_pid="$new_pid"
	if [[ "$restarted" == no ]]; then
		kill_agent_back=no
	elif [[ "$restarted" == unknown ]]; then
		kill_agent_back=unknown
	fi
	lc_kill_window "$name"
}

lc_rename_step() {
	local name="$RENAME_FROM" start_ms row
	if ! lc_start_session "$name"; then
		rs_obs "rename: the session was not ready and listed; rename keys stay unknown"
		lc_kill_window "$name"
		return 0
	fi
	name="$RENAME_FROM"
	start_ms="$(rs_now_ms)"
	rs_keys "$name" "/rename $RENAME_TO" Enter
	row="$(lc_wait_rename "$RENAME_TO" "$RENAME_FROM" "$start_ms" 30)"
	IFS=$'\t' read -r _ rename_previous_name rename_ms rename_listed <<<"$row"
	if [[ "$rename_listed" == no ]]; then
		rename_previous_name=absent
	elif [[ -z "$rename_previous_name" ]]; then
		rename_previous_name='<empty>'
	fi
	if [[ "$rename_listed" == yes ]]; then
		rs_obs "rename: $RENAME_TO listed with previous_name $rename_previous_name after $rename_ms ms"
	else
		rs_obs "rename: the new name was not listed with the old one as previous_name within 30 s ($rename_listed)"
	fi
	lc_kill_window "$name"
}

# lc_run_ending starts one fresh session, sends one ending, then measures over
# 30 s the agent's removal and the end of the adapter processes seen before it.
lc_run_ending() {
	local key="$1" name="$2" action="$3"
	local session_pid address action_ms gone gone_ms
	local pids="" pid
	lc_set_gone "$key" unknown unknown
	if ! lc_start_session "$name"; then
		rs_obs "$key: the session was not ready and listed; keys stay unknown"
		lc_kill_window "$name"
		return 0
	fi
	session_pid="$LC_SESSION_PID"
	address="$LC_ADDRESS"
	if ! pid="$(lc_wait_adapter_pid "$session_pid" 30)"; then
		rs_obs "$key: no adapter process under session pid $session_pid within 30 s; the adapter's end is unknown"
	fi
	pids=()
	while IFS= read -r pid; do
		if [[ -n "$pid" ]]; then
			pids+=("$pid")
		fi
	done < <(rs_adapter_pids "$session_pid" 2>/dev/null || true)
	action_ms="$(rs_now_ms)"
	case "$action" in
	exit)
		rs_keys "$name" '/exit' Enter
		;;
	sigterm)
		if ! lc_signal_session "$key" TERM; then
			lc_kill_window "$name"
			return 0
		fi
		;;
	sigkill)
		if ! lc_signal_session "$key" KILL; then
			lc_kill_window "$name"
			return 0
		fi
		;;
	disable)
		rs_keys "$name" '/mcp disable peer' Enter
		;;
	esac
	gone="$(rs_wait_agent_gone "$SENDER" "$address" 30)"
	if ((${#pids[@]} > 0)); then
		gone_ms="$(lc_wait_pids_gone 30 "$action_ms" "${pids[@]}")"
	else
		gone_ms=unknown
	fi
	lc_set_gone "$key" "$gone" "$gone_ms"
	rs_snap "$name" "pane-$key-end.txt" 2>/dev/null || true
	rs_obs "$key: agent gone $gone; adapter gone $gone_ms"
	lc_kill_window "$name"
}

if ! rs_start_broker; then
	exit 1
fi
rs_tmux_start
if ! rs_agent "$SENDER"; then
	rs_obs "the sender $SENDER did not start"
	exit 1
fi

lc_kill_step
lc_rename_step
lc_run_ending exit lc-exit exit
lc_run_ending session_sigterm lc-sigterm sigterm
lc_run_ending session_sigkill lc-sigkill sigkill
lc_run_ending mcp_disable lc-disable disable

# The kill step's list_agents prompt is this probe's only model prompt; without
# it the restart-on-tool-call answer could not have been observed.
rs_require_model_turn 'Call the mcp__peer__list_agents tool once' 1
