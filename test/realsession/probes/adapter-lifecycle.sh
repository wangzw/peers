#!/usr/bin/env bash
# adapter-lifecycle asks what Claude Code does to an MCP server it started, and
# what the server observes when it is stopped or its session is renamed: whether
# Claude Code restarts a server killed with SIGKILL (while idle or only on the
# next tool call), whether the server sees a rename, and which event (record
# removal, a signal, the end of standard input) reaches it when the session
# exits, receives SIGTERM or SIGKILL, or the server is disabled in /mcp.
#
# It writes these keys to summary.txt: kill_restarted, kill_new_pid and
# kill_tool_call_result; rename_seen, rename_ms and rename_name; and, for each
# ending P in exit, session_sigterm, session_sigkill and mcp_disable, the keys
# <P>_events, <P>_record_removed and <P>_stub_gone_ms.
#
# Linux only: the probe is registered in the Linux job only. It reads
# /proc/<pid>/cmdline before signalling a recorded pid, and converts the
# stand-in's timestamps with GNU date -d; no step runs on macOS.
#
# shellcheck source-path=SCRIPTDIR
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

mkdir -p "$OUT"

if [[ "$(uname -s)" != Linux ]]; then
	rs_obs "this probe runs only on Linux"
	exit 1
fi

rs_tmux_start

kill_restarted=unknown
kill_new_pid=none
kill_tool_call_result=unknown
rename_seen=unknown
rename_ms=not-observed
rename_name=not-observed

declare -A lc_events=()
declare -A lc_record_removed=()
declare -A lc_stub_gone=()

lc_stub_pids=()
lc_stub_pid=""
lc_claude_pid=""
lc_record_pid=""
lc_record_file=""
lc_record_existed=unknown
lc_log=""
lc_action_ns=0
lc_strict_args=()

lc_write_summary() {
	local key
	{
		printf 'kill_restarted=%s\n' "$kill_restarted"
		printf 'kill_new_pid=%s\n' "$kill_new_pid"
		printf 'kill_tool_call_result=%s\n' "$kill_tool_call_result"
		printf 'rename_seen=%s\n' "$rename_seen"
		printf 'rename_ms=%s\n' "$rename_ms"
		printf 'rename_name=%s\n' "$rename_name"
		for key in exit session_sigterm session_sigkill mcp_disable; do
			printf '%s_events=%s\n' "$key" "${lc_events[$key]:-unknown}"
			printf '%s_record_removed=%s\n' "$key" "${lc_record_removed[$key]:-unknown}"
			printf '%s_stub_gone_ms=%s\n' "$key" "${lc_stub_gone[$key]:-unknown}"
		done
	} >"$OUT/summary.txt"
	return 0
}

# lc_cleanup_stubs ends every stand-in this probe started, but only after
# checking that the pid still names an inboxstub process, so a recycled pid is
# never signalled.
lc_cleanup_stubs() {
	local pid cmd
	for pid in "${lc_stub_pids[@]}"; do
		[[ -n "$pid" ]] || continue
		cmd="$(tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null || true)"
		case "$cmd" in
		*inboxstub*) kill -KILL "$pid" 2>/dev/null || true ;;
		esac
	done
	return 0
}

lc_jq_lines() {
	local log="$1" filter="$2"
	[[ -f "$log" ]] || return 0
	jq -Rr "$filter" "$log" 2>/dev/null || true
}

lc_event_rows() {
	lc_jq_lines "$1" 'fromjson? | select(.event != null) | [.event, (.t // ""), ((.pid // 0) | tostring), (.sig // "")] | @tsv'
}

lc_record_rows() {
	lc_jq_lines "$1" 'fromjson? | select(.event == "record") | [(.t // ""), ((.record_pid // 0) | tostring), (.name // "")] | @tsv'
}

lc_count_events() {
	lc_event_rows "$1" | awk -F'\t' -v want="$2" '$1 == want { n++ } END { print n + 0 }'
}

lc_wait_start() {
	local log="$1" want="$2" seconds="$3" n
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		n="$(lc_count_events "$log" start)"
		if ((n >= want)); then
			return 0
		fi
		sleep 0.2
	done
	n="$(lc_count_events "$log" start)"
	((n >= want))
}

lc_start_pid() {
	lc_event_rows "$1" | awk -F'\t' '$1 == "start" { print $3; exit }'
}

lc_new_start_pid() {
	lc_event_rows "$1" | awk -F'\t' -v old="$2" '$1 == "start" && $3 != old { print $3; exit }'
}

lc_wait_new_start_pid() {
	local log="$1" old="$2" seconds="$3" pid
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		pid="$(lc_new_start_pid "$log" "$old")"
		if [[ -n "$pid" ]]; then
			printf '%s\n' "$pid"
			return 0
		fi
		sleep 0.2
	done
	return 1
}

lc_last_record_pid() {
	lc_record_rows "$1" | awk -F'\t' 'NR > 0 { pid = $2 } END { if (NR > 0) print pid }'
}

lc_last_record_name() {
	lc_record_rows "$1" | awk -F'\t' 'NR > 0 { name = $3 } END { if (NR > 0) print name }'
}

# lc_registry_name prints the name in a session record file, or nothing when the
# file is gone or unreadable.
lc_registry_name() {
	local file="$1"
	[[ -e "$file" ]] || return 1
	jq -r '.name // ""' "$file" 2>/dev/null
}

lc_wait_record() {
	local log="$1" seconds="$2" pid
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		pid="$(lc_last_record_pid "$log")"
		if [[ -n "$pid" ]]; then
			return 0
		fi
		sleep 0.2
	done
	pid="$(lc_last_record_pid "$log")"
	[[ -n "$pid" ]]
}

lc_epoch_ns() {
	local ns
	ns="$(date -d "$1" +%s%N 2>/dev/null)" || return 1
	printf '%s\n' "$ns"
}

# lc_events_report prints the stand-in's events at or after the action in order,
# as name+ms comma-separated, with a signal written signal:<name>+ms, or none
# when nothing followed the action.
lc_events_report() {
	local log="$1" action_ns="$2" event t pid sig ev_ns out=""
	while IFS=$'\t' read -r event t pid sig; do
		[[ -n "$event" ]] || continue
		if ! ev_ns="$(lc_epoch_ns "$t")"; then
			continue
		fi
		if ((ev_ns >= action_ns)); then
			if [[ -n "$sig" ]]; then
				out+="${event}:${sig}+$(((ev_ns - action_ns) / 1000000)),"
			else
				out+="${event}+$(((ev_ns - action_ns) / 1000000)),"
			fi
		fi
	done < <(lc_event_rows "$log")
	if [[ -z "$out" ]]; then
		printf 'none\n'
	else
		printf '%s\n' "${out%,}"
	fi
}

# lc_record_named_after prints the first record event at or after the action
# whose name is want, as name<TAB>epoch-ns, or nothing. Scanning for the wanted
# name, not just the next record event, keeps a status change that arrives
# first from hiding the rename behind it.
lc_record_named_after() {
	local log="$1" action_ns="$2" want="$3" t pid name ev_ns
	while IFS=$'\t' read -r t pid name; do
		if ! ev_ns="$(lc_epoch_ns "$t")"; then
			continue
		fi
		if ((ev_ns >= action_ns)) && [[ "$name" == "$want" ]]; then
			printf '%s\t%s\n' "$name" "$ev_ns"
			return 0
		fi
	done < <(lc_record_rows "$log")
	return 1
}

lc_pane_pid() {
	tmux -L "$TMUX_SERVER" list-panes -t "$1" -F '#{pane_pid}' 2>/dev/null | sed -n '1p'
}

# lc_ping_result reports the ping outcome from the raw transcript: pong when a
# tool result carried it, error when a tool result was flagged as an error, and
# no-call when the model never reached the tool. Unknown means no transcript
# could be read.
lc_ping_result() {
	local src text pong=no errored=no
	if [[ ! -d "$R/cfg/projects" ]]; then
		printf 'unknown\n'
		return 0
	fi
	while IFS= read -r -d '' src; do
		text="$(jq -Rr '
			fromjson?
			| select(.type == "user")
			| (.message.content? // empty)
			| if type == "array" then .[] else empty end
			| select(type == "object" and .type == "tool_result")
			| ((.content // "")
				| if type == "string" then .
				  elif type == "array" then [.[] | (.text // "")] | join("\n")
				  else "" end)
		' "$src" 2>/dev/null || true)"
		if [[ "$text" == *pong* ]]; then
			pong=yes
		fi
		text="$(jq -Rr '
			fromjson?
			| select(.type == "user")
			| (.message.content? // empty)
			| if type == "array" then .[] else empty end
			| select(type == "object" and .type == "tool_result" and .is_error == true)
			| "error"
		' "$src" 2>/dev/null || true)"
		if [[ -n "$text" ]]; then
			errored=yes
		fi
	done < <(find "$R/cfg/projects" -type f -name '*.jsonl' -print0 2>/dev/null)
	if [[ "$pong" == yes ]]; then
		printf 'pong\n'
	elif [[ "$errored" == yes ]]; then
		printf 'error\n'
	else
		printf 'no-call\n'
	fi
}

# lc_start_session starts one ordinary session with its own stand-in log and
# control socket and waits for the composer, the stand-in's start event and its
# first record event. The globals it fills describe the session the caller acts
# on.
lc_start_session() {
	local name="$1" log="$2" ctl="$3" cfg="$4"
	lc_log="$log"
	lc_stub_pid=""
	lc_claude_pid=""
	lc_record_pid=""
	lc_record_file=""
	lc_record_existed=unknown
	rm -f "$log" "$ctl"
	jq -n --arg bin "$R/bin/rsprobe" --arg log "$log" --arg ctl "$ctl" \
		'{mcpServers: {standin: {command: $bin, args: ["inboxstub", "--log", $log, "--ctl", $ctl]}}}' \
		>"$cfg"
	rs_window "$name" claude --model haiku -n "$name" \
		--permission-mode default --allowedTools mcp__standin__ping \
		--mcp-config "$cfg" "${lc_strict_args[@]}"
	if ! rs_wait_ready "$name" 60; then
		rs_snap "$name" "timeout-ready-$name.txt"
		rs_obs "$name: the input prompt did not appear within 60 s"
		return 1
	fi
	rs_obs_mode "$name"
	if ! lc_wait_start "$log" 1 30; then
		rs_snap "$name" "timeout-stub-$name.txt"
		rs_obs "$name: the inboxstub start event did not appear within 30 s"
		return 1
	fi
	lc_stub_pid="$(lc_start_pid "$log")"
	lc_claude_pid="$(lc_pane_pid "$name")"
	lc_stub_pids+=("$lc_stub_pid")
	rs_obs "$name: inboxstub started pid=${lc_stub_pid:-missing} claude_pane_pid=${lc_claude_pid:-missing}"
	if lc_wait_record "$log" 30; then
		lc_record_pid="$(lc_last_record_pid "$log")"
		rs_obs "$name: the stand-in recorded session pid $lc_record_pid name $(lc_last_record_name "$log")"
	else
		rs_obs "$name: the stand-in logged no record event within 30 s"
	fi
	if [[ -n "$lc_record_pid" ]]; then
		lc_record_file="$R/cfg/sessions/$lc_record_pid.json"
	else
		lc_record_file="$R/cfg/sessions/${lc_claude_pid}.json"
	fi
	lc_record_existed=no
	if [[ -e "$lc_record_file" ]]; then
		lc_record_existed=yes
	fi
	rs_obs "$name: session record $lc_record_file exists before the step: $lc_record_existed"
}

lc_pid_alive() {
	local pid="$1"
	[[ -n "$pid" && "$pid" != "0" ]] || return 1
	kill -0 "$pid" 2>/dev/null
}

# lc_record_ending watches 30 s after the action: it notes when the stand-in
# process disappeared, then reads the events that followed the action and
# whether the session record file was removed.
lc_record_ending() {
	local key="$1" log="$2" action_ns="$3" stub_pid="$4" record_file="$5" record_existed="$6"
	local deadline gone=still-running now_ns
	deadline=$((SECONDS + 30))
	while ((SECONDS < deadline)); do
		if [[ "$gone" == still-running ]] && ! lc_pid_alive "$stub_pid"; then
			now_ns="$(date +%s%N)"
			gone=$(((now_ns - action_ns) / 1000000))
			rs_obs "$key: inboxstub pid $stub_pid ceased to exist ${gone} ms after the action"
		fi
		sleep 0.05
	done
	if [[ "$gone" == still-running ]]; then
		rs_obs "$key: inboxstub pid $stub_pid was still running when the 30 s wait ended"
	fi
	lc_stub_gone[$key]="$gone"
	lc_events[$key]="$(lc_events_report "$log" "$action_ns")"
	if [[ "$record_existed" != yes ]]; then
		lc_record_removed[$key]=unknown
	elif [[ -e "$record_file" ]]; then
		lc_record_removed[$key]=no
	else
		lc_record_removed[$key]=yes
	fi
	rs_obs "$key: events after the action: ${lc_events[$key]}"
	rs_obs "$key: record file existed before=$record_existed removed=${lc_record_removed[$key]}"
}

lc_ending_action() {
	local key="$1" window="$2"
	case "$key" in
	exit)
		lc_action_ns="$(date +%s%N)"
		rs_keys "$window" '/exit' Enter
		;;
	session_sigterm)
		if [[ -z "$lc_claude_pid" ]]; then
			rs_obs "$key: the session's claude pid was not found"
			return 1
		fi
		lc_action_ns="$(date +%s%N)"
		kill -TERM "$lc_claude_pid"
		;;
	session_sigkill)
		if [[ -z "$lc_claude_pid" ]]; then
			rs_obs "$key: the session's claude pid was not found"
			return 1
		fi
		lc_action_ns="$(date +%s%N)"
		kill -KILL "$lc_claude_pid"
		;;
	mcp_disable)
		lc_action_ns="$(date +%s%N)"
		rs_keys "$window" '/mcp disable standin' Enter
		;;
	esac
	rs_obs "$key: action sent against session pid ${lc_claude_pid:-unknown}"
}

# lc_ending_confirmed reports whether an ending action is independently seen to
# have taken effect: the session process is gone for the exit and signal
# endings, and the stand-in saw a signal, the end of standard input or its
# record disappear (or the process died) for /mcp disable.
lc_ending_confirmed() {
	local key="$1" gone="${lc_stub_gone[$1]}" events="${lc_events[$1]}"
	case "$key" in
	exit | session_sigterm | session_sigkill)
		[[ -n "$lc_claude_pid" ]] && ! lc_pid_alive "$lc_claude_pid"
		;;
	mcp_disable)
		if [[ -n "$gone" && "$gone" != still-running ]]; then
			return 0
		fi
		case ",$events," in
		*,signal:* | *,signal+* | *,stdin_eof+* | *,record_gone+*) return 0 ;;
		esac
		return 1
		;;
	*)
		return 1
		;;
	esac
}

lc_run_ending() {
	local key="$1" window="$2" log="$3" ctl="$4" cfg="$5"
	local stub_pid record_file record_existed
	lc_start_session "$window" "$log" "$ctl" "$cfg" || exit 1
	stub_pid="$lc_stub_pid"
	record_file="$lc_record_file"
	record_existed="$lc_record_existed"
	if ! lc_ending_action "$key" "$window"; then
		lc_events[$key]=unknown
		lc_record_removed[$key]=unknown
		lc_stub_gone[$key]=unknown
		rs_obs "$key: the action was not sent; recorded as unknown"
	else
		lc_record_ending "$key" "$log" "$lc_action_ns" "$stub_pid" "$record_file" "$record_existed"
		if ! lc_ending_confirmed "$key"; then
			lc_events[$key]=unknown
			lc_record_removed[$key]=unknown
			lc_stub_gone[$key]=unknown
			rs_obs "$key: the action was not independently confirmed to take effect; recorded as unknown"
		fi
	fi
	tmux -L "$TMUX_SERVER" kill-window -t "$window" 2>/dev/null || true
}

rs_on_exit lc_write_summary
rs_on_exit lc_cleanup_stubs

# --strict-mcp-config keeps the user-level peer server out of each session so
# only the stand-in is loaded; it is used only when this Claude Code build
# accepts it, and the refusal is recorded.
if "$R/bin/claude" --strict-mcp-config --version >/dev/null 2>&1; then
	lc_strict_args=(--strict-mcp-config)
	rs_obs "Claude Code accepted --strict-mcp-config"
else
	rs_obs "Claude Code refused --strict-mcp-config; the stand-in is loaded without it"
fi

# Step kill: a SIGKILLed stand-in, watched while the session stays idle and then
# around one tool call, answers whether Claude Code restarts it and on which
# signal.
lc_start_session lc-kill "$OUT/step-kill.inboxstub.jsonl" "$WORK/lc-kill.ctl.sock" "$OUT/step-kill.mcp.json" || exit 1
kill_log="$lc_log"
kill_stub="$lc_stub_pid"
kill -KILL "$kill_stub"
rs_obs "step kill: sent SIGKILL to inboxstub pid $kill_stub"

idle_pid="$(lc_wait_new_start_pid "$kill_log" "$kill_stub" 60 || true)"
if [[ -n "$idle_pid" ]]; then
	kill_restarted=idle
	kill_new_pid="$idle_pid"
	lc_stub_pids+=("$idle_pid")
	rs_obs "step kill: a new inboxstub pid $idle_pid started within 60 s while the session was idle"
else
	rs_obs "step kill: no new inboxstub start event within 60 s while the session was idle"
fi

kill_prompt='Call the mcp__standin__ping tool once, then reply done.'
if ! rs_send_prompt lc-kill "$kill_prompt" 'Call the mcp__standin__ping tool' 60; then
	rs_snap lc-kill step-kill-prompt.txt
	rs_obs "step kill: the ping prompt was not submitted"
	exit 1
fi
rs_obs "step kill: asked the session to call the stand-in's ping"

if [[ "$kill_restarted" == unknown ]]; then
	call_pid="$(lc_wait_new_start_pid "$kill_log" "$kill_stub" 60 || true)"
	if [[ -n "$call_pid" ]]; then
		kill_restarted=on-tool-call
		kill_new_pid="$call_pid"
		lc_stub_pids+=("$call_pid")
		rs_obs "step kill: a new inboxstub pid $call_pid started within 60 s after the ping prompt"
	fi
else
	rs_obs "step kill: the stand-in had already restarted while idle, so no further restart was awaited"
fi

if ! rs_wait_turn_idle lc-kill 60; then
	rs_obs "step kill: the turn did not go idle within 60 s"
fi
kill_tool_call_result="$(lc_ping_result)"
rs_obs "step kill: the ping tool result is $kill_tool_call_result"

# A missing restarted process is a no only when the ping prompt actually
# reached the tool; without a tool call the session never asked for one.
if [[ "$kill_restarted" == on-tool-call ]]; then
	rs_obs "step kill: the stand-in restarted on the tool call"
elif [[ "$kill_restarted" == idle ]]; then
	rs_obs "step kill: the stand-in had already restarted while idle"
elif [[ "$kill_tool_call_result" == pong || "$kill_tool_call_result" == error ]]; then
	kill_restarted=no
	rs_obs "step kill: no new inboxstub start event within 60 s after a ping that reached the stand-in, recorded as no"
else
	kill_restarted=unknown
	rs_obs "step kill: no new inboxstub start event within 60 s, but the ping reached no tool call ($kill_tool_call_result), so restart is unknown"
fi
rs_keys lc-kill '/mcp' Enter
sleep 2
rs_snap lc-kill mcp-after-kill.txt
rs_keys lc-kill Escape
tmux -L "$TMUX_SERVER" kill-window -t lc-kill 2>/dev/null || true

# Step rename: a fresh session is renamed. The registry record itself must take
# the new name before the stand-in's record events can say whether it saw the
# rename; without that the action is unconfirmed and the answer is unknown.
lc_start_session lc-ren "$OUT/step-rename.inboxstub.jsonl" "$WORK/lc-ren.ctl.sock" "$OUT/step-rename.mcp.json" || exit 1
rename_log="$lc_log"
rename_record="$lc_record_file"
rs_obs "step rename: the stand-in first recorded name $(lc_last_record_name "$rename_log")"
rename_action_ns="$(date +%s%N)"
rs_keys lc-ren '/rename lc-renamed' Enter
rs_obs "step rename: sent /rename lc-renamed"
rename_confirmed=no
rename_confirm_deadline=$((SECONDS + 30))
while ((SECONDS < rename_confirm_deadline)); do
	if [[ "$(lc_registry_name "$rename_record")" == lc-renamed ]]; then
		rename_confirmed=yes
		break
	fi
	sleep 0.2
done
if [[ "$rename_confirmed" != yes ]]; then
	rs_obs "step rename: the registry record did not take the new name within 30 s; /rename is not confirmed, recorded as unknown"
else
	rename_deadline=$((SECONDS + 30))
	while ((SECONDS < rename_deadline)); do
		if rename_row="$(lc_record_named_after "$rename_log" "$rename_action_ns" lc-renamed)"; then
			rename_name="${rename_row%%$'\t'*}"
			rename_event_ns="${rename_row##*$'\t'}"
			rename_seen=yes
			rename_ms=$(((rename_event_ns - rename_action_ns) / 1000000))
			break
		fi
		sleep 0.2
	done
	if [[ "$rename_seen" == yes ]]; then
		rs_obs "step rename: a record event with name lc-renamed arrived ${rename_ms} ms after /rename"
	else
		rename_seen=no
		rename_ms=not-observed
		rename_name=not-observed
		rs_obs "step rename: the registry took the new name, but no record event with it arrived within 30 s, recorded as no"
	fi
fi
rs_obs "step rename: the last record event name is $(lc_last_record_name "$rename_log")"
tmux -L "$TMUX_SERVER" kill-window -t lc-ren 2>/dev/null || true

# The four endings, each in a fresh session with its own stand-in log.
lc_run_ending exit lc-exit "$OUT/step-exit.inboxstub.jsonl" "$WORK/lc-exit.ctl.sock" "$OUT/step-exit.mcp.json"
lc_run_ending session_sigterm lc-term "$OUT/step-sigterm.inboxstub.jsonl" "$WORK/lc-term.ctl.sock" "$OUT/step-sigterm.mcp.json"
lc_run_ending session_sigkill lc-kill9 "$OUT/step-sigkill.inboxstub.jsonl" "$WORK/lc-kill9.ctl.sock" "$OUT/step-sigkill.mcp.json"
lc_run_ending mcp_disable lc-dis "$OUT/step-disable.inboxstub.jsonl" "$WORK/lc-dis.ctl.sock" "$OUT/step-disable.mcp.json"

# The ping prompt is this probe's only model prompt; without it the run could
# have measured nothing from the model's side.
rs_require_model_turn 'Call the mcp__standin__ping tool once' 1
