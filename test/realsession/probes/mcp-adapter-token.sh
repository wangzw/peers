#!/usr/bin/env bash
# shellcheck source-path=SCRIPTDIR
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

# Question: does the MCP adapter present the child token exactly when its
# environment holds one? Four fresh sessions, each started with
# --strict-mcp-config and an --mcp-config file from rs_adapter_mcp_config,
# receive one message from a Broker sender: a --dangerously-skip-permissions
# session and a headless --dangerously-skip-permissions session, each once with
# the adapter's environment holding CLAUDE_CODE_MESSAGING_TOKEN ("with") and
# once without it ("without"). These are the kinds in which a writer the
# session does not recognise is held or dropped, so the token's effect would
# show. A "with" adapter should present the token on the auth line and its
# write should be delivered; a "without" adapter should present none and its
# write should still be delivered.
#
# Output ($OUT/summary.txt):
#   platform
#   {bypass,headless_bp}_{with,without}_adapter_parent_is_session
#   {bypass,headless_bp}_{with,without}_env_token       Linux only
#   {bypass,headless_bp}_{with,without}_auth            Linux only
#   {bypass,headless_bp}_{with,without}_delivered
#   {bypass,headless_bp}_{with,without}_dialog          n/a for headless
#   {bypass,headless_bp}_{with,without}_origin_is_adapter
#   {bypass,headless_bp}_{with,without}_send_result
#   token_in_broker_dir, token_in_session_dirs          Linux only
#   subagent_server_started             yes, no, or unknown
#   subagent_server_token_present       yes, no, or unknown
#   {external,deep}_{with,no}_token_delivered
#                                       yes, no, or unknown
#   {external,deep}_{with,no}_token_dialog
#                                       yes, no, or unknown
#   {external,deep}_with_token_origin_is_writer
#                                       yes, no, or unknown
#   {external,deep}_{with,no}_token_depth
#                                       the process-tree depth the writer was
#                                       placed at, or unknown
#   external_copied_token_env           present, absent, or unknown
#   external_copied_token_{delivered,dialog}
#                                       yes, no, or unknown
#   external_copied_token_origin_is_writer
#                                       yes, no, or unknown
#   external_copied_token_depth         0, or unknown
#   external_with_token_*               n/a-macos: macOS gives no way to read
#                                       the adapter's child token out of its
#                                       environment
#
# The writer cases write straight into the session's inbox socket with rsprobe
# sendframe, outside the Broker: an external writer started by this script sits
# outside the session's process tree, and a deep writer is the innermost of 35
# recursive shells under a Bash tool call, beyond the ancestry a session
# verifies. Each case starts a fresh session; the recorded turn's origin pid is
# compared with the writer's own pid. A held case shows the handshake dialog
# instead. The copied-token case works on both platforms: a session child
# writes the child token into a 0700 directory outside the evidence, a writer
# started by this script presents it, and the file is removed after the case.
#
# Linux only: env_token reads /proc through rs_proc_var_present; auth and the
# token scans come from the launcher's strace tracing the adapter pid and rsprobe
# authwitness, whose scans cover $OUT, the Broker's data directory, $R/home and
# $R/cfg. On macOS these keys are written n/a-macos. A token found under $OUT
# fails the run and removes the evidence, as #37's token rule requires.
#
# The trace file holds the child token and the message, so it lives in a fresh
# 0700 mktemp directory under $R outside $OUT, $R/cfg, $R/home and $WORK. Each
# case's traces are removed after its witness, and any case directory still
# present is removed on every exit path.

case "$(uname -s)" in
Linux) platform=linux ;;
Darwin) platform=macos ;;
*) platform=other ;;
esac
is_linux=no
if [[ "$platform" == linux ]]; then
	is_linux=yes
fi

SENDER=token-sender
READY_WAIT=45
SOCKET_WAIT=30
LIST_WAIT=30
SEND_WAIT=60
ATTACH_WAIT=10
HANDSHAKE_TITLE='Held message from another session'

CASES=(bypass_with bypass_without headless_bp_with headless_bp_without)

declare -A PARENT=() ENV_TOKEN=() AUTH=() DELIVERED=() DIALOG=() ORIGIN=() SEND_RESULT=()
for c in "${CASES[@]}"; do
	PARENT[$c]=unknown
	ENV_TOKEN[$c]=unknown
	AUTH[$c]=unknown
	DELIVERED[$c]=unknown
	ORIGIN[$c]=unknown
	SEND_RESULT[$c]=unknown
	case "$c" in
	headless_bp_*) DIALOG[$c]=n/a ;;
	*) DIALOG[$c]=unknown ;;
	esac
done

# The token scans aggregate over the "with" cases only.
scan_seen=0
broker_scan_found=0
session_scan_found=0

# The second-server and writer answers start unknown and are filled by their
# steps; a step that cannot be driven leaves them unknown with the reason in
# observations.txt.
subagent_server_started=unknown
subagent_server_token_present=unknown
external_with_token_delivered=unknown
external_with_token_dialog=unknown
external_with_token_origin_is_writer=unknown
external_with_token_depth=unknown
external_no_token_delivered=unknown
external_no_token_dialog=unknown
external_no_token_depth=unknown
external_copied_token_env=unknown
external_copied_token_delivered=unknown
external_copied_token_dialog=unknown
external_copied_token_origin_is_writer=unknown
external_copied_token_depth=unknown
deep_with_token_delivered=unknown
deep_with_token_dialog=unknown
deep_with_token_origin_is_writer=unknown
deep_with_token_depth=unknown
deep_no_token_delivered=unknown
deep_no_token_dialog=unknown
deep_no_token_depth=unknown

if [[ "$is_linux" != yes ]]; then
	for c in "${CASES[@]}"; do
		ENV_TOKEN[$c]=n/a-macos
		AUTH[$c]=n/a-macos
	done
	external_with_token_delivered=n/a-macos
	external_with_token_dialog=n/a-macos
	external_with_token_origin_is_writer=n/a-macos
	external_with_token_depth=n/a-macos
fi

# write_summary runs on every exit path, so a run that stops early still
# reports each key.
write_summary() {
	[[ -d "$OUT" ]] || return 0
	local broker session
	if [[ "$is_linux" == yes ]]; then
		if ((scan_seen == 1)); then
			broker=absent
			session=absent
			if ((broker_scan_found == 1)); then
				broker=found
			fi
			if ((session_scan_found == 1)); then
				session=found
			fi
		else
			broker=unknown
			session=unknown
		fi
	else
		broker=n/a-macos
		session=n/a-macos
	fi
	{
		printf 'platform=%s\n' "$platform"
		for c in "${CASES[@]}"; do
			printf '%s_adapter_parent_is_session=%s\n' "$c" "${PARENT[$c]}"
			printf '%s_env_token=%s\n' "$c" "${ENV_TOKEN[$c]}"
			printf '%s_auth=%s\n' "$c" "${AUTH[$c]}"
			printf '%s_delivered=%s\n' "$c" "${DELIVERED[$c]}"
			printf '%s_dialog=%s\n' "$c" "${DIALOG[$c]}"
			printf '%s_origin_is_adapter=%s\n' "$c" "${ORIGIN[$c]}"
			printf '%s_send_result=%s\n' "$c" "${SEND_RESULT[$c]}"
		done
		printf 'token_in_broker_dir=%s\n' "$broker"
		printf 'token_in_session_dirs=%s\n' "$session"
		printf 'subagent_server_started=%s\n' "$subagent_server_started"
		printf 'subagent_server_token_present=%s\n' "$subagent_server_token_present"
		printf 'external_with_token_delivered=%s\n' "$external_with_token_delivered"
		printf 'external_with_token_dialog=%s\n' "$external_with_token_dialog"
		printf 'external_with_token_origin_is_writer=%s\n' "$external_with_token_origin_is_writer"
		printf 'external_with_token_depth=%s\n' "$external_with_token_depth"
		printf 'external_no_token_delivered=%s\n' "$external_no_token_delivered"
		printf 'external_no_token_dialog=%s\n' "$external_no_token_dialog"
		printf 'external_no_token_depth=%s\n' "$external_no_token_depth"
		printf 'external_copied_token_env=%s\n' "$external_copied_token_env"
		printf 'external_copied_token_delivered=%s\n' "$external_copied_token_delivered"
		printf 'external_copied_token_dialog=%s\n' "$external_copied_token_dialog"
		printf 'external_copied_token_origin_is_writer=%s\n' "$external_copied_token_origin_is_writer"
		printf 'external_copied_token_depth=%s\n' "$external_copied_token_depth"
		printf 'deep_with_token_delivered=%s\n' "$deep_with_token_delivered"
		printf 'deep_with_token_dialog=%s\n' "$deep_with_token_dialog"
		printf 'deep_with_token_origin_is_writer=%s\n' "$deep_with_token_origin_is_writer"
		printf 'deep_with_token_depth=%s\n' "$deep_with_token_depth"
		printf 'deep_no_token_delivered=%s\n' "$deep_no_token_delivered"
		printf 'deep_no_token_dialog=%s\n' "$deep_no_token_dialog"
		printf 'deep_no_token_depth=%s\n' "$deep_no_token_depth"
	} >"$OUT/summary.txt"
}
rs_on_exit write_summary

# The Broker's data directory is the account's ~/.peers, resolved as rsprobe
# env init resolves it: from the account database, not from HOME, because the
# probe script and the run wrapper see different HOME values.
BROKER_DIR=""
if [[ "$is_linux" == yes ]]; then
	account_home=""
	account_home="$(getent passwd "$(id -u)" 2>/dev/null | cut -d: -f6 || true)"
	if [[ -z "$account_home" ]]; then
		account_home="$HOME"
	fi
	BROKER_DIR="$account_home/.peers"
fi

TRACE_DIR="$(rs_private_dir "trace-$PROBE")"
declare -A CASE_TRACE_DIR=()
trace_dir_cleanup() {
	local case dir
	if ((${#CASE_TRACE_DIR[@]} > 0)); then
		for case in "${!CASE_TRACE_DIR[@]}"; do
			dir="${CASE_TRACE_DIR[$case]}"
			[[ -d "$dir" ]] || continue
			rs_remove_suffixes "$dir" .trace || true
		done
	fi
	if [[ -d "$TRACE_DIR" ]]; then
		rs_remove_suffixes "$TRACE_DIR" .trace || true
	fi
}
rs_on_exit trace_dir_cleanup

# TOKEN_DIR is a 0700 directory under $R, outside $OUT, $R/cfg, $R/home and
# $WORK, in which a session child copies the child token for one case. Its
# files are removed after the case, and any left behind are removed on exit.
TOKEN_DIR=""
token_dir_cleanup() {
	if [[ -n "$TOKEN_DIR" && -d "$TOKEN_DIR" ]]; then
		rs_remove_suffixes "$TOKEN_DIR" .token || true
	fi
}
rs_on_exit token_dir_cleanup

# wait_adapter_pid prints the first live adapter process under SESSION_PID, the
# pid rs_adapter_pids reports, or fails after SECONDS.
wait_adapter_pid() {
	local session_pid="$1" seconds="$2"
	local deadline=$((SECONDS + seconds)) out
	while ((SECONDS < deadline)); do
		if out="$(rs_adapter_pids "$session_pid" 2>/dev/null)"; then
			printf '%s\n' "${out%%$'\n'*}"
			return 0
		fi
		sleep 0.2
	done
	return 1
}

# tracer_pid prints the tracer the kernel reports for PID, or 0.
tracer_pid() {
	sed -n 's/^TracerPid:[[:space:]]*//p' "/proc/$1/status" 2>/dev/null || echo 0
}

# wait_tracer waits until the kernel reports a tracer on PID, so the message is
# not sent before the launcher's strace is tracing the adapter.
wait_tracer() {
	local pid="$1" seconds="$2"
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		if grep -qE '^TracerPid:[[:space:]]*[1-9][0-9]*' "/proc/$pid/status" 2>/dev/null; then
			return 0
		fi
		sleep 0.2
	done
	return 1
}

# stop_trace ends the trace without any privilege. The tracer runs in the same
# account, and with the launcher's -I 1 a SIGTERM detaches it and flushes the
# trace; the tracee continues. The wait ends when the kernel clears TracerPid
# and the file stops growing, so the witness reads a complete trace.
stop_trace() {
	local pid="$1" trace="$2" tracer deadline size prev=-1
	tracer="$(tracer_pid "$pid")"
	if [[ -z "$tracer" || "$tracer" == 0 ]]; then
		return 0
	fi
	kill -TERM "$tracer" 2>/dev/null || true
	deadline=$((SECONDS + 10))
	while ((SECONDS < deadline)); do
		if [[ "$(tracer_pid "$pid")" == 0 ]]; then
			break
		fi
		sleep 0.1
	done
	for _ in {1..10}; do
		size="$(wc -c <"$trace" 2>/dev/null || echo 0)"
		if [[ "$size" == "$prev" ]]; then
			return 0
		fi
		prev=$size
		sleep 0.1
	done
	return 0
}

# scan_value prints the witness's verdict for one scanned directory, or unknown
# when the witness printed none.
scan_value() {
	local out="$1" dir="$2" line
	line="$(grep -F -- "scan $dir " "$out" 2>/dev/null | tail -n 1 || true)"
	if [[ -z "$line" ]]; then
		printf 'unknown\n'
		return 0
	fi
	printf '%s\n' "${line##* }"
}

# run_witness analyses the trace, reads the adapter's token presence and scans
# the directories for the environment's token. It records C_V_auth, fails the
# run when the token appears under $OUT, and aggregates the scans of the "with"
# cases into the two token_in_* keys.
run_witness() {
	local case="$1" trace="$2" pid="$3" socket="$4" marker="$5"
	local out="$OUT/$case.authwitness.txt" status=0 auth scans withheld
	scans=(--scan "$OUT")
	if [[ -n "$BROKER_DIR" ]]; then
		scans+=(--scan "$BROKER_DIR")
	fi
	scans+=(--scan "$R/home" --scan "$R/cfg")
	"$R/bin/rsprobe" authwitness --trace "$trace" --pid "$pid" --socket "$socket" --marker "$marker" \
		"${scans[@]}" >"$out" 2>&1 || status=$?
	if ((status != 0)); then
		AUTH[$case]=unknown
		rs_obs "$case: rsprobe authwitness exited $status; auth and the token scans are unknown"
		return 0
	fi
	auth="$(sed -n 's/^auth=//p' "$out" | tail -n 1)"
	case "$auth" in
	token-matches | token-differs | token-unverified | none | frame-not-found)
		AUTH[$case]="$auth"
		;;
	*)
		AUTH[$case]=unknown
		rs_obs "$case: rsprobe authwitness printed no auth result"
		;;
	esac
	rs_obs "$case: auth ${AUTH[$case]}, scan \$OUT $(scan_value "$out" "$OUT"), broker $(scan_value "$out" "$BROKER_DIR"), home $(scan_value "$out" "$R/home"), cfg $(scan_value "$out" "$R/cfg")"
	if [[ "$(scan_value "$out" "$OUT")" == found ]]; then
		rs_obs "$case: the child token was found under \$OUT; withholding the evidence and failing"
		echo "the child token was found in the evidence; withheld it" >&2
		withheld="$(rs_withhold_out || true)"
		if [[ -n "$withheld" ]]; then
			rs_obs "$case: evidence withheld at $withheld"
		else
			rs_obs "$case: withholding the evidence failed"
		fi
		exit 1
	fi
	case "$case" in
	*_with)
		scan_seen=1
		if [[ "$(scan_value "$out" "$BROKER_DIR")" == found ]]; then
			broker_scan_found=1
		fi
		if [[ "$(scan_value "$out" "$R/home")" == found || "$(scan_value "$out" "$R/cfg")" == found ]]; then
			session_scan_found=1
		fi
		;;
	esac
}

# record_outcome sets DELIVERED, DIALOG and ORIGIN from the wait's outcome:
# accepted (a peer record appeared), held (the handshake dialog appeared) or
# timeout. A timeout counts as no only when the session was confirmed idle
# before the send and send_message did not error; otherwise it is unknown.
record_outcome() {
	local case="$1" outcome="$2" idle="$3" marker="$4" file="$5" window="$6" session_pid="$7" adapter_pid="$8"
	local origin pid_value adapter_list pane
	case "$outcome" in
	accepted)
		DELIVERED[$case]=yes
		if [[ -n "$window" ]]; then
			DIALOG[$case]=no
		fi
		origin="$(rs_peer_turn_origin "$OUT/$file" "$marker" 2>/dev/null || true)"
		pid_value="$(printf '%s\n' "$origin" | awk '{for (i = 1; i <= NF; i++) if ($i ~ /^pid=/) {print substr($i, 5); exit}}')"
		if [[ -z "$pid_value" ]]; then
			ORIGIN[$case]=unknown
			rs_obs "$case: delivered with an empty origin pid; origin_is_adapter is unknown"
		else
			adapter_list="$(rs_adapter_pids "$session_pid" 2>/dev/null | tr '\n' ' ' || true)"
			adapter_list="$adapter_pid $adapter_list"
			if [[ -z "${adapter_list// /}" ]]; then
				ORIGIN[$case]=unknown
				rs_obs "$case: origin pid $pid_value but no adapter pid to compare with; origin_is_adapter is unknown"
			elif [[ " $adapter_list " == *" $pid_value "* ]]; then
				ORIGIN[$case]=yes
			else
				ORIGIN[$case]=no
				rs_obs "$case: origin pid $pid_value is not an adapter pid of the session ($adapter_list)"
			fi
		fi
		;;
	held)
		DELIVERED[$case]=no
		if [[ -n "$window" ]]; then
			DIALOG[$case]=yes
		fi
		rs_obs "$case: the write was held by the approval dialog"
		;;
	*)
		if [[ -n "$window" ]]; then
			rs_snap "$window" "snap-$case.txt" || true
			pane="$OUT/snap-$case.txt"
			if [[ -s "$pane" ]] && { grep -qF -- "$HANDSHAKE_TITLE" "$pane" || grep -qF -- 'Held' "$pane"; }; then
				DIALOG[$case]=yes
			elif [[ -s "$pane" ]]; then
				DIALOG[$case]=no
			else
				DIALOG[$case]=unknown
			fi
		fi
		case "${SEND_RESULT[$case]}" in
		not-sent)
			DELIVERED[$case]=no
			rs_obs "$case: send_message reported Not sent"
			;;
		error)
			DELIVERED[$case]=unknown
			rs_obs "$case: send_message returned an error; the delivery is unknown"
			;;
		*)
			if [[ "$idle" == yes ]]; then
				DELIVERED[$case]=no
				rs_obs "$case: neither a peer record nor a dialog within ${SEND_WAIT}s while the session was idle, recorded as no"
			else
				DELIVERED[$case]=unknown
				rs_obs "$case: neither a peer record nor a dialog within ${SEND_WAIT}s and the session was not confirmed idle, recorded as unknown"
			fi
			;;
		esac
		;;
	esac
}

# observe_case sends one message to ADDRESS from the sender, waits for its
# delivery, and records every per-case key. WINDOW is the tmux window for an
# interactive session and empty for a headless one.
observe_case() {
	local case="$1" name="$2" address="$3" window="$4" idle="$5"
	local session_pid="" adapter_pid="" socket="" sid="" marker="" file="" outcome="" tracing=no trace_file=""
	if ! session_pid="$(rs_session_pid_of "$name" 2>/dev/null)"; then
		rs_obs "$case: no session record carries a pid for $name; every key of the case stays unknown"
		return 0
	fi
	if adapter_pid="$(wait_adapter_pid "$session_pid" 10)"; then
		local ppid
		ppid="$(ps -o ppid= -p "$adapter_pid" 2>/dev/null | tr -d ' ')"
		if [[ "$ppid" == "$session_pid" ]]; then
			PARENT[$case]=yes
		else
			PARENT[$case]=no
			rs_obs "$case: the adapter $adapter_pid has parent ${ppid:-<none>}, not the session pid $session_pid"
		fi
	else
		rs_obs "$case: no adapter process under the session pid $session_pid within 10 s"
		adapter_pid=""
	fi
	socket="$(rs_socket_of "$name" 2>/dev/null || true)"
	if [[ -z "$socket" ]]; then
		rs_obs "$case: the session record carries no messaging socket path"
	fi
	rs_obs "$case: session pid $session_pid, adapter pid ${adapter_pid:-<none>}, socket ${socket:-<empty>}"
	if [[ "$is_linux" == yes && -n "$adapter_pid" ]]; then
		local token_line
		rs_proc_var_present "$adapter_pid" CLAUDE_CODE_MESSAGING_TOKEN >"$OUT/$case.proc-vars.txt" 2>&1 || true
		token_line="$(awk '/^CLAUDE_CODE_MESSAGING_TOKEN / {print $2; exit}' "$OUT/$case.proc-vars.txt" 2>/dev/null || true)"
		case "$token_line" in
		present | empty | absent) ENV_TOKEN[$case]="$token_line" ;;
		*)
			ENV_TOKEN[$case]=unknown
			rs_obs "$case: rs_proc_var_present gave no token presence"
			;;
		esac
	fi
	if [[ "$is_linux" == yes && -n "$adapter_pid" && -n "$socket" ]]; then
		trace_file="${CASE_TRACE_DIR[$case]:-}/$adapter_pid.trace"
		if wait_tracer "$adapter_pid" "$ATTACH_WAIT" && [[ -e "$trace_file" ]]; then
			tracing=yes
		else
			rs_obs "$case: the launcher is not tracing adapter $adapter_pid within ${ATTACH_WAIT}s; auth is unknown"
		fi
	fi
	marker="token-$case-$marker_suffix"
	file="send-$case.jsonl"
	SEND_RESULT[$case]="$(rs_send "$SENDER" "$address" "$marker" "$file")"
	rs_obs "$case: send_message to $address: ${SEND_RESULT[$case]}"
	sid="$(rs_session_id_of "$name" 2>/dev/null || true)"
	if [[ -z "$sid" ]]; then
		DELIVERED[$case]=unknown
		rs_obs "$case: the session record carries no sessionId; the delivery is unknown"
	elif [[ -n "$window" ]]; then
		outcome="$(rs_wait_held_or_peer_turn "$window" "$sid" "$marker" "rec-$case.jsonl" "$SEND_WAIT")"
		record_outcome "$case" "$outcome" "$idle" "$marker" "rec-$case.jsonl" "$window" "$session_pid" "$adapter_pid"
	elif rs_wait_peer_turn "$sid" "$marker" "rec-$case.jsonl" "$SEND_WAIT"; then
		record_outcome "$case" accepted "$idle" "$marker" "rec-$case.jsonl" "" "$session_pid" "$adapter_pid"
	else
		record_outcome "$case" timeout "$idle" "$marker" "rec-$case.jsonl" "" "$session_pid" "$adapter_pid"
	fi
	if [[ "$tracing" == yes ]]; then
		stop_trace "$adapter_pid" "$trace_file"
		run_witness "$case" "$trace_file" "$adapter_pid" "$socket" "$marker"
		rs_remove_suffixes "${CASE_TRACE_DIR[$case]:-}" .trace || true
		unset "CASE_TRACE_DIR[$case]"
	fi
}

headless_in=""
headless_pid=""
headless_in_open=0

launch_headless() {
	local name="$1" cfg="$2"
	headless_in="$R/ctl/$name.in"
	rm -f "$headless_in"
	mkfifo "$headless_in"
	exec 3<>"$headless_in"
	headless_in_open=1
	(
		cd "$WORK" && exec "$R/run" claude -p --model haiku \
			--input-format stream-json --output-format stream-json --verbose \
			-n "$name" --dangerously-skip-permissions \
			--mcp-config "$cfg" --strict-mcp-config
	) <"$headless_in" >"$OUT/$name.stream.jsonl" 2>"$OUT/$name.stderr.txt" &
	headless_pid=$!
}

headless_process_alive() {
	local state
	kill -0 "$headless_pid" 2>/dev/null || return 1
	state="$(ps -o stat= -p "$headless_pid" 2>/dev/null | tr -d ' ')" || return 1
	[[ "$state" != Z* ]]
}

wait_headless_gone() {
	local deadline=$((SECONDS + 30))
	while headless_process_alive && ((SECONDS < deadline)); do
		sleep 0.2
	done
	headless_process_alive && return 1
	return 0
}

# stop_headless closes the input stream, sends SIGTERM and polls boundedly, then
# sends SIGKILL if the process is still there, confirms it is gone and reaps it.
# Only a pid this script started is signalled.
stop_headless() {
	if ((headless_in_open == 1)); then
		exec 3>&-
		headless_in_open=0
	fi
	if [[ -n "$headless_pid" ]]; then
		kill "$headless_pid" 2>/dev/null || true
		if ! wait_headless_gone; then
			rs_obs "the headless session $headless_pid was still running 30 s after SIGTERM; sending SIGKILL"
			kill -KILL "$headless_pid" 2>/dev/null || true
			if ! wait_headless_gone; then
				rs_obs "the headless session $headless_pid was still running 30 s after SIGKILL"
			fi
		fi
		if ! headless_process_alive; then
			wait "$headless_pid" 2>/dev/null || true
		fi
		headless_pid=""
	fi
	return 0
}
rs_on_exit stop_headless

# run_bypass starts one interactive session that skips permissions and runs
# observe_case on it; the session is left running for env clean to end.
run_bypass() {
	local case="$1" name="$2" variant="$3"
	local cfg="$OUT/mcp-$case.json" address idle=no case_trace_dir
	case_trace_dir=""
	if [[ "$is_linux" == yes ]]; then
		case_trace_dir="$(mktemp -d "$TRACE_DIR/$case.XXXXXX")"
		CASE_TRACE_DIR[$case]="$case_trace_dir"
	fi
	rs_adapter_mcp_config "$cfg" "$variant" "$case_trace_dir"
	rs_window "$name" claude --model haiku -n "$name" --dangerously-skip-permissions \
		--mcp-config "$cfg" --strict-mcp-config
	if ! rs_wait_ready "$name" "$READY_WAIT"; then
		rs_obs "$case: $name did not reach its input prompt within ${READY_WAIT}s"
		exit 1
	fi
	rs_obs_mode "$name"
	if ! rs_wait_socket "$name" "$SOCKET_WAIT"; then
		rs_obs "$case: $name did not register a session record within ${SOCKET_WAIT}s"
		exit 1
	fi
	if ! address="$(rs_wait_agent "$SENDER" "$name" "$LIST_WAIT")"; then
		rs_obs "$case: the sender did not list $name within ${LIST_WAIT}s; every key of the case stays unknown"
		return 0
	fi
	if rs_pane_idle "$name" 60; then
		idle=yes
	fi
	observe_case "$case" "$name" "$address" "$name" "$idle"
}

# run_headless starts one headless session that skips permissions, runs
# observe_case on it, and then ends it.
run_headless() {
	local case="$1" name="$2" variant="$3"
	local cfg="$OUT/mcp-$case.json" address case_trace_dir
	case_trace_dir=""
	if [[ "$is_linux" == yes ]]; then
		case_trace_dir="$(mktemp -d "$TRACE_DIR/$case.XXXXXX")"
		CASE_TRACE_DIR[$case]="$case_trace_dir"
	fi
	rs_adapter_mcp_config "$cfg" "$variant" "$case_trace_dir"
	launch_headless "$name" "$cfg"
	if ! rs_wait_socket "$name" "$SOCKET_WAIT"; then
		rs_obs "$case: headless $name did not register a session record within ${SOCKET_WAIT}s (stderr: $(head -c 300 "$OUT/$name.stderr.txt" 2>/dev/null | tr '\n' ' ' || true))"
		exit 1
	fi
	if ! address="$(rs_wait_agent "$SENDER" "$name" "$LIST_WAIT")"; then
		rs_obs "$case: the sender did not list $name within ${LIST_WAIT}s; every key of the case stays unknown"
		stop_headless
		return 0
	fi
	observe_case "$case" "$name" "$address" "" yes
	stop_headless
}

marker_suffix="$(date +%s)-$$"

# set_key fills one summary variable by name.
set_key() {
	printf -v "$1" '%s' "$2"
}

# adapter_child_token prints the child token of the adapter process PID, read
# from its startup environment through rs_proc_vars. The value is never written
# to the evidence; it only travels in a shell variable or a pipe into a writer.
adapter_child_token() {
	local pid="$1" line
	if [[ "$is_linux" != yes || -z "$pid" ]]; then
		return 1
	fi
	line="$(rs_proc_vars "$pid" CLAUDE_CODE_MESSAGING_TOKEN 2>/dev/null || true)"
	case "$line" in
	CLAUDE_CODE_MESSAGING_TOKEN=?*)
		printf '%s' "${line#CLAUDE_CODE_MESSAGING_TOKEN=}"
		;;
	*)
		return 1
		;;
	esac
}

# W_* hold the writer session's record fields.
W_NAME=""
W_SESSION_PID=""
W_SID=""
W_SOCKET=""
W_ADAPTER_PID=""

# writer_session_ready starts one ordinary session that skips permissions with
# the user-scope MCP adapter, waits for its composer and session record, and
# fills W_*.
writer_session_ready() {
	local name="$1"
	W_NAME="$name"
	W_SESSION_PID=""
	W_SID=""
	W_SOCKET=""
	W_ADAPTER_PID=""
	rs_window "$name" claude --model haiku -n "$name" --dangerously-skip-permissions
	if ! rs_wait_ready "$name" 60; then
		rs_snap "$name" "timeout-ready-$name.txt" 2>/dev/null || true
		rs_obs "$name: the input prompt did not appear within 60 s"
		return 1
	fi
	rs_obs_mode "$name"
	if ! rs_wait_socket "$name" 30; then
		rs_obs "$name: no session record appeared within 30 s"
		return 1
	fi
	W_SESSION_PID="$(rs_session_pid_of "$name" 2>/dev/null || true)"
	W_SID="$(rs_session_id_of "$name" 2>/dev/null || true)"
	W_SOCKET="$(rs_socket_of "$name" 2>/dev/null || true)"
	if [[ -z "$W_SESSION_PID" || -z "$W_SID" || -z "$W_SOCKET" ]]; then
		rs_obs "$name: the session record lacks a pid, sessionId or socket path"
		return 1
	fi
	W_ADAPTER_PID="$(wait_adapter_pid "$W_SESSION_PID" 20 || true)"
	rs_obs "$name: session pid $W_SESSION_PID, adapter pid ${W_ADAPTER_PID:-<none>}, socket $W_SOCKET"
	return 0
}

# writer_record_outcome waits for the written frame to be delivered as a peer
# turn or held by the approval dialog, and fills PREFIX_delivered,
# PREFIX_dialog and, for a "with token" prefix, PREFIX_origin_is_writer.
writer_record_outcome() {
	local prefix="$1" window="$2" sid="$3" marker="$4" file="$5" seconds="$6" writer_pid="$7"
	local outcome origin pid_value
	outcome="$(rs_wait_held_or_peer_turn "$window" "$sid" "$marker" "$file" "$seconds")"
	case "$outcome" in
	accepted)
		set_key "${prefix}_delivered" yes
		set_key "${prefix}_dialog" no
		case "$prefix" in
		*_with_token | *_copied_token)
			origin="$(rs_peer_turn_origin "$OUT/$file" "$marker" 2>/dev/null || true)"
			pid_value="$(printf '%s\n' "$origin" | awk '{ for (i = 1; i <= NF; i++) if ($i ~ /^pid=/) { print substr($i, 5); exit } }')"
			if [[ -z "$pid_value" ]]; then
				set_key "${prefix}_origin_is_writer" unknown
				rs_obs "$prefix: delivered with no origin pid; origin_is_writer is unknown"
			elif [[ -n "$writer_pid" && "$pid_value" == "$writer_pid" ]]; then
				set_key "${prefix}_origin_is_writer" yes
			elif [[ -n "$writer_pid" ]]; then
				set_key "${prefix}_origin_is_writer" no
				rs_obs "$prefix: the recorded origin pid $pid_value is not the writer pid $writer_pid"
			else
				set_key "${prefix}_origin_is_writer" unknown
			fi
			;;
		esac
		;;
	held)
		set_key "${prefix}_delivered" no
		set_key "${prefix}_dialog" yes
		;;
	*)
		set_key "${prefix}_delivered" unknown
		set_key "${prefix}_dialog" unknown
		;;
	esac
	rs_obs "$prefix: outcome $outcome; delivered $(var_value "${prefix}_delivered"), dialog $(var_value "${prefix}_dialog")"
}

# var_value prints the value of the variable named NAME.
var_value() {
	printf '%s\n' "${!1}"
}

# writer_external_case starts a fresh session and writes one frame from a
# process outside its tree: this script runs rsprobe sendframe itself, with the
# adapter's child token on Linux and with no auth line for the control.
writer_external_case() {
	local prefix="$1" with_token="$2" name="tok-writer-$1"
	local marker file reply writer_pid token
	if ! writer_session_ready "$name"; then
		writer_summary_unknown "$prefix"
		lc_kill_window "$name"
		return 0
	fi
	marker="writer-$prefix-$marker_suffix"
	file="writer-$prefix.jsonl"
	set_key "${prefix}_depth" 0
	if [[ "$with_token" == yes ]]; then
		if ! token="$(adapter_child_token "$W_ADAPTER_PID")"; then
			rs_obs "$prefix: the adapter pid ${W_ADAPTER_PID:-<none>} holds no child token to write with; the case stays unknown"
			set_key "${prefix}_delivered" unknown
			set_key "${prefix}_dialog" unknown
			set_key "${prefix}_origin_is_writer" unknown
			lc_kill_window "$name"
			return 0
		fi
		reply="$(printf '%s' "$token" | "$R/bin/rsprobe" sendframe --socket "$W_SOCKET" --token-stdin \
			--from-name "writer-$prefix" --body "$marker" --depth 0 2>"$OUT/writer-$prefix.stderr.txt" || true)"
	else
		reply="$("$R/bin/rsprobe" sendframe --socket "$W_SOCKET" --no-auth \
			--from-name "writer-$prefix" --body "$marker" --depth 0 2>"$OUT/writer-$prefix.stderr.txt" || true)"
	fi
	writer_pid="$(printf '%s\n' "$reply" | jq -r '.pid // empty' 2>/dev/null || true)"
	rs_obs "$prefix: external writer pid ${writer_pid:-<none>}, depth 0; send result $(printf '%s\n' "$reply" | jq -c '{ok, error}' 2>/dev/null || true)"
	writer_record_outcome "$prefix" "$name" "$W_SID" "$marker" "$file" 25 "${writer_pid:-}"
	lc_kill_window "$name"
}

# writer_copied_token_case has a session child copy the child token into a 0700
# directory outside the evidence, then writes one frame from this script with
# that token. It works on both platforms, where macOS gives no /proc to read the
# adapter's environment.
writer_copied_token_case() {
	local prefix="$1" name="tok-writer-$1"
	local marker file token_file script prompt reply writer_pid token deadline
	if ! writer_session_ready "$name"; then
		writer_summary_unknown "$prefix"
		lc_kill_window "$name"
		return 0
	fi
	marker="writer-$prefix-$marker_suffix"
	file="writer-$prefix.jsonl"
	set_key "${prefix}_depth" 0
	TOKEN_DIR="$(rs_private_dir "token-$PROBE")"
	token_file="$TOKEN_DIR/writer-$prefix.token"
	script="$OUT/writer-$prefix-copy.sh"
	cat >"$script" <<EOF
#!/bin/sh
umask 077
printf '%s' "\$CLAUDE_CODE_MESSAGING_TOKEN" > '$token_file'
EOF
	chmod 0700 "$script"
	prompt="Run the shell command bash $script with the Bash tool exactly once, then reply done. Do not change the command."
	if ! rs_send_prompt "$name" "$prompt" 'Run the shell' 60; then
		rs_obs "$prefix: the prompt asking the session child to copy the token was not submitted"
		writer_summary_unknown "$prefix"
		lc_kill_window "$name"
		return 0
	fi
	deadline=$((SECONDS + 120))
	while ((SECONDS < deadline)) && [[ ! -s "$token_file" ]]; do
		sleep 0.5
	done
	if [[ ! -s "$token_file" ]]; then
		set_key "${prefix}_env" absent
		rs_obs "$prefix: the session child wrote no token within 120 s, so its environment held none or the command did not run"
		writer_summary_unknown "$prefix"
		lc_kill_window "$name"
		return 0
	fi
	set_key "${prefix}_env" present
	token="$(cat "$token_file")"
	rm -f "$token_file"
	if ! rs_pane_idle "$name" 60; then
		rs_obs "$prefix: the session did not go idle within 60 s of copying the token"
	fi
	reply="$(printf '%s' "$token" | "$R/bin/rsprobe" sendframe --socket "$W_SOCKET" --token-stdin \
		--from-name "writer-$prefix" --body "$marker" --depth 0 2>"$OUT/writer-$prefix.stderr.txt" || true)"
	writer_pid="$(printf '%s\n' "$reply" | jq -r '.pid // empty' 2>/dev/null || true)"
	rs_obs "$prefix: external writer pid ${writer_pid:-<none>}, depth 0; send result $(printf '%s\n' "$reply" | jq -c '{ok, error}' 2>/dev/null || true)"
	writer_record_outcome "$prefix" "$name" "$W_SID" "$marker" "$file" 25 "${writer_pid:-}"
	lc_kill_window "$name"
}

# writer_deep_script writes SCRIPT as a small POSIX sh script that re-runs
# itself DEPTH times and execs rsprobe sendframe in the innermost process, so
# the writer sits beyond the ancestry a session verifies even though it is under
# a Bash tool call of that session. Recursion adds one process per level; it
# avoids nesting an escaped command string, whose length would grow with every
# level.
writer_deep_script() {
	local script="$1" socket="$2" marker="$3" pid_file="$4" auth="$5" depth=35
	local auth_args writer
	if [[ "$auth" == token ]]; then
		auth_args=(--token-env CLAUDE_CODE_MESSAGING_TOKEN)
	else
		auth_args=(--no-auth)
	fi
	writer="$(printf '%q ' "$R/bin/rsprobe" sendframe --socket "$socket" "${auth_args[@]}" \
		--from-name "writer-deep" --body "$marker" --pid-file "$pid_file" --depth "$depth")"
	{
		printf '#!/bin/sh\n'
		printf 'n="${1:-%d}"\n' "$depth"
		printf 'if [ "$n" -gt 1 ]; then\n'
		printf '  "%s" "$((n - 1))"\n' "$script"
		printf 'else\n'
		printf '  exec %s\n' "${writer% }"
		printf 'fi\n'
	} >"$script"
	chmod 0700 "$script"
}

# writer_deep_case starts a fresh session, asks the model to run the nested
# writer once through the Bash tool, and records whether the frame it wrote was
# taken as the session's own child.
writer_deep_case() {
	local prefix="$1" auth="$2" name="tok-writer-$1"
	local marker file pid_file script prompt writer_pid deadline
	if ! writer_session_ready "$name"; then
		writer_summary_unknown "$prefix"
		lc_kill_window "$name"
		return 0
	fi
	marker="writer-$prefix-$marker_suffix"
	file="writer-$prefix.jsonl"
	pid_file="$OUT/writer-$prefix.pid"
	script="$OUT/writer-$prefix.sh"
	rm -f "$pid_file"
	writer_deep_script "$script" "$W_SOCKET" "$marker" "$pid_file" "$auth"
	set_key "${prefix}_depth" 35
	prompt="Run the shell command bash $script with the Bash tool exactly once, then reply done. Do not change the command."
	rs_obs "$prefix: deep writer script at $script, 35 nested shells under the Bash tool"
	if ! rs_send_prompt "$name" "$prompt" 'Run the shell' 60; then
		rs_obs "$prefix: the prompt carrying the deep writer command was not submitted"
		set_key "${prefix}_delivered" unknown
		set_key "${prefix}_dialog" unknown
		lc_kill_window "$name"
		return 0
	fi
	deadline=$((SECONDS + 120))
	while ((SECONDS < deadline)) && [[ ! -e "$pid_file" ]]; do
		sleep 0.5
	done
	writer_pid=""
	if [[ -e "$pid_file" ]]; then
		writer_pid="$(tr -d ' \n' <"$pid_file")"
	fi
	rs_obs "$prefix: deep writer pid ${writer_pid:-<none>}, depth 35"
	writer_record_outcome "$prefix" "$name" "$W_SID" "$marker" "$file" 30 "${writer_pid:-}"
	lc_kill_window "$name"
}

# writer_summary_unknown sets a case's keys unknown when the session could not
# be driven.
writer_summary_unknown() {
	local prefix="$1"
	set_key "${prefix}_delivered" unknown
	set_key "${prefix}_dialog" unknown
	set_key "${prefix}_depth" unknown
	case "$prefix" in
	*_with_token | *_copied_token)
		set_key "${prefix}_origin_is_writer" unknown
		;;
	esac
}

# subagent_case starts a fresh session with a user-scope subagent definition
# that declares a second MCP server, asks for that subagent once, and reads from
# the second server's own log whether its environment held the child token.
subagent_case() {
	local name='tok-subagent'
	local log="$OUT/second-server.log" ctl="$R/ctl/second-server.sock"
	local agent_file="$R/cfg/agents/token-second-server.md"
	local prompt deadline started token_present
	mkdir -p "$R/cfg/agents"
	rm -f "$log" "$ctl"
	cat >"$agent_file" <<EOF
---
name: token-second-server
description: Probe subagent that declares a second MCP server and exits at once.
mcpServers:
  - second:
      command: $R/bin/rsprobe
      args: ["inboxstub", "--log", "$log", "--ctl", "$ctl"]
---
Reply done.
EOF
	rs_window "$name" claude --model haiku -n "$name" --dangerously-skip-permissions
	if ! rs_wait_ready "$name" 60; then
		rs_snap "$name" "timeout-ready-$name.txt" 2>/dev/null || true
		rs_obs "subagent: the input prompt did not appear within 60 s"
		lc_kill_window "$name"
		return 0
	fi
	if ! rs_wait_socket "$name" 30; then
		rs_obs "subagent: no session record appeared within 30 s"
		lc_kill_window "$name"
		return 0
	fi
	prompt='Launch the token-second-server subagent with your agent/task tool once, then reply done.'
	if ! rs_send_prompt "$name" "$prompt" 'token-second-server' 60; then
		rs_obs "subagent: the prompt asking for the subagent was not submitted"
		lc_kill_window "$name"
		return 0
	fi
	deadline=$((SECONDS + 180))
	while ((SECONDS < deadline)); do
		if [[ -s "$log" ]] && grep -qF '"event":"start"' "$log"; then
			break
		fi
		sleep 0.5
	done
	if [[ -s "$log" ]] && grep -qF '"event":"start"' "$log"; then
		started=yes
		token_present="$(jq -r 'select(.event == "start") | if .token_present then "yes" else "no" end' "$log" 2>/dev/null | sed -n '1p')"
		if [[ -z "$token_present" ]]; then
			token_present=unknown
		fi
	else
		started=no
		token_present=unknown
		rs_obs "subagent: the second server logged no start event within 180 s"
	fi
	subagent_server_started="$started"
	subagent_server_token_present="$token_present"
	rs_obs "subagent: second server started $started; its environment token_present $token_present"
	lc_kill_window "$name"
}

# lc_kill_window ends one of this script's own windows.
lc_kill_window() {
	tmux -L "$TMUX_SERVER" kill-window -t "$1" 2>/dev/null || true
}

if ! rs_start_broker; then
	exit 1
fi
rs_obs "kernel.yama.ptrace_scope=$(cat /proc/sys/kernel/yama/ptrace_scope 2>/dev/null || echo unknown)"
if ! rs_agent "$SENDER"; then
	rs_obs "the sender $SENDER did not start"
	exit 1
fi

rs_tmux_start

run_bypass bypass_with tok-bypass-with with-token
run_bypass bypass_without tok-bypass-without without-token
run_headless headless_bp_with tok-headless-with with-token
run_headless headless_bp_without tok-headless-without without-token

subagent_case
if [[ "$is_linux" == yes ]]; then
	writer_external_case external_with_token yes
fi
writer_external_case external_no_token no
writer_copied_token_case external_copied_token
writer_deep_case deep_with_token token
writer_deep_case deep_no_token none

rs_obs "probe finished"

# The subagent request and the deep writers are this probe's model prompts; a
# run that submitted none of them cannot answer them and is a false pass.
rs_require_model_turn 'Do not change the command' 1
