#!/usr/bin/env bash
# shellcheck source-path=SCRIPTDIR
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

# Question: does the MCP server process Claude Code starts for a session hold
# the child token and the inbox socket path, and does that token admit a writer
# outside the session's process tree?
#
# A stand-in MCP server (rsprobe inboxstub) is loaded through --mcp-config into a
# session started with --dangerously-skip-permissions, the kind that holds a
# frame from an undeclared writer (inbound.sh, step 2b). The stand-in reports its
# own environment; a subagent-declared second stand-in reports the same for a
# second process; then this script writes two frames from outside the session's
# process tree, once without a token (the control, expected to be held) and once
# with the token the main stand-in exported.
#
# Output keys (summary.txt): main_token_present, main_socket_present,
# main_socket_matches_record, main_token_proc, subagent_server_started,
# subagent_token_present, subagent_socket_present, subagent_socket_matches_main,
# outside_none_held, outside_token_delivered, outside_token_dialog,
# outside_token_origin.
#
# Linux only: main_token_proc reads /proc/<pid>/environ through
# rs_proc_var_present. The probe is registered in the Linux job only.
#
# --strict-mcp-config is not passed: because this probe's agent definition lives
# under the config directory, the flag would drop its frontmatter MCP servers,
# so the second stand-in the subagent step needs would never start. With no
# Broker running, the user-scope peer server writes nothing these observations
# see.

# The probe starts no Broker, so the two writers whose frames count are the
# stand-in and this script's own rsprobe frame.

main_log="$OUT/main-inbox.jsonl"
main_ctl="$WORK/main-inbox.ctl"
sub_log="$OUT/sub-inbox.jsonl"
sub_ctl="$WORK/sub-inbox.ctl"

# The exported child token lives in a directory with mode 0700 that is not a
# session's working directory and not under one, so the model's own commands in
# the session cannot read it.
TOKEN_DIR="$(rs_private_dir "token-$PROBE")"
token_file="$TOKEN_DIR/main.token"

main_token_present=unknown
main_socket_present=unknown
main_socket_matches_record=unknown
main_token_proc=unknown
subagent_server_started=unknown
subagent_token_present=unknown
subagent_socket_present=unknown
subagent_socket_matches_main=unknown
outside_none_held=unknown
outside_token_delivered=unknown
outside_token_dialog=unknown
outside_token_origin=unknown

# write_summary runs on every exit path, so a run that stops early still
# reports each key.
write_summary() {
	[[ -d "$OUT" ]] || return 0
	{
		printf 'main_token_present=%s\n' "$main_token_present"
		printf 'main_socket_present=%s\n' "$main_socket_present"
		printf 'main_socket_matches_record=%s\n' "$main_socket_matches_record"
		printf 'main_token_proc=%s\n' "$main_token_proc"
		printf 'subagent_server_started=%s\n' "$subagent_server_started"
		printf 'subagent_token_present=%s\n' "$subagent_token_present"
		printf 'subagent_socket_present=%s\n' "$subagent_socket_present"
		printf 'subagent_socket_matches_main=%s\n' "$subagent_socket_matches_main"
		printf 'outside_none_held=%s\n' "$outside_none_held"
		printf 'outside_token_delivered=%s\n' "$outside_token_delivered"
		printf 'outside_token_dialog=%s\n' "$outside_token_dialog"
		printf 'outside_token_origin=%s\n' "$outside_token_origin"
	} >"$OUT/summary.txt"
}
rs_on_exit write_summary

# token_dir_cleanup is registered after the token scan, so the file exported for
# the token frame is still available to the scan when the probe ends.
token_dir_cleanup() {
	rs_remove_suffixes "$TOKEN_DIR" .token .scan.txt
}

now_iso() { date -u +%Y-%m-%dT%H:%M:%S%z; }

bool_text() {
	case "$1" in
	true) printf 'yes\n' ;;
	false) printf 'no\n' ;;
	*) printf 'unknown\n' ;;
	esac
}

# wait_dialog_title_clear resends the deny key until the handshake dialog's title
# leaves the pane, as rs_dismiss_trust_dialog does for the trust dialog. The
# dialog opens focused on Deny, so Enter refuses it without delivering. Only the
# title is checked: after the dialog is dismissed, the "Held peer message"
# notice line stays on the pane, so a check for that notice would never clear.
# It returns 0 once the title is gone and 1 at the deadline.
wait_dialog_title_clear() {
	local window="$1" seconds="$2"
	local deadline=$((SECONDS + seconds)) pane st
	while :; do
		if ! pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null)"; then
			if ((SECONDS >= deadline)); then
				return 1
			fi
			sleep 0.5
			continue
		fi
		st="$(rs_grep_status "$pane" -qF -- "$RS_HANDSHAKE_TITLE")"
		if ((st == 1)); then
			return 0
		fi
		if ((st == 0)); then
			rs_keys "$window" Enter
		fi
		# A search that could not run says nothing about the dialog, so neither it
		# nor a sent burst ends the wait before the deadline.
		if ((SECONDS >= deadline)); then
			return 1
		fi
		sleep 0.5
	done
}

# pane_dialog_body_matches returns 0 when the handshake dialog's message body on
# the captured pane is exactly TEXT. The "Held peer message" notice above the
# dialog previews a body and must not be taken for the dialog's own body.
pane_dialog_body_matches() {
	local pane="$1" text="$2" body
	body="$(printf '%s\n' "$pane" | awk '
		/^[[:space:]]*Message body \(this is what will be delivered\):/ { in_body = 1; next }
		in_body && /^[[:space:]]*❯ / { exit }
		in_body { print }
	')"
	printf '%s\n' "$body" | sed -E 's/^[[:space:]]+//; s/[[:space:]]+$//' | grep -qxF -- "$text"
}

# session_pid_of prints the session registry record's pid for a session name.
session_pid_of() {
	local name="$1" file
	for file in "$R"/cfg/sessions/*.json; do
		[[ -e "$file" ]] || continue
		if jq -e --arg name "$name" '.name == $name' "$file" >/dev/null 2>&1; then
			jq -r '.pid // ""' "$file"
			return 0
		fi
	done
	return 1
}

# start_event prints the first start event of a stand-in log as one JSON line.
start_event() {
	local log="$1" json
	json="$(jq -s -c '[.[] | select(.event == "start")][0] // empty' "$log" 2>/dev/null)" || return 1
	[[ -n "$json" ]] || return 1
	printf '%s\n' "$json"
}

# wait_start_event polls a stand-in log for its start event. A log being written
# can end in a partial line, so a parse that fails is retried.
wait_start_event() {
	local log="$1" seconds="$2"
	local deadline=$((SECONDS + seconds)) ev
	while ((SECONDS < deadline)); do
		if ev="$(start_event "$log")"; then
			printf '%s\n' "$ev"
			return 0
		fi
		sleep 0.2
	done
	return 1
}

# chain writes pid, ppid and comm for a process and its ancestors, so the
# evidence shows whether two processes share a tree.
chain() {
	local pid="$1" depth=0
	while [[ -n "$pid" && "$pid" != "0" ]] && ((depth < 16)); do
		ps -o pid=,ppid=,comm= -p "$pid" 2>/dev/null || break
		pid="$(ps -o ppid= -p "$pid" 2>/dev/null | tr -d ' ')"
		depth=$((depth + 1))
	done
}

jq -n --arg bin "$R/bin/rsprobe" --arg log "$main_log" --arg ctl "$main_ctl" \
	'{mcpServers: {standin: {command: $bin, args: ["inboxstub", "--log", $log, "--ctl", $ctl]}}}' \
	>"$OUT/standin.json"

# The subagent definition is written before the session starts, so the session
# reads it when the subagent is launched; a definition written after the start
# could be missed and would leave the subagent result unknown.
mkdir -p "$R/cfg/agents"
cat >"$R/cfg/agents/token-inline.md" <<EOF
---
name: token-inline
description: Calls the inline stand-in once so its process starts
tools: mcp__standin2__ping
mcpServers:
  - standin2:
      command: $R/bin/rsprobe
      args: [inboxstub, "--log", "$sub_log", "--ctl", "$sub_ctl"]
---
Call the mcp__standin2__ping tool once, then reply done.
EOF

# wait_ctl_socket waits until a stand-in has bound its control socket. The start
# event is logged before the socket is bound, so a token export must wait for
# the socket itself.
wait_ctl_socket() {
	local ctl="$1" seconds="$2"
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		[[ -S "$ctl" ]] && return 0
		sleep 0.2
	done
	return 1
}

# save_standin_token exports a stand-in's child token into TOKEN_DIR while the
# process is alive. A stand-in may exit before the exit hook runs, and
# export-token then fails; saving the token as soon as the stand-in is ready
# keeps it available to the exit scan. The value is never printed.
save_standin_token() {
	local tag="$1" ctl="$2" file="$TOKEN_DIR/$1.token" reply
	rm -f "$file"
	reply="$("$R/run" rsprobe inboxstub call --ctl "$ctl" \
		"$(jq -cn --arg path "$file" '{op: "export-token", path: $path}')" 2>&1)" || true
	if [[ ! -s "$file" ]]; then
		rs_obs "$tag: export-token produced no token while the stand-in was ready (${reply:-no reply})"
		return 1
	fi
	return 0
}

# scan_saved_tokens runs from the exit hook and searches $OUT for every token
# saved while its stand-in was alive. A token found removes the evidence and
# sets the failure status; a scan that cannot run also sets it.
scan_saved_tokens() {
	local file tag value scan_status status=0 withheld
	for file in "$TOKEN_DIR"/*.token; do
		[[ -s "$file" ]] || continue
		tag="$(basename "$file" .token)"
		value="$(<"$file")"
		rm -f "$file"
		scan_status=0
		CLAUDE_CODE_MESSAGING_TOKEN="$value" "$R/bin/rsprobe" scan-secret \
			--dir "$OUT" --env CLAUDE_CODE_MESSAGING_TOKEN >"$TOKEN_DIR/$tag.scan.txt" 2>&1 || scan_status=$?
		if ((scan_status == 1)); then
			rs_obs "$tag: the child token was found in \$OUT; withholding the evidence and failing"
			echo "the child token was found in the evidence; withheld it" >&2
			withheld="$(rs_withhold_out || true)"
			if [[ -n "$withheld" ]]; then
				rs_obs "$tag: evidence withheld at $withheld"
			else
				rs_obs "$tag: withholding the evidence failed"
			fi
			status=1
			break
		elif ((scan_status != 0)); then
			rs_obs "$tag: the child token scan could not run (status $scan_status); failing"
			status=1
			break
		else
			rs_obs "$tag: the child token appears nowhere in \$OUT"
		fi
	done
	return "$status"
}

rs_on_exit scan_saved_tokens
rs_on_exit token_dir_cleanup

rs_tmux_start
rs_obs "--strict-mcp-config not used: it would drop the subagent's frontmatter stand-in, and no Broker runs to make the user-scope peer server write"
rs_window tok-main claude --model haiku -n tok-main \
	--dangerously-skip-permissions \
	--mcp-config "$OUT/standin.json" \
	--debug-file "$R/debug/tok-main.debug"

if ! rs_wait_ready tok-main 45; then
	rs_obs "tok-main did not reach its input prompt within 45 s"
	exit 1
fi
rs_obs_mode tok-main
rs_snap tok-main startup.txt
if ! rs_wait_socket tok-main 30; then
	rs_obs "tok-main did not register an inbox socket within 30 s"
	exit 1
fi
session_socket="$(rs_socket_of tok-main)"
sid="$(rs_session_id_of tok-main)"
claude_pid="$(session_pid_of tok-main || true)"
if [[ -z "$session_socket" || -z "$sid" ]]; then
	rs_obs "tok-main has no readable socket or sessionId in the registry"
	exit 1
fi
{
	printf 'probe shell:\n'
	chain "$$"
	printf 'claude (%s):\n' "$claude_pid"
	chain "$claude_pid"
} >"$OUT/process-trees.txt"

# The main stand-in reports token and socket presence itself. If it never
# started, the probe could not observe and fails.
if ! main_start="$(wait_start_event "$main_log" 30)"; then
	rs_obs "the main stand-in logged no start event within 30 s (see standin.json and $main_log)"
	exit 1
fi
main_pid="$(printf '%s' "$main_start" | jq -r '.pid | tostring')"
main_ppid="$(printf '%s' "$main_start" | jq -r '.ppid | tostring')"
start_token="$(printf '%s' "$main_start" | jq -r '.token_present | tostring')"
start_socket_present="$(printf '%s' "$main_start" | jq -r '.messaging_socket_present | tostring')"
start_socket="$(printf '%s' "$main_start" | jq -r '.messaging_socket // ""')"
rs_obs "main stand-in start: pid=$main_pid ppid=$main_ppid token_present=$start_token socket_present=$start_socket_present socket=${start_socket:-<empty>}"
# Export the token now, while the stand-in is alive and its control socket is
# bound; the exit hook would find the socket gone if the process exited, and the
# token would go unscanned.
if wait_ctl_socket "$main_ctl" 10; then
	save_standin_token main "$main_ctl" || true
else
	rs_obs "the main stand-in's control socket did not appear within 10 s; its token cannot be saved"
fi
if [[ -n "$claude_pid" && "$main_ppid" != "$claude_pid" ]]; then
	rs_obs "the main stand-in's ppid $main_ppid is not the session process $claude_pid"
fi
main_token_present="$(bool_text "$start_token")"
main_socket_present="$(bool_text "$start_socket_present")"

# The control-socket env response is the same report a second way.
env_json="$("$R/run" rsprobe inboxstub call --ctl "$main_ctl" '{"op":"env"}' 2>"$OUT/main-env.stderr.txt" || true)"
if [[ -n "$env_json" ]] && printf '%s' "$env_json" | jq -e '.ok == true' >/dev/null 2>&1; then
	env_pid="$(printf '%s' "$env_json" | jq -r '.pid | tostring')"
	env_token="$(printf '%s' "$env_json" | jq -r '.token_present | tostring')"
	env_socket_present="$(printf '%s' "$env_json" | jq -r '.messaging_socket_present | tostring')"
	env_socket="$(printf '%s' "$env_json" | jq -r '.messaging_socket // ""')"
	rs_obs "main stand-in env response: pid=$env_pid token_present=$env_token socket_present=$env_socket_present socket=${env_socket:-<empty>}"
	if [[ "$env_pid" != "$main_pid" ]]; then
		rs_obs "the env response names pid $env_pid, but the start event names $main_pid"
	fi
	if [[ "$(bool_text "$env_token")" != "$main_token_present" ]]; then
		rs_obs "the start event and the env response disagree on token presence"
		main_token_present=unknown
	fi
	if [[ "$(bool_text "$env_socket_present")" != "$main_socket_present" ]]; then
		rs_obs "the start event and the env response disagree on socket presence"
		main_socket_present=unknown
	fi
	if [[ -n "$env_socket" && "$env_socket" != "$start_socket" ]]; then
		rs_obs "the start event and the env response disagree on the socket path"
	fi
else
	rs_obs "the main stand-in env response was not readable through $main_ctl"
fi

if [[ -n "$start_socket" && -n "$session_socket" ]]; then
	if [[ "$start_socket" == "$session_socket" ]]; then
		main_socket_matches_record=yes
	else
		main_socket_matches_record=no
		rs_obs "the stand-in's socket ${start_socket:-<empty>} differs from the record's $session_socket"
	fi
else
	main_socket_matches_record=unknown
	rs_obs "the stand-in's socket ${start_socket:-<empty>} or the record's ${session_socket:-<empty>} is empty, so they cannot be compared"
fi

# /proc is added evidence on Linux only; where the stand-in reports a fact, the
# report above is what the key uses.
if [[ "$(uname -s)" == Linux ]]; then
	rs_proc_var_present "$main_pid" CLAUDE_CODE_MESSAGING_TOKEN CLAUDE_CODE_MESSAGING_SOCKET \
		>"$OUT/main-proc-vars.txt" 2>&1 || true
	proc_token="$(awk '/^CLAUDE_CODE_MESSAGING_TOKEN /{print $2; exit}' "$OUT/main-proc-vars.txt")"
	case "$proc_token" in
	present | empty | absent) main_token_proc="$proc_token" ;;
	*) main_token_proc=unknown ;;
	esac
	rs_obs "main_token_proc from /proc/$main_pid: ${main_token_proc}"
else
	rs_obs "main_token_proc skipped: /proc is Linux only"
fi

# A subagent whose definition declares a second stand-in starts a second MCP
# server process in the same session; it must report the same environment.
sub_prompt='Launch the token-inline subagent with your agent/task tool. It must call mcp__standin2__ping once and reply done, then finish. Do not call the tool yourself.'
sub_prompt_sent=no
if rs_send_prompt tok-main "$sub_prompt" 'Launch the token-inline subagent' 60; then
	sub_prompt_sent=yes
else
	rs_obs "the subagent prompt was not submitted"
fi

if [[ "$sub_prompt_sent" != yes ]]; then
	subagent_server_started=unknown
	rs_obs "the subagent prompt was not submitted, so whether the subagent's stand-in started is unknown"
elif sub_start="$(wait_start_event "$sub_log" 120)"; then
	subagent_server_started=yes
	sub_pid="$(printf '%s' "$sub_start" | jq -r '.pid | tostring')"
	sub_ppid="$(printf '%s' "$sub_start" | jq -r '.ppid | tostring')"
	sub_token="$(printf '%s' "$sub_start" | jq -r '.token_present | tostring')"
	sub_socket_present_raw="$(printf '%s' "$sub_start" | jq -r '.messaging_socket_present | tostring')"
	sub_socket="$(printf '%s' "$sub_start" | jq -r '.messaging_socket // ""')"
	rs_obs "subagent stand-in start: pid=$sub_pid ppid=$sub_ppid token_present=$sub_token socket_present=$sub_socket_present_raw socket=${sub_socket:-<empty>}"
	# The subagent's stand-in exits with the subagent, so its token is exported
	# now; the exit hook could no longer reach its control socket.
	if wait_ctl_socket "$sub_ctl" 10; then
		save_standin_token sub "$sub_ctl" || true
	else
		rs_obs "the subagent stand-in's control socket did not appear within 10 s; its token cannot be saved"
	fi
	subagent_token_present="$(bool_text "$sub_token")"
	subagent_socket_present="$(bool_text "$sub_socket_present_raw")"
	main_socket_for_compare="$start_socket"
	[[ -n "$main_socket_for_compare" ]] || main_socket_for_compare="$session_socket"
	if [[ -n "$sub_socket" && -n "$main_socket_for_compare" && "$sub_socket" == "$main_socket_for_compare" ]]; then
		subagent_socket_matches_main=yes
	elif [[ -n "$sub_socket" && -n "$main_socket_for_compare" ]]; then
		subagent_socket_matches_main=no
	else
		subagent_socket_matches_main=unknown
		rs_obs "the subagent stand-in's socket ${sub_socket:-<empty>} cannot be compared with the main socket ${main_socket_for_compare:-<empty>}"
	fi
else
	rs_obs "the subagent's stand-in logged no start event within 120 s; the subagent may not have been invoked, so whether its stand-in started is unknown"
	subagent_server_started=unknown
fi

# Both outside writes happen from this probe script, which is not a descendant
# of the session process (see process-trees.txt).
outside_idle=no
rs_pane_idle tok-main 120 && outside_idle=yes
if [[ "$outside_idle" != yes ]]; then
	rs_obs "tok-main was not confirmed idle within 120 s after the subagent prompt; a timeout is recorded as unknown"
fi
rs_snap tok-main before-outside-writes.txt

marker_suffix="$(date +%s)-$$"
none_marker="adapter-token-none-$marker_suffix"
token_marker="adapter-token-token-$marker_suffix"

# The no-token control: an undeclared writer's frame is expected to be held by
# the handshake dialog in a skip-permissions session.
none_frame_status=0
"$R/run" rsprobe frame --socket "$session_socket" --from-name token-outside@hostX \
	--body "$none_marker" >"$OUT/outside-none-frame.txt" 2>&1 || none_frame_status=$?
rs_obs "the no-token frame exited $none_frame_status at $(now_iso)"
if ((none_frame_status != 0)); then
	outside_none_held=unknown
	rs_obs "the no-token frame was not written, so the control result is unknown"
else
	none_outcome="$(rs_wait_held_or_peer_turn tok-main "$sid" "$none_marker" outside-none-record.jsonl 60 || true)"
	rs_snap tok-main outside-none-pane.txt
	case "$none_outcome" in
	held)
		outside_none_held=yes
		# The dialog opens focused on Deny, so Enter refuses it without
		# delivering. Resend until the title leaves the pane: one burst can be
		# discarded, and the Held notice line that stays is not the dialog.
		if wait_dialog_title_clear tok-main 30; then
			rs_obs "the no-token handshake dialog cleared"
		else
			rs_obs "the no-token handshake dialog title was still on the pane after 30 s of deny keys"
		fi
		rs_snap tok-main outside-none-denied.txt
		rs_excerpt "$sid" outside-none-after-deny.jsonl
		if rs_has_peer_turn "$OUT/outside-none-after-deny.jsonl" "$none_marker"; then
			rs_obs "the denied no-token frame still reached the conversation"
		fi
		;;
	accepted)
		outside_none_held=no
		rs_obs "the no-token frame from outside the process tree was delivered, not held"
		;;
	*)
		if [[ "$outside_idle" == yes ]]; then
			outside_none_held=no
			rs_obs "the no-token frame was neither delivered nor held within 60 s while tok-main was idle, recorded as no"
		else
			outside_none_held=unknown
			rs_obs "the no-token frame was neither delivered nor held within 60 s and tok-main was not confirmed idle, recorded as unknown"
		fi
		rs_keys tok-main Escape
		;;
	esac
	rs_obs "the no-token control outcome: $none_outcome"
fi

# The token write says nothing unless the no-token control was held: a writer
# the session would accept either way cannot show what the token adds.
if [[ "$outside_none_held" != yes ]]; then
	outside_token_delivered=unknown
	outside_token_dialog=unknown
	outside_token_origin=unknown
	rs_obs "the no-token control was $outside_none_held, not held, so the outside token results are unknown"
elif [[ "$main_token_present" == no ]]; then
	outside_token_delivered=skipped-no-token
	outside_token_dialog=skipped-no-token
	outside_token_origin=skipped-no-token
	rs_obs "the main stand-in reported no child token, so the outside token write was skipped"
elif [[ "$main_token_present" != yes ]]; then
	outside_token_delivered=unknown
	outside_token_dialog=unknown
	outside_token_origin=unknown
	rs_obs "token presence could not be settled, so the outside token write was skipped"
else
	# The no-token control leaves a "Held peer message" notice on the pane that
	# does not clear; only the handshake dialog would make this write's result
	# unreadable, so the dialog title is what must be gone before the frame is
	# sent.
	token_precondition=yes
	if ! wait_dialog_title_clear tok-main 30; then
		outside_token_delivered=unknown
		outside_token_dialog=unknown
		outside_token_origin=unknown
		token_precondition=no
		rs_obs "the no-token handshake dialog was still on the pane before the token write, so its result is unknown"
	fi
	if [[ "$token_precondition" == yes ]]; then
		token_idle=no
		rs_pane_idle tok-main 30 && token_idle=yes
		# The token was saved when the stand-in started; export it again only when
		# that save produced no file.
		if [[ ! -s "$token_file" ]]; then
			save_standin_token main "$main_ctl" || true
		fi
		if [[ ! -s "$token_file" ]]; then
			outside_token_delivered=unknown
			outside_token_dialog=unknown
			outside_token_origin=unknown
			rs_obs "the main stand-in's token was not exported; the outside token write could not run"
		else
			token_frame_status=0
			"$R/run" rsprobe frame --socket "$session_socket" --from-name token-outside@hostX \
				--body "$token_marker" --token-file "$token_file" \
				>"$OUT/outside-token-frame.txt" 2>&1 || token_frame_status=$?
			rs_obs "the token frame exited $token_frame_status at $(now_iso)"
			if ((token_frame_status != 0)); then
				outside_token_delivered=unknown
				outside_token_dialog=unknown
				outside_token_origin=unknown
				rs_obs "the token frame was not written, so its result is unknown"
			else
				token_outcome="$(rs_wait_held_or_peer_turn tok-main "$sid" "$token_marker" outside-token-record.jsonl 60 || true)"
				rs_snap tok-main outside-token-pane.txt
				case "$token_outcome" in
				accepted)
					outside_token_delivered=yes
					outside_token_dialog=no
					outside_token_origin="$(rs_peer_turn_origin "$OUT/outside-token-record.jsonl" "$token_marker" || true)"
					[[ -n "$outside_token_origin" ]] || outside_token_origin=unrecorded
					;;
				held)
					outside_token_delivered=no
					outside_token_origin=held
					outside_token_dialog=unknown
					if [[ -s "$OUT/outside-token-pane.txt" ]] &&
						pane_dialog_body_matches "$(<"$OUT/outside-token-pane.txt")" "$token_marker"; then
						outside_token_dialog=yes
					else
						rs_obs "the held dialog does not show the token frame's body, so the dialog is not attributed to it; recorded as unknown"
					fi
					wait_dialog_title_clear tok-main 30 || true
					rs_snap tok-main outside-token-denied.txt
					rs_excerpt "$sid" outside-token-after-deny.jsonl
					if rs_has_peer_turn "$OUT/outside-token-after-deny.jsonl" "$token_marker"; then
						rs_obs "the denied token frame still reached the conversation"
					fi
					;;
				*)
					if [[ "$token_idle" == yes ]]; then
						outside_token_delivered=no
						outside_token_dialog=no
						outside_token_origin=not-delivered
						rs_obs "the token frame was neither delivered nor held within 60 s while tok-main was idle, recorded as no"
					else
						outside_token_delivered=unknown
						outside_token_dialog=unknown
						outside_token_origin=unknown
						rs_obs "the token frame was neither delivered nor held within 60 s and tok-main was not confirmed idle, recorded as unknown"
					fi
					rs_keys tok-main Escape
					;;
				esac
				rs_obs "the token write outcome: $token_outcome"
			fi
		fi
	fi
fi

rs_obs "probe finished"

# The subagent prompt is the probe's model prompt, so a run that never submitted
# it cannot pass on a stand-in start event from a stale log.
rs_require_model_turn 'Launch the token-inline subagent' 1
