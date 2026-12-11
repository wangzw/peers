#!/usr/bin/env bash
# shellcheck source-path=SCRIPTDIR
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

# This probe asks which raw values Claude Code's session-registry status field
# takes (ruling 8c; REQ-agent-messaging-010). It declares the stand-in MCP
# server at user scope, starts one ordinary session, and drives five states in
# turn: idle after start, a model turn, a pending permission prompt, a bash-mode
# "!" command that runs for several seconds, and /compact. The stand-in logs a
# record event whenever the record's status changes, so each value is attributed
# to the state that was being driven when it was logged.
#
# summary.txt keys: values, idle_start_status, model_turn_status,
# permission_prompt_status, shell_command_mode, shell_command_status,
# compact_status, unexpected.
#
# The shell state is driven through Claude Code's shell mode, entered by
# sending "!" into the empty composer; shell_command_mode records whether the
# mode indicator appeared, so a run that never entered it says why the shell
# value is unknown. No step is Linux only: the probe reads no /proc. It is
# registered in the Linux job only.

LOG="$OUT/registry-status.log"
STUB_CTL="$R/ctl/registry-status.sock"

# dialog_pattern matches the approval dialog Claude Code 2.1.311 shows for a
# tool the session may not run without asking: the command form, which asks
# "Do you want to proceed?", and the file-write form, which asks
# "Do you want to create <path>?".
dialog_pattern='Do you want to proceed\?|Do you want to create .*\?|Do you want to allow .*to use|Yes, and don.t ask again|No, and tell Claude'

mkdir -p "$OUT"
rm -f "$LOG" "$STUB_CTL"

# Every key starts at unknown and is filled as it is measured; write_summary
# runs on every exit path so a run that stops early still reports each key.
values=unknown
idle_start_status=unknown
model_turn_status=unknown
permission_prompt_status=unknown
shell_command_mode=unknown
shell_command_status=unknown
compact_status=unknown
unexpected=unknown

write_summary() {
	[[ -d "$OUT" ]] || return 0
	{
		printf 'values=%s\n' "$values"
		printf 'idle_start_status=%s\n' "$idle_start_status"
		printf 'model_turn_status=%s\n' "$model_turn_status"
		printf 'permission_prompt_status=%s\n' "$permission_prompt_status"
		printf 'shell_command_mode=%s\n' "$shell_command_mode"
		printf 'shell_command_status=%s\n' "$shell_command_status"
		printf 'compact_status=%s\n' "$compact_status"
		printf 'unexpected=%s\n' "${unexpected:-none}"
	} >"$OUT/summary.txt"
}
rs_on_exit write_summary

# rs_records prints the stand-in's record events as one JSON array.
rs_records() {
	if [[ -s "$LOG" ]]; then
		jq -sc '[.[] | select(.event == "record")]' "$LOG" 2>/dev/null || printf '[]\n'
	else
		printf '[]\n'
	fi
}

# rs_record_count prints how many record events the log holds.
rs_record_count() {
	local count
	count="$(rs_records | jq 'length' 2>/dev/null || true)"
	if [[ "$count" =~ ^[0-9]+$ ]]; then
		printf '%s\n' "$count"
	else
		printf '0\n'
	fi
}

# rs_statuses_from FROM prints the distinct statuses of record events from index
# FROM onward, in order first seen, with the empty value written as <empty>.
rs_statuses_from() {
	local from="$1"
	rs_records | jq -r --argjson from "$from" '
		.[$from:]
		| map(.status // "" | if . == "" then "<empty>" else . end)
		| reduce .[] as $s ([]; if any(.[]; . == $s) then . else . + [$s] end)
		| join(",")
	'
}

# rs_status_before FROM prints the status in effect just before record event
# FROM, with the empty value written as <empty>.
rs_status_before() {
	local from="$1"
	rs_records | jq -r --argjson from "$from" '
		. as $all
		| if $from <= 0 or ($all | length) == 0 then "<none>"
		  else $all[([$from, ($all | length)] | min) - 1]
		       | (.status // "")
		       | if . == "" then "<empty>" else . end
		  end
	'
}

# rs_wait_record_after FROM SECONDS waits until more than FROM record events are
# logged, and returns 1 at the deadline.
rs_wait_record_after() {
	local from="$1" seconds="$2"
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		if (($(rs_record_count) > from)); then
			return 0
		fi
		sleep 0.2
	done
	return 1
}

# rs_state_values BEFORE prints the distinct statuses logged after record event
# BEFORE, dropping the status already in effect when the window started: a value
# carried into the state was not caused by it. It prints unknown when the window
# logged no value of its own.
rs_state_values() {
	local before="$1" carried statuses
	carried="$(rs_status_before "$before")"
	statuses="$(rs_statuses_from "$before")"
	if [[ -z "$statuses" ]]; then
		printf 'unknown\n'
		return 0
	fi
	statuses="$(printf '%s\n' "$statuses" | jq -Rr --arg skip "$carried" '
		split(",") | map(select(. != $skip)) | join(",")
	')"
	if [[ -z "$statuses" ]]; then
		printf 'unknown\n'
		return 0
	fi
	printf '%s\n' "$statuses"
}

# rs_state_values_logged NAME BEFORE prints rs_state_values and records the
# statuses the window held, the one carried in, and the one in effect at its end.
rs_state_values_logged() {
	local name="$1" before="$2" seen carried in_effect
	seen="$(rs_statuses_from "$before")"
	carried="$(rs_status_before "$before")"
	in_effect="$(rs_status_before "$(rs_record_count)")"
	if [[ -z "$seen" ]]; then
		rs_obs "$name: no status event was logged while the state was driven; carried in $carried, in effect at the end $in_effect"
	else
		rs_obs "$name: statuses logged during the state: $seen; carried in $carried; in effect at the end $in_effect"
	fi
	rs_state_values "$before"
}

rs_tmux_start

# The stand-in is declared at user scope, the way the probe's peer adapter is,
# because that is how a session loads an MCP server on both runners. The
# session also loads the user-scope peer adapter, which registers an agent but
# does not change the session record's status the stand-in reads.
if ! "$R/run" claude mcp add --scope user statusstub -- "$R/bin/rsprobe" inboxstub \
	--log "$LOG" --ctl "$STUB_CTL" >"$OUT/statusstub-add.log" 2>&1; then
	rs_obs "could not declare the statusstub stand-in at user scope (see statusstub-add.log)"
	exit 1
fi
rs_obs "declared the statusstub stand-in at user scope"

rs_window regstatus claude --model haiku -n regstatus \
	--permission-mode default \
	--debug-file "$R/debug/regstatus.debug"
if ! rs_wait_ready regstatus 45; then
	rs_snap regstatus pane-ready-timeout.txt || true
	rs_obs "regstatus did not reach its input prompt within 45 seconds"
	exit 1
fi
rs_obs_mode regstatus

# The first record event is the stand-in reporting that it found the session
# record; without it the registry status cannot be read at all.
if ! rs_wait_record_after 0 30; then
	rs_snap regstatus pane-record-timeout.txt || true
	rs_obs "the stand-in did not find the session record within 30 seconds"
	exit 1
fi

# Idle after start: let a startup transition settle, then read the status in
# effect before anything is driven.
sleep 2
idle_start_status="$(rs_statuses_from 0)"
if [[ -z "$idle_start_status" ]]; then
	idle_start_status=unknown
fi
rs_obs "idle after start: statuses logged so far: $idle_start_status"

# A shell-mode "!" command that runs for several seconds. It is driven first,
# before any model turn, because it needs no model: the command runs locally and
# the session record's status shows whether Claude Code classified it as the
# shell state. rs_send_shell records whether the mode indicator appeared.
shell_before="$(rs_record_count)"
shell_submitted=no
if rs_send_shell regstatus 'sleep 10' 'sleep 10' 60; then
	shell_submitted=yes
	shell_command_mode="$RS_SHELL_MODE"
else
	rs_obs "shell command: the command could not be typed and submitted"
fi
rs_snap regstatus shell-mode.txt || true
if ! rs_wait_record_after "$shell_before" 30; then
	rs_obs "shell command: no status event was logged within 30 seconds"
fi
if ! rs_pane_idle regstatus 30; then
	rs_obs "shell command: the pane was not idle within 30 seconds"
fi
if [[ "$shell_submitted" == yes ]]; then
	shell_command_status="$(rs_state_values_logged 'shell command' "$shell_before")"
else
	shell_command_status=unknown
	rs_obs "shell command: the command was not submitted, so the state's value is unknown"
fi

# A model turn. The prompt asks for a long text reply and no tool, so the turn
# is model generation alone and opens no permission dialog. The window runs
# until the turn ends, so a value logged late in it is still attributed.
model_before="$(rs_record_count)"
model_submitted=no
if rs_send_prompt regstatus 'Write a 300-word numbered list about the ocean, then stop. Do not use any tool.' 'Write a 300-word' 60; then
	model_submitted=yes
else
	rs_obs "model turn: the prompt could not be submitted"
fi
if ! rs_wait_record_after "$model_before" 30; then
	rs_obs "model turn: no status event was logged within 30 seconds"
fi
if ! rs_pane_idle regstatus 60; then
	rs_obs "model turn: the pane was not idle within 60 seconds"
fi
if [[ "$model_submitted" == yes ]]; then
	model_turn_status="$(rs_state_values_logged 'model turn' "$model_before")"
else
	model_turn_status=unknown
	rs_obs "model turn: the prompt was not submitted, so the state's value is unknown"
fi

# A pending permission prompt. The Write tool is not allowed in default mode, so
# the call opens the approval dialog and the session waits for the answer. The
# dialog is the marker of the state; without it the state's value is unknown.
perm_before="$(rs_record_count)"
perm_submitted=no
if rs_send_prompt regstatus 'Use the Write tool to create the file permission-probe.txt with the content hello. Do not use any other tool.' 'Use the Write tool' 60; then
	perm_submitted=yes
else
	rs_obs "permission prompt: the prompt could not be submitted"
fi
perm_dialog=no
if rs_wait_pane regstatus "$dialog_pattern" 30; then
	perm_dialog=yes
fi
rs_snap regstatus permission-dialog.txt
if ! rs_wait_record_after "$perm_before" 30; then
	rs_obs "permission prompt: no status event was logged within 30 seconds"
fi
if [[ "$perm_dialog" == yes ]]; then
	rs_keys regstatus Escape
else
	rs_obs "permission prompt: no approval dialog appeared within 30 seconds, so the state's value is unknown"
fi
if ! rs_pane_idle regstatus 60; then
	rs_obs "permission prompt: the pane was not idle within 60 seconds after the dialog"
fi
if [[ "$perm_dialog" == yes && "$perm_submitted" == yes ]]; then
	permission_prompt_status="$(rs_state_values_logged 'permission prompt' "$perm_before")"
else
	permission_prompt_status=unknown
fi

# /compact runs a compaction turn. The window runs until compaction ends, so a
# value logged late in it is still attributed; when no event was logged, the
# pane must show compaction activity for the state to count as driven.
compact_before="$(rs_record_count)"
compact_submitted=no
if rs_submit_line regstatus '/compact' '/compact' 60; then
	compact_submitted=yes
else
	rs_obs "compact: /compact could not be submitted"
fi
compact_seen=no
if rs_wait_record_after "$compact_before" 30; then
	compact_seen=yes
else
	deadline=$((SECONDS + 30))
	while ((SECONDS < deadline)); do
		pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t regstatus 2>/dev/null || true)"
		if [[ "$(rs_grep_status "$pane" -qE -- 'esc to interrupt|Compacting|Compacted')" == 0 ]]; then
			compact_seen=yes
			break
		fi
		sleep 0.2
	done
fi
rs_snap regstatus compact-final.txt
if ! rs_pane_idle regstatus 120; then
	rs_obs "compact: the pane was not idle within 120 seconds"
fi
if [[ "$compact_seen" == yes && "$compact_submitted" == yes ]]; then
	compact_status="$(rs_state_values_logged 'compact' "$compact_before")"
else
	compact_status=unknown
	rs_obs "compact: neither a status event nor compaction activity appeared within 30 seconds, or /compact was not submitted, so the state's value is unknown"
fi

# values is every distinct raw status the stand-in logged, in order first seen.
values="$(rs_statuses_from 0)"
if [[ -z "$values" ]]; then
	values=unknown
	rs_obs "no status value was logged at all"
fi
if [[ "$values" == unknown ]]; then
	unexpected=unknown
else
	unexpected="$(printf '%s\n' "$values" | jq -Rr '
		split(",")
		| map(select(. != "idle" and . != "busy" and . != "waiting" and . != "shell"))
		| join(",")
	')"
fi
rs_obs "values in order first seen: $values"
rs_obs "values outside idle, busy, waiting and shell: ${unexpected:-none}"

rs_obs "probe finished"

# The model-turn prompt is the first model prompt the probe types; a run that
# never submitted it records no model call and is a false pass.
rs_require_model_turn 'Write a 300-word numbered list about the ocean' 1
