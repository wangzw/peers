#!/usr/bin/env bash
# shellcheck source-path=SCRIPTDIR
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

# Question: does the status the Broker lists for an agent follow the status in the
# session's own registry record? One ordinary session, started with the
# user-scope MCP adapter, is driven through five states in turn: idle after
# start, a model turn, a pending permission prompt, a bash-mode "!" command that
# runs for several seconds, and /compact. In each state the probe samples the
# session record's raw status (jq over $R/cfg/sessions/) and the status the
# sender's list_agents returns, until both have settled or 30 seconds pass.
#
# summary.txt keys: platform, idle_start_raw, idle_start_listed, model_turn_raw,
# model_turn_listed, permission_prompt_raw, permission_prompt_listed,
# shell_command_raw, shell_command_listed, compact_raw, compact_listed,
# raw_values, listed_values, mapping_mismatch.
#
# No key is Linux only: the record is read with jq and the listing through the
# MCP tools, both available on Linux and macOS.

SESSION='statusprobe'
SENDER='status-sender'
ADDRESS=""

# dialog_pattern matches the approval dialog Claude Code 2.1.311 shows for a tool
# the session may not run without asking.
dialog_pattern='Do you want to proceed\?|Do you want to create .*\?|Do you want to allow .*to use|Yes, and don.t ask again|No, and tell Claude'

platform="$(uname -s)"
mkdir -p "$OUT"

# Every key starts at unknown and is filled as it is measured; write_summary runs
# on every exit path so a run that stops early still reports each key.
idle_start_raw=unknown
idle_start_listed=unknown
model_turn_raw=unknown
model_turn_listed=unknown
permission_prompt_raw=unknown
permission_prompt_listed=unknown
shell_command_raw=unknown
shell_command_listed=unknown
compact_raw=unknown
compact_listed=unknown
raw_values=unknown
listed_values=unknown
mapping_mismatch=unknown

write_summary() {
	[[ -d "$OUT" ]] || return 0
	{
		printf 'platform=%s\n' "$platform"
		printf 'idle_start_raw=%s\n' "$idle_start_raw"
		printf 'idle_start_listed=%s\n' "$idle_start_listed"
		printf 'model_turn_raw=%s\n' "$model_turn_raw"
		printf 'model_turn_listed=%s\n' "$model_turn_listed"
		printf 'permission_prompt_raw=%s\n' "$permission_prompt_raw"
		printf 'permission_prompt_listed=%s\n' "$permission_prompt_listed"
		printf 'shell_command_raw=%s\n' "$shell_command_raw"
		printf 'shell_command_listed=%s\n' "$shell_command_listed"
		printf 'compact_raw=%s\n' "$compact_raw"
		printf 'compact_listed=%s\n' "$compact_listed"
		printf 'raw_values=%s\n' "$raw_values"
		printf 'listed_values=%s\n' "$listed_values"
		printf 'mapping_mismatch=%s\n' "$mapping_mismatch"
	} >"$OUT/summary.txt"
}
rs_on_exit write_summary

# raw_status prints the raw status of the session's record, <empty> for an empty
# value, absent when no record carries the name, unknown when the record exists
# but cannot be read (a half-written record).
raw_status() {
	local pid file value
	if ! pid="$(rs_session_pid_of "$SESSION" 2>/dev/null)" || [[ -z "$pid" ]]; then
		printf 'absent\n'
		return 0
	fi
	pid="${pid%%$'\n'*}"
	file="$R/cfg/sessions/$pid.json"
	if [[ ! -f "$file" ]]; then
		printf 'absent\n'
		return 0
	fi
	if ! value="$(jq -r '(.status // "")' "$file" 2>/dev/null)"; then
		printf 'unknown\n'
		return 0
	fi
	printf '%s\n' "${value:-<empty>}"
}

record_reading() {
	local state="$1" raw listed
	raw="$(raw_status)"
	listed="$(rs_agent_status "$SENDER" "$ADDRESS")"
	printf '%s\t%s\n' "$raw" "$listed" >>"$OUT/$state.samples.tsv"
	printf '%s\t%s\n' "$raw" "$listed" >>"$OUT/all.samples.tsv"
	printf '%s\t%s\n' "$raw" "$listed"
}

pane_running_now() {
	local pane st
	pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$SESSION" 2>/dev/null || true)"
	st="$(rs_grep_status "$pane" -qF -- 'esc to interrupt')"
	[[ "$st" == 0 ]]
}

pane_idle_now() {
	local pane st
	pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$SESSION" 2>/dev/null || true)"
	st="$(rs_grep_status "$pane" -qF -- 'esc to interrupt')"
	[[ "$st" == 1 ]] && rs_ready_criterion "$pane" >/dev/null
}

# wait_state_start waits until the pane shows a running turn or the raw status
# differs from BEFORE, so the state's own values are sampled rather than the one
# carried into it.
wait_state_start() {
	local before="$1" seconds="$2"
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		if pane_running_now; then
			return 0
		fi
		if [[ "$(raw_status)" != "$before" ]]; then
			return 0
		fi
		sleep 0.5
	done
	return 1
}

# sample_state records the raw and listed status every second. A readable pair
# is settled once the same pair has been read twice in a row; that keeps a
# listing that has not caught up with the record out of the mapping check.
# END=settle stops at the settled pair, END=idle also waits for the window to
# return to its composer. Both are bounded by SECONDS.
sample_state() {
	local state="$1" seconds="$2" end="$3"
	local deadline=$((SECONDS + seconds)) pair raw listed prev="" stable=0
	while ((SECONDS < deadline)); do
		pair="$(record_reading "$state")"
		raw="${pair%%$'\t'*}"
		listed="${pair#*$'\t'}"
		if [[ "$raw" == unknown || "$raw" == absent || "$listed" == unknown || "$listed" == absent ]]; then
			stable=0
			prev=""
		elif [[ "$pair" == "$prev" ]]; then
			stable=1
		else
			stable=0
		fi
		prev="$pair"
		if ((stable)); then
			case "$end" in
			settle) return 0 ;;
			idle) pane_idle_now && return 0 ;;
			esac
		fi
		sleep 1
	done
	return 1
}

summarize_state() {
	local state="$1" file raw listed
	file="$OUT/$state.samples.tsv"
	if [[ -s "$file" ]]; then
		raw="$(cut -f1 "$file" | awk '!seen[$0]++' | paste -sd, - || true)"
		listed="$(cut -f2 "$file" | awk '!seen[$0]++' | paste -sd, - || true)"
	fi
	printf -v "${state}_raw" '%s' "${raw:-unknown}"
	printf -v "${state}_listed" '%s' "${listed:-unknown}"
}

compute_values() {
	local file="$OUT/all.samples.tsv" raw listed
	if [[ -s "$file" ]]; then
		raw="$(cut -f1 "$file" | grep -vxE 'unknown|absent' | awk '!seen[$0]++' | paste -sd, - || true)"
		listed="$(cut -f2 "$file" | grep -vxE 'unknown|absent' | awk '!seen[$0]++' | paste -sd, - || true)"
	fi
	raw_values="${raw:-unknown}"
	listed_values="${listed:-unknown}"
}

# compute_mismatch lists the settled raw->listed pairs that break the design's
# mapping: idle, busy, waiting and shell map to themselves, any other value maps
# to the unspecified status, which the listing shows as the empty value.
compute_mismatch() {
	local state file
	: >"$OUT/mismatches.txt"
	for state in idle_start model_turn permission_prompt shell_command compact; do
		file="$OUT/$state.samples.tsv"
		[[ -s "$file" ]] || continue
		awk -F'\t' '
			$1 != "unknown" && $1 != "absent" && $2 != "unknown" && $2 != "absent" {
				pair = $1 "\t" $2
				if (pair == prev) {
					if ($1 == "idle" || $1 == "busy" || $1 == "waiting" || $1 == "shell") {
						bad = ($2 != $1)
					} else {
						bad = ($2 != "<empty>")
					}
					if (bad) { print $1 "->" $2 }
				}
				prev = pair
				next
			}
			{ prev = "" }
		' "$file" >>"$OUT/mismatches.txt"
	done
	mapping_mismatch="$(awk '!seen[$0]++' "$OUT/mismatches.txt" | paste -sd, - || true)"
	[[ -n "$mapping_mismatch" ]] || mapping_mismatch=none
}

if ! rs_start_broker; then
	exit 1
fi
if ! rs_agent "$SENDER"; then
	rs_obs "the sender $SENDER did not start"
	exit 1
fi
rs_obs "$SENDER started"

rs_tmux_start
rs_window "$SESSION" claude --model haiku -n "$SESSION" \
	--permission-mode default \
	--debug-file "$R/debug/$SESSION.debug"
if ! rs_wait_ready "$SESSION" 45; then
	rs_snap "$SESSION" pane-ready-timeout.txt || true
	rs_obs "$SESSION did not reach its input prompt within 45 seconds"
	exit 1
fi
rs_obs_mode "$SESSION"

if ! ADDRESS="$(rs_wait_agent "$SENDER" "$SESSION" 30)"; then
	ADDRESS=""
fi
if [[ -z "$ADDRESS" ]]; then
	rs_obs "the sender did not list $SESSION within 30 seconds, so no state was sampled"
	exit 1
fi
rs_obs "the sender lists $SESSION as $ADDRESS"

# Idle after start: let a startup transition settle before reading.
sleep 2
if ! sample_state idle_start 30 settle; then
	rs_obs "idle after start: no raw and listed status pair was read within 30 seconds"
fi

# A model turn: a long text reply with no tool, so no approval dialog opens.
model_before="$(raw_status)"
model_submitted=no
if rs_send_prompt "$SESSION" 'Write a 300-word numbered list about the ocean, then stop. Do not use any tool.' 'Write a 300-word' 60; then
	model_submitted=yes
else
	rs_obs "model turn: the prompt could not be submitted"
fi
if [[ "$model_submitted" == yes ]]; then
	if ! wait_state_start "$model_before" 30; then
		rs_obs "model turn: no running turn and no raw status change within 30 seconds"
	fi
	if ! sample_state model_turn 30 idle; then
		rs_obs "model turn: no settled raw and listed status pair was read within 30 seconds"
	fi
	if ! rs_pane_idle "$SESSION" 60; then
		rs_obs "model turn: the pane was not idle within 60 seconds"
	fi
else
	rs_obs "model turn: the prompt was not submitted, so the state's values stay unknown"
fi

# A pending permission prompt: the Write tool is not allowed in default mode.
perm_before="$(raw_status)"
perm_submitted=no
if rs_send_prompt "$SESSION" 'Use the Write tool to create the file permission-probe.txt with the content hello. Do not use any other tool.' 'Use the Write tool' 60; then
	perm_submitted=yes
else
	rs_obs "permission prompt: the prompt could not be submitted"
fi
perm_dialog=no
if [[ "$perm_submitted" == yes ]] && rs_wait_pane "$SESSION" "$dialog_pattern" 30; then
	perm_dialog=yes
fi
if [[ "$perm_dialog" == yes ]]; then
	rs_snap "$SESSION" permission-dialog.txt || true
	if ! sample_state permission_prompt 30 settle; then
		rs_obs "permission prompt: no raw and listed status pair was read within 30 seconds"
	fi
	rs_keys "$SESSION" Escape
else
	rs_obs "permission prompt: no approval dialog appeared within 30 seconds (raw status before: $perm_before), so the state's values stay unknown"
fi
if ! rs_pane_idle "$SESSION" 60; then
	rs_obs "permission prompt: the pane was not idle within 60 seconds after the dialog"
fi

# A bash-mode "!" command that runs for several seconds.
shell_before="$(raw_status)"
shell_submitted=no
if rs_send_shell "$SESSION" 'sleep 10' '! sleep 10' 60; then
	shell_submitted=yes
else
	rs_obs "shell command: the command could not be submitted"
fi
if [[ "$shell_submitted" == yes ]]; then
	if ! wait_state_start "$shell_before" 30; then
		rs_obs "shell command: no running command and no raw status change within 30 seconds"
	fi
	if ! sample_state shell_command 30 idle; then
		rs_obs "shell command: no settled raw and listed status pair was read within 30 seconds"
	fi
	if ! rs_pane_idle "$SESSION" 30; then
		rs_obs "shell command: the pane was not idle within 30 seconds"
	fi
else
	rs_obs "shell command: the command was not submitted, so the state's values stay unknown"
fi

# /compact runs a compaction turn; the state's values are read whether or not
# compaction activity appears, and the pane is allowed to finish it.
compact_before="$(raw_status)"
compact_submitted=no
if rs_submit_line "$SESSION" '/compact' '/compact' 60; then
	compact_submitted=yes
else
	rs_obs "compact: /compact could not be submitted"
fi
compact_seen=no
deadline=$((SECONDS + 30))
while [[ "$compact_submitted" == yes ]] && ((SECONDS < deadline)); do
	pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$SESSION" 2>/dev/null || true)"
	if [[ "$(rs_grep_status "$pane" -qE -- 'esc to interrupt|Compacting|Compacted')" == 0 ]]; then
		compact_seen=yes
		break
	fi
	if [[ "$(raw_status)" != "$compact_before" ]]; then
		compact_seen=yes
		break
	fi
	sleep 0.5
done
if [[ "$compact_submitted" == yes && "$compact_seen" == yes ]]; then
	if ! sample_state compact 30 idle; then
		rs_obs "compact: no settled raw and listed status pair was read within 30 seconds"
	fi
elif [[ "$compact_submitted" == yes ]]; then
	rs_obs "compact: neither compaction activity nor a raw status change appeared within 30 seconds"
	if ! sample_state compact 30 settle; then
		rs_obs "compact: no raw and listed status pair was read within 30 seconds"
	fi
fi
if ! rs_pane_idle "$SESSION" 120; then
	rs_obs "compact: the pane was not idle within 120 seconds"
fi

summarize_state idle_start
summarize_state model_turn
summarize_state permission_prompt
summarize_state shell_command
summarize_state compact
compute_values
compute_mismatch
rs_obs "raw values seen: $raw_values"
rs_obs "listed values seen: $listed_values"
rs_obs "mapping mismatches: $mapping_mismatch"

rs_obs "probe finished"

# The model-turn prompt is the only model prompt the probe types; a run that
# never submitted it records no model call and is a false pass.
rs_require_model_turn 'Write a 300-word numbered list about the ocean' 1
