#!/usr/bin/env bash
# shellcheck source-path=SCRIPTDIR
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

# The probe records only structural fields: session registry fields, process
# ids, CLAUDE_CODE_SESSION_ID of peers MCP children, transcript entry types,
# forkedFrom and continued-in values, and millisecond event timestamps. Prompt
# and message text is never copied into evidence.
PROMPT='Reply with the single word ok.'
PROMPT_NEEDLE='Reply with the single word'

if ! rs_start_broker; then
	exit 1
fi
mkdir -p "$OUT" "$WORK"

SC_POLL_PID=""
SC_POLL_STOP="$WORK/sc-poll-stop"
SC_ENTER_MS=""

# sc_file_time_ms prints a file's mtime in milliseconds.
sc_file_time_ms() {
	local f="$1" ms
	ms="$(date -r "$f" +%s%3N 2>/dev/null || true)"
	if [[ "$ms" =~ ^[0-9]+$ ]]; then
		printf '%s\n' "$ms"
		return 0
	fi
	ms="$(stat -c %Y "$f" 2>/dev/null || true)"
	if [[ "$ms" =~ ^[0-9]+$ ]]; then
		printf '%s\n' "$((ms * 1000))"
		return 0
	fi
	printf '0\n'
}

# sc_file_birth_ms prints a file's birth time in milliseconds when the
# filesystem reports one, otherwise 0.
sc_file_birth_ms() {
	local f="$1" s
	s="$(stat -c %W "$f" 2>/dev/null || true)"
	if [[ "$s" =~ ^[1-9][0-9]*$ ]]; then
		printf '%s\n' "$((s * 1000))"
		return 0
	fi
	printf '0\n'
}

# sc_record_obj prints one session registry record as compact JSON with the
# fields the continuation design reads. Records are rewritten in place, so a
# half-written record is logged as a parse error and picked up by the next poll.
sc_record_obj() {
	local file="$1" name mtime
	name="$(basename "$file")"
	mtime="$(sc_file_time_ms "$file")"
	jq -ec --arg file "$name" --argjson mtime "${mtime:-0}" '
		def f($k): if has($k) then .[$k] else null end;
		{
			file: $file,
			mtime_ms: $mtime,
			pid: f("pid"),
			sessionId: f("sessionId"),
			sessionSince: f("sessionSince"),
			name: f("name"),
			kind: f("kind"),
			jobId: f("jobId"),
			parkedJobId: f("parkedJobId"),
			messagingSocketPath: f("messagingSocketPath"),
			status: f("status"),
			startedAt: f("startedAt"),
			updatedAt: f("updatedAt"),
			procStart: f("procStart"),
			nameSince: f("nameSince")
		}' "$file" 2>/dev/null || printf '{"file":"%s","mtime_ms":%s,"parse_error":true}\n' "$name" "${mtime:-0}"
}

sc_records_compact() {
	local file
	for file in "$R"/cfg/sessions/*.json; do
		[[ -e "$file" ]] || continue
		sc_record_obj "$file"
	done
}

sc_records_full() {
	local now="$1" file obj
	for file in "$R"/cfg/sessions/*.json; do
		[[ -e "$file" ]] || continue
		obj="$(sc_record_obj "$file")"
		printf '%s\n' "$obj" | jq -c --argjson now "$now" '. + {observed_at_ms: $now}' 2>/dev/null || true
	done
}

sc_snap_records() {
	local label="$1" now
	now="$(rs_now_ms)"
	sc_records_full "$now" >"$OUT/records-$label.jsonl"
	return 0
}

sc_transcript_paths() {
	find "$R/cfg/projects" -type f -name '*.jsonl' 2>/dev/null | sort || true
}

sc_transcript_of() {
	local sid="$1" path
	[[ -n "$sid" ]] || return 1
	while IFS= read -r path; do
		[[ -n "$path" ]] || continue
		if [[ "$(basename "$path")" == "$sid.jsonl" ]]; then
			printf '%s\n' "$path"
			return 0
		fi
	done < <(sc_transcript_paths)
	return 1
}

sc_transcripts_compact() {
	local path
	while IFS= read -r path; do
		[[ -n "$path" ]] || continue
		basename "$path" .jsonl
	done < <(sc_transcript_paths)
}

# sc_transcript_structure writes only the entry types of the first lines and
# the values of forkedFrom and continued-in anywhere in the transcript.
sc_transcript_structure() {
	local label="$1" sid="$2" path="${3:-}"
	local out="$OUT/transcript-$label.txt" line n proj fk_file cont_file
	: >"$out"
	{
		printf 'session_id=%s\n' "$sid"
		if [[ -z "$path" || ! -f "$path" ]]; then
			printf 'exists=no\n'
			return 0
		fi
		printf 'exists=yes\n'
		printf 'file=%s\n' "$path"
		printf 'size_bytes=%s\n' "$(wc -c <"$path" | tr -d ' ')"
		printf 'mtime_ms=%s\n' "$(sc_file_time_ms "$path")"
		printf 'birth_ms=%s\n' "$(sc_file_birth_ms "$path")"
		printf 'first_lines:\n'
		n=0
		while IFS= read -r line && ((n < 12)); do
			n=$((n + 1))
			proj="$(printf '%s\n' "$line" | jq -Rrc --argjson n "$n" '
				fromjson? | select(type == "object")
				| {
					n: $n,
					type: (if has("type") then .type else "" end),
					forkedFrom: (if has("forkedFrom") then .forkedFrom else null end)
				}
				| with_entries(select(.value != null and .value != ""))
				| [to_entries[] | "\(.key)=\(.value | tojson)"] | join(" ")' 2>/dev/null || true)"
			if [[ -n "$proj" ]]; then
				printf '%s\n' "$proj"
			else
				printf '%s type=<unparseable>\n' "$n"
			fi
		done < <(sed -n '1,12p' "$path")
		fk_file="$WORK/sc-tr-forked.jsonl"
		cont_file="$WORK/sc-tr-continued.jsonl"
		jq -Rrc '
			fromjson? | select(type == "object" and has("forkedFrom"))
			| {forkedFrom: .forkedFrom}' "$path" >"$fk_file" 2>/dev/null || true
		printf 'forkedFrom_occurrences:\n'
		printf 'count=%s\n' "$(wc -l <"$fk_file" | tr -d ' ')"
		head -n 3 "$fk_file" || true
		jq -Rrc '
			fromjson? | select(type == "object" and .type == "continued-in")
			| {
				type: .type,
				sessionId: (if has("sessionId") then .sessionId else null end),
				continuedInSessionId: (if has("continuedInSessionId") then .continuedInSessionId else null end),
				timestamp: (if has("timestamp") then .timestamp else null end),
				jobId: (if has("jobId") then .jobId else null end),
				parkedJobId: (if has("parkedJobId") then .parkedJobId else null end)
			}' "$path" >"$cont_file" 2>/dev/null || true
		printf 'continued_in_occurrences:\n'
		printf 'count=%s\n' "$(wc -l <"$cont_file" | tr -d ' ')"
		head -n 3 "$cont_file" || true
	} >"$out"
}

# sc_proc_is_peers_mcp reports whether pid is a peers MCP server process.
sc_proc_is_peers_mcp() {
	local pid="$1" cmd0
	local -a argv=()
	[[ -r "/proc/$pid/cmdline" ]] || return 1
	mapfile -d '' -t argv <"/proc/$pid/cmdline" 2>/dev/null || return 1
	((${#argv[@]} >= 2)) || return 1
	cmd0="${argv[0]}"
	[[ "$cmd0" == "$R/bin/peers" || "${cmd0##*/}" == "peers" ]] || return 1
	[[ "${argv[1]}" == "mcp" ]]
}

sc_mcp_pids() {
	local pid
	while IFS= read -r pid; do
		[[ -n "$pid" ]] || continue
		if sc_proc_is_peers_mcp "$pid"; then
			printf '%s\n' "$pid"
		fi
	done < <(pgrep -f -- 'mcp --agent-type claude-code' 2>/dev/null || true)
}

# sc_mcp_session_env reads only CLAUDE_CODE_SESSION_ID from the process through
# the library helper.
sc_mcp_session_env() {
	local pid="$1" line
	if ! kill -0 "$pid" 2>/dev/null; then
		printf '<gone>\n'
		return 0
	fi
	if ! line="$(rs_proc_vars "$pid" CLAUDE_CODE_SESSION_ID 2>/dev/null)"; then
		printf '<unreadable>\n'
		return 0
	fi
	case "$line" in
		"CLAUDE_CODE_SESSION_ID absent") printf '<absent>\n' ;;
		"CLAUDE_CODE_SESSION_ID=") printf '<empty>\n' ;;
		"CLAUDE_CODE_SESSION_ID="*) printf '%s\n' "${line#CLAUDE_CODE_SESSION_ID=}" ;;
		*) printf '<unreadable>\n' ;;
	esac
}

sc_mcp_compact() {
	local pid val
	while IFS= read -r pid; do
		[[ -n "$pid" ]] || continue
		val="$(sc_mcp_session_env "$pid")"
		jq -cn --arg pid "$pid" --arg val "$val" '{pid: ($pid | tonumber), CLAUDE_CODE_SESSION_ID: $val}'
	done < <(sc_mcp_pids | sort -n)
}

sc_mcp_snapshot() {
	local label="$1"
	local out="$OUT/mcp-$label.tsv" now pid val
	now="$(rs_now_ms)"
	printf 'observed_at_ms\tpid\tCLAUDE_CODE_SESSION_ID\n' >"$out"
	while IFS= read -r pid; do
		[[ -n "$pid" ]] || continue
		val="$(sc_mcp_session_env "$pid")"
		printf '%s\t%s\t%s\n' "$now" "$pid" "$val" >>"$out"
	done < <(sc_mcp_pids | sort -n)
	return 0
}

sc_mcp_pids_for_session() {
	local sid="$1" pid val
	while IFS= read -r pid; do
		[[ -n "$pid" ]] || continue
		val="$(sc_mcp_session_env "$pid")"
		if [[ "$val" == "$sid" ]]; then
			printf '%s\n' "$pid"
		fi
	done < <(sc_mcp_pids | sort -n)
}

sc_wait_session_mcp() {
	local sid="$1" seconds="$2"
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		if [[ -n "$(sc_mcp_pids_for_session "$sid")" ]]; then
			return 0
		fi
		sleep 0.2
	done
	return 1
}

sc_json_array() {
	local data="$1"
	if [[ -z "$data" ]]; then
		printf '[]\n'
		return 0
	fi
	printf '%s\n' "$data" | jq -cs '.' 2>/dev/null || printf '[]\n'
}

# sc_poll_loop records timestamped snapshots whenever registry records, peers
# MCP processes or transcript files change. It stops on the stop file or at its
# time limit.
sc_poll_loop() {
	set +e
	local limit="$1" stop="$2" out="$3"
	local end=$((SECONDS + limit)) now records mcp transcripts arr
	local prev_records="" prev_mcp="" prev_transcripts=""
	: >"$out"
	while ((SECONDS < end)) && [[ ! -e "$stop" ]]; do
		now="$(rs_now_ms)"
		records="$(sc_records_compact)"
		if [[ "$records" != "$prev_records" ]]; then
			arr="$(sc_json_array "$records")"
			printf '{"observed_at_ms":%s,"event":"records","records":%s}\n' "$now" "$arr" >>"$out"
			prev_records="$records"
		fi
		mcp="$(sc_mcp_compact)"
		if [[ "$mcp" != "$prev_mcp" ]]; then
			arr="$(sc_json_array "$mcp")"
			printf '{"observed_at_ms":%s,"event":"mcp","processes":%s}\n' "$now" "$arr" >>"$out"
			prev_mcp="$mcp"
		fi
		transcripts="$(sc_transcripts_compact)"
		if [[ "$transcripts" != "$prev_transcripts" ]]; then
			if [[ -n "$transcripts" ]]; then
				arr="$(printf '%s\n' "$transcripts" | jq -Rcs 'split("\n") | map(select(length > 0) | {sessionId: .})')"
			else
				arr='[]'
			fi
			printf '{"observed_at_ms":%s,"event":"transcripts","files":%s}\n' "$now" "$arr" >>"$out"
			prev_transcripts="$transcripts"
		fi
		sleep 0.05
	done
}

sc_poll_start() {
	local out="$1" limit="${2:-120}"
	sc_poll_stop
	rm -f "$SC_POLL_STOP" 2>/dev/null || true
	sc_poll_loop "$limit" "$SC_POLL_STOP" "$out" >/dev/null 2>&1 &
	SC_POLL_PID=$!
	return 0
}

sc_poll_stop() {
	if [[ -n "${SC_POLL_PID:-}" ]]; then
		: >"$SC_POLL_STOP" 2>/dev/null || true
		wait "$SC_POLL_PID" 2>/dev/null || true
		SC_POLL_PID=""
	fi
	return 0
}

sc_poll_timeline() {
	local poll="$1" out="$2"
	jq -r '
		if .event == "records" then
			"records\t\(.observed_at_ms)\t" + ([.records[] | "\(.pid):\(.sessionId // ""):\(.name // ""):\(.kind // ""):\(.jobId // ""):\(.parkedJobId // "")"] | join(" "))
		elif .event == "transcripts" then
			"transcripts\t\(.observed_at_ms)\t" + ([.files[] | (.sessionId // .)] | join(","))
		elif .event == "mcp" then
			"mcp\t\(.observed_at_ms)\t" + ([.processes[] | "\(.pid):\(.CLAUDE_CODE_SESSION_ID // "")"] | join(" "))
		else empty end' "$poll" >"$out" 2>/dev/null || true
	return 0
}

sc_first_record_file_ms() {
	local poll="$1" file="$2"
	jq -r --arg file "$file" '
		select(.event == "records")
		| select([.records[].file] | index($file))
		| .observed_at_ms' "$poll" 2>/dev/null | head -n 1 || true
}

sc_first_record_sid_ms() {
	local poll="$1" file="$2" sid="$3"
	jq -r --arg file "$file" --arg sid "$sid" '
		select(.event == "records")
		| .observed_at_ms as $t
		| select([.records[] | select(.file == $file and (.sessionId // "") == $sid)] | length > 0)
		| $t' "$poll" 2>/dev/null | head -n 1 || true
}

sc_first_transcript_ms() {
	local poll="$1" sid="$2"
	jq -r --arg sid "$sid" '
		select(.event == "transcripts")
		| select([.files[] | select((.sessionId // .) == $sid)] | length > 0)
		| .observed_at_ms' "$poll" 2>/dev/null | head -n 1 || true
}

sc_first_mcp_env_ms() {
	local poll="$1" sid="$2"
	jq -r --arg sid "$sid" '
		select(.event == "mcp")
		| .observed_at_ms as $t
		| select([.processes[] | select((.CLAUDE_CODE_SESSION_ID // "") == $sid)] | length > 0)
		| $t' "$poll" 2>/dev/null | head -n 1 || true
}

sc_record_names() {
	find "$R/cfg/sessions" -maxdepth 1 -type f -name '*.json' -printf '%f\n' 2>/dev/null | sort || true
}

sc_wait_name() {
	local name="$1" seconds="$2" deadline file
	deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		for file in "$R"/cfg/sessions/*.json; do
			[[ -e "$file" ]] || continue
			if jq -e --arg name "$name" '.name == $name' "$file" >/dev/null 2>&1; then
				printf '%s\n' "$file"
				return 0
			fi
		done
		sleep 0.2
	done
	return 1
}

sc_wait_new_record() {
	local baseline="$1" seconds="$2" deadline name
	deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		while IFS= read -r name; do
			[[ -n "$name" ]] || continue
			if ! grep -Fxq -- "$name" "$baseline"; then
				printf '%s\n' "$R/cfg/sessions/$name"
				return 0
			fi
		done < <(sc_record_names)
		sleep 0.2
	done
	return 1
}

sc_wait_pid_record() {
	local pid="$1" seconds="$2" deadline file
	file="$R/cfg/sessions/$pid.json"
	deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		if [[ -f "$file" ]] && jq -e '.' "$file" >/dev/null 2>&1; then
			printf '%s\n' "$file"
			return 0
		fi
		sleep 0.2
	done
	return 1
}

sc_wait_assistant() {
	local sid="$1" seconds="$2"
	local deadline=$((SECONDS + seconds)) path
	while ((SECONDS < deadline)); do
		path="$(sc_transcript_of "$sid" 2>/dev/null || true)"
		if [[ -n "$path" && -f "$path" ]]; then
			if jq -Rre 'fromjson? | select(type == "object" and .type == "assistant") | "1"' "$path" >/dev/null 2>&1; then
				return 0
			fi
		fi
		sleep 0.2
	done
	return 1
}

sc_wait_transcript() {
	local sid="$1" seconds="$2"
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		if sc_transcript_of "$sid" >/dev/null 2>&1; then
			return 0
		fi
		sleep 0.2
	done
	sc_transcript_of "$sid" >/dev/null 2>&1
}

sc_pane_pid() {
	tmux -L "$TMUX_SERVER" list-panes -t "$1" -F '#{pane_pid}' 2>/dev/null | head -n 1
}

sc_window_exists() {
	tmux -L "$TMUX_SERVER" list-panes -t "$1" >/dev/null 2>&1
}

# sc_pane_fields records only keyword presence booleans from a window's pane.
sc_pane_fields() {
	local label="$1" window="$2"
	local out="$OUT/pane-flags-$label.txt" pane p st
	: >"$out"
	pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
	for p in \
		'Yes, I accept' 'Yes, I trust' 'No, exit' \
		'Usage: /fork' 'Resume session' 'Resume a conversation' 'Loading sessions' \
		'No sessions' 'Failed to resume' 'sessionNotFound' 'multipleMatches' \
		'Nothing to background' 'disableAgentView' 'not available' \
		'Fork' 'background' 'Error' 'error'; do
		st="$(rs_grep_status "$pane" -qF -- "$p")"
		case "$st" in
			0) printf 'present\t%s\n' "$p" >>"$out" ;;
			1) printf 'absent\t%s\n' "$p" >>"$out" ;;
			*) printf 'search-failed\t%s\n' "$p" >>"$out" ;;
		esac
	done
	return 0
}

sc_clean_pane_artifacts() {
	local window="$1" f
	rm -f "$OUT/timeout-$window.txt" "$OUT/prompt-busy-$window.txt" 2>/dev/null || true
	for f in "$OUT"/dialog-"$window"-*.txt; do
		[[ -e "$f" ]] || continue
		rm -f "$f" 2>/dev/null || true
	done
	return 0
}

# sc_ready wraps rs_wait_ready and replaces raw pane captures with keyword
# flags so no conversation text reaches the uploaded evidence.
sc_ready() {
	local window="$1" seconds="${2:-60}" rc=0
	rs_wait_ready "$window" "$seconds" || rc=$?
	if ((rc != 0)); then
		sc_pane_fields "ready-fail-$window" "$window"
	fi
	sc_clean_pane_artifacts "$window"
	return "$rc"
}

sc_slash() {
	local window="$1" cmd="$2" needle="${3:-}" seconds="${4:-60}"
	SC_ENTER_MS=""
	if [[ -z "$needle" ]]; then
		needle="${cmd:0:24}"
	fi
	if ! rs_wait_turn_idle "$window" "$seconds"; then
		rs_obs "$window: not idle before typing a slash command"
		sc_clean_pane_artifacts "$window"
		return 1
	fi
	rs_keys "$window" C-u 2>/dev/null || true
	if ! rs_keys_literal "$window" "$cmd" 2>/dev/null; then
		rs_obs "$window: could not type slash command ${cmd%% *}"
		sc_clean_pane_artifacts "$window"
		return 1
	fi
	if ! rs_wait_pane_literal "$window" "$needle" 10; then
		rs_obs "$window: composer did not echo slash command ${cmd%% *}"
		sc_clean_pane_artifacts "$window"
		return 1
	fi
	sleep 0.3
	if ! rs_keys "$window" Enter 2>/dev/null; then
		rs_obs "$window: could not send Enter for slash command ${cmd%% *}"
		sc_clean_pane_artifacts "$window"
		return 1
	fi
	SC_ENTER_MS="$(rs_now_ms)"
	return 0
}

sc_start_session_window() {
	local window="$1" name="$2"
	rs_window "$window" claude --model haiku -n "$name" --permission-mode default
	if ! sc_wait_name "$name" 30; then
		rs_obs "$window: session $name did not register within 30s"
		sc_pane_fields "start-$window" "$window"
		return 1
	fi
	if ! sc_ready "$window" 45; then
		rs_obs "$window: session did not reach its input prompt within 45s"
		return 1
	fi
	rs_obs_mode "$window"
	return 0
}

sc_prompt_turn() {
	local window="$1" prompt="$2" needle="$3" sid="$4" seconds="${5:-90}"
	if ! rs_send_prompt "$window" "$prompt" "$needle" 60; then
		rs_obs "$window: prompt was not submitted"
		sc_clean_pane_artifacts "$window"
		return 1
	fi
	if ! sc_wait_assistant "$sid" "$seconds"; then
		rs_obs "$window: no assistant entry appeared for session $sid within ${seconds}s"
		sc_clean_pane_artifacts "$window"
		return 1
	fi
	if ! rs_wait_turn_idle "$window" 30; then
		rs_obs "$window: turn did not become idle within 30s after the assistant entry"
		sc_clean_pane_artifacts "$window"
	fi
	return 0
}

sc_exit_session() {
	local window="$1" pid="$2" seconds="${3:-15}" deadline win=1 rec=1
	if sc_window_exists "$window"; then
		rs_keys "$window" '/exit' Enter 2>/dev/null || true
	fi
	deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		win=0
		rec=0
		if sc_window_exists "$window"; then win=1; fi
		if [[ -n "$pid" && -e "$R/cfg/sessions/$pid.json" ]]; then rec=1; fi
		if ((win == 0 && rec == 0)); then
			break
		fi
		sleep 0.2
	done
	if sc_window_exists "$window"; then
		tmux -L "$TMUX_SERVER" kill-window -t "$window" >/dev/null 2>&1 || true
	fi
	return 0
}

sc_record_field() {
	local file="$1" field="$2"
	jq -r --arg field "$field" 'if has($field) and .[$field] != null then .[$field] | tostring else "" end' "$file" 2>/dev/null || true
}

sc_mcp_rows() {
	local file="$1"
	awk -F'\t' 'NR > 1 { print "pid=" $2 " CLAUDE_CODE_SESSION_ID=" $3 }' "$file" 2>/dev/null || true
}

sc_mcp_pids_of() {
	local file="$1"
	awk -F'\t' 'NR > 1 { print $2 ":" $3 }' "$file" 2>/dev/null | sort | tr '\n' ' ' || true
}

sc_forked_count() {
	local file="$1"
	awk '/^forkedFrom_occurrences:/{seen=1; next} seen && /^count=/{sub(/^count=/, ""); print; exit}' "$file" 2>/dev/null || true
}

sc_continued_count() {
	local file="$1"
	awk '/^continued_in_occurrences:/{seen=1; next} seen && /^count=/{sub(/^count=/, ""); print; exit}' "$file" 2>/dev/null || true
}

sc_cleanup_raw_panes() {
	local f
	for f in "$OUT"/fail-*.txt "$OUT"/timeout-*.txt "$OUT"/prompt-busy-*.txt "$OUT"/dialog-*.txt; do
		[[ -f "$f" ]] || continue
		rm -f "$f" 2>/dev/null || true
	done
	return 0
}

rs_on_exit sc_poll_stop
rs_on_exit sc_cleanup_raw_panes

# ---------------------------------------------------------------------------
# Version and probe settings
# ---------------------------------------------------------------------------

"$R/run" claude --version >"$OUT/claude-version.txt" 2>&1 || true
{
	printf 'observed_at_ms=%s\n' "$(rs_now_ms)"
	printf 'claude_version=%s\n' "$(tr -d '\n' <"$OUT/claude-version.txt" 2>/dev/null || true)"
	printf 'probe_root_version=%s\n' "$(tr -d '\n' <"$R/VERSION" 2>/dev/null || true)"
	printf 'R=%s\n' "$R"
} >"$OUT/version.txt"

settings_file="$R/cfg/settings.json"
settings_before="absent"
if [[ -f "$settings_file" ]]; then
	settings_before="$(jq -r 'if has("disableAgentView") then (.disableAgentView | tostring) else "absent" end' "$settings_file" 2>/dev/null || echo unreadable)"
	jq '.disableAgentView = false' "$settings_file" >"$WORK/settings.agentview.json" 2>/dev/null &&
		cp "$WORK/settings.agentview.json" "$settings_file"
else
	printf '{"disableAgentView":false}\n' >"$settings_file"
fi
settings_after="$(jq -r 'if has("disableAgentView") then (.disableAgentView | tostring) else "absent" end' "$settings_file" 2>/dev/null || echo unreadable)"
effective_agent_view=enabled
if [[ "$settings_after" == true || "${CLAUDE_CODE_DISABLE_AGENT_VIEW:-}" == 1 ]]; then
	effective_agent_view=disabled
fi
{
	printf 'observed_at_ms=%s\n' "$(rs_now_ms)"
	printf 'settings_file=%s\n' "$settings_file"
	printf 'disableAgentView_before=%s\n' "$settings_before"
	printf 'disableAgentView_after=%s\n' "$settings_after"
	printf 'CLAUDE_CODE_DISABLE_AGENT_VIEW=%s\n' "${CLAUDE_CODE_DISABLE_AGENT_VIEW:-<absent>}"
	printf 'effective_agent_view=%s\n' "$effective_agent_view"
} >"$OUT/settings.txt"
rs_obs "settings: disableAgentView=$settings_before -> $settings_after; effective_agent_view=$effective_agent_view"

rs_tmux_start

# ---------------------------------------------------------------------------
# Fact 1: /clear
# ---------------------------------------------------------------------------

fact1() {
	local window="sc-clear" name="sc-clear"
	if [[ "$effective_agent_view" == enabled ]]; then
		rs_obs "fact1: agent view is enabled"
	else
		rs_obs "fact1: agent view is disabled"
	fi
	if ! sc_start_session_window "$window" "$name"; then
		rs_obs "fact1: prerequisite Claude session did not start"
		return 2
	fi
	local rec pid sid_before old_path
	rec="$(sc_wait_name "$name" 30)" || return 2
	pid="$(sc_record_field "$rec" pid)"
	sid_before="$(sc_record_field "$rec" sessionId)"
	rs_obs "fact1: started pid=$pid sessionId=$sid_before"
	if ! sc_prompt_turn "$window" "$PROMPT" "$PROMPT_NEEDLE" "$sid_before" 90; then
		rs_obs "fact1: prompt turn did not complete; recording launch state only"
		sc_snap_records fact1-before
		sc_mcp_snapshot fact1-before
		sc_transcript_structure fact1-before-old "$sid_before" "$(sc_transcript_of "$sid_before" || true)"
		sc_exit_session "$window" "$pid"
		return 0
	fi
	if ! sc_wait_session_mcp "$sid_before" 30; then
		rs_obs "fact1: no peers MCP child observed for $sid_before before /clear"
	fi
	sc_snap_records fact1-before
	sc_mcp_snapshot fact1-before
	old_path="$(sc_transcript_of "$sid_before" || true)"
	sc_transcript_structure fact1-before-old "$sid_before" "$old_path"
	sc_poll_start "$OUT/fact1-poll.jsonl" 90
	sleep 0.2
	if sc_slash "$window" '/clear'; then
		printf 'action\t/clear\nenter_ms\t%s\n' "${SC_ENTER_MS:-}" >>"$OUT/fact1-events.tsv"
	else
		rs_obs "fact1: /clear could not be typed"
	fi
	local deadline=$((SECONDS + 30)) changed=no
	while ((SECONDS < deadline)); do
		if jq -e --arg old "$sid_before" '(.sessionId // "") != $old or (.sessionSince // null) != null' "$rec" >/dev/null 2>&1; then
			changed=yes
			break
		fi
		sleep 0.2
	done
	sleep 10
	sc_snap_records fact1-after
	sc_mcp_snapshot fact1-after
	local sid_after since_after name_after
	sid_after="$(sc_record_field "$rec" sessionId)"
	since_after="$(sc_record_field "$rec" sessionSince)"
	name_after="$(sc_record_field "$rec" name)"
	sc_transcript_structure fact1-after-old "$sid_before" "$(sc_transcript_of "$sid_before" || true)"
	if [[ -n "$sid_after" && "$sid_after" != "$sid_before" ]]; then
		sc_transcript_structure fact1-after-new "$sid_after" "$(sc_transcript_of "$sid_after" || true)"
	fi
	sc_poll_stop
	sc_poll_timeline "$OUT/fact1-poll.jsonl" "$OUT/fact1-timeline.tsv"
	local before_mcp after_mcp mcp_restart=no change_ms
	before_mcp="$(sc_mcp_pids_of "$OUT/mcp-fact1-before.tsv")"
	after_mcp="$(sc_mcp_pids_of "$OUT/mcp-fact1-after.tsv")"
	if [[ "$before_mcp" != "$after_mcp" ]]; then mcp_restart=yes; fi
	change_ms="$(jq -r --arg f "$(basename "$rec")" --arg old "$sid_before" '
		select(.event == "records")
		| .observed_at_ms as $t
		| select([.records[] | select(.file == $f and ((.sessionId // "") != $old or (.sessionSince // null) != null))] | length > 0)
		| $t' "$OUT/fact1-poll.jsonl" 2>/dev/null | head -n 1 || true)"
	{
		printf 'fact=/clear\n'
		printf 'claude_version=%s\n' "$(tr -d '\n' <"$OUT/claude-version.txt" 2>/dev/null || true)"
		printf 'session_pid=%s\n' "$pid"
		printf 'record_file=%s\n' "$(basename "$rec")"
		printf 'session_id_before=%s\n' "$sid_before"
		printf 'session_id_after=%s\n' "$sid_after"
		printf 'session_since_after=%s\n' "${since_after:-<absent>}"
		printf 'name_before=%s\n' "$(jq -r '.name // ""' "$OUT/records-fact1-before.jsonl" 2>/dev/null | head -n1 || true)"
		printf 'name_after=%s\n' "$name_after"
		printf 'record_change_observed=%s\n' "$changed"
		printf 'record_change_first_ms=%s\n' "${change_ms:-<not-observed>}"
		printf 'mcp_restart=%s\n' "$mcp_restart"
		printf 'mcp_before=%s\n' "${before_mcp:-<none>}"
		printf 'mcp_after=%s\n' "${after_mcp:-<none>}"
		printf 'mcp_before_rows:\n'
		sc_mcp_rows "$OUT/mcp-fact1-before.tsv"
		printf 'mcp_after_rows:\n'
		sc_mcp_rows "$OUT/mcp-fact1-after.tsv"
	} >"$OUT/fact1-summary.txt"
	rs_obs "fact1: /clear record_changed=$changed sid_before=$sid_before sid_after=$sid_after mcp_restart=$mcp_restart"
	sc_exit_session "$window" "$pid"
	return 0
}

# ---------------------------------------------------------------------------
# Fact 7: peers MCP reconnect with /mcp
# ---------------------------------------------------------------------------

fact7() {
	local window="sc-mcp" name="sc-mcp"
	if ! sc_start_session_window "$window" "$name"; then
		rs_obs "fact7: session did not start"
		return 1
	fi
	local rec pid sid
	rec="$(sc_wait_name "$name" 30)" || return 1
	pid="$(sc_record_field "$rec" pid)"
	sid="$(sc_record_field "$rec" sessionId)"
	if ! sc_wait_session_mcp "$sid" 30; then
		rs_obs "fact7: no peers MCP child observed for $sid before reconnect"
	fi
	sc_snap_records fact7-before
	sc_mcp_snapshot fact7-before
	local before_compact deadline now_compact changed=no method=reconnect
	before_compact="$(sc_mcp_compact)"
	sc_poll_start "$OUT/fact7-poll.jsonl" 120
	sleep 0.2
	if sc_slash "$window" '/mcp reconnect peer'; then
		printf 'action\t/mcp reconnect peer\nenter_ms\t%s\n' "${SC_ENTER_MS:-}" >>"$OUT/fact7-events.tsv"
	fi
	deadline=$((SECONDS + 20))
	while ((SECONDS < deadline)); do
		now_compact="$(sc_mcp_compact)"
		if [[ "$now_compact" != "$before_compact" ]]; then
			changed=yes
			break
		fi
		sleep 0.2
	done
	if [[ "$changed" == no ]]; then
		rs_obs "fact7: /mcp reconnect peer did not change peers MCP processes within 20s; trying disable/enable"
		rs_keys "$window" Escape 2>/dev/null || true
		sleep 1
		if ! sc_ready "$window" 10; then
			rs_keys "$window" Escape 2>/dev/null || true
			sleep 1
			sc_ready "$window" 10 || true
		fi
		method="disable-enable"
		if sc_slash "$window" '/mcp disable peer'; then
			printf 'action\t/mcp disable peer\nenter_ms\t%s\n' "${SC_ENTER_MS:-}" >>"$OUT/fact7-events.tsv"
		fi
		sleep 3
		rs_keys "$window" Escape 2>/dev/null || true
		sleep 1
		sc_ready "$window" 10 || true
		if sc_slash "$window" '/mcp enable peer'; then
			printf 'action\t/mcp enable peer\nenter_ms\t%s\n' "${SC_ENTER_MS:-}" >>"$OUT/fact7-events.tsv"
		fi
		deadline=$((SECONDS + 30))
		while ((SECONDS < deadline)); do
			now_compact="$(sc_mcp_compact)"
			if [[ -n "$now_compact" && "$now_compact" != "$before_compact" ]]; then
				changed=yes
				break
			fi
			sleep 0.2
		done
	fi
	sleep 5
	sc_snap_records fact7-after
	sc_mcp_snapshot fact7-after
	sc_poll_stop
	sc_poll_timeline "$OUT/fact7-poll.jsonl" "$OUT/fact7-timeline.tsv"
	{
		printf 'fact=mcp-reconnect\n'
		printf 'method=%s\n' "$method"
		printf 'mcp_processes_changed=%s\n' "$changed"
		printf 'session_pid=%s\n' "$pid"
		printf 'session_id=%s\n' "$sid"
		printf 'mcp_before=%s\n' "$(sc_mcp_pids_of "$OUT/mcp-fact7-before.tsv")"
		printf 'mcp_after=%s\n' "$(sc_mcp_pids_of "$OUT/mcp-fact7-after.tsv")"
		printf 'mcp_before_rows:\n'
		sc_mcp_rows "$OUT/mcp-fact7-before.tsv"
		printf 'mcp_after_rows:\n'
		sc_mcp_rows "$OUT/mcp-fact7-after.tsv"
	} >"$OUT/fact7-summary.txt"
	rs_obs "fact7: method=$method mcp_changed=$changed sid=$sid"
	sc_exit_session "$window" "$pid"
	return 0
}

# ---------------------------------------------------------------------------
# Fact 2: in-process /resume of another conversation
# ---------------------------------------------------------------------------

fact2() {
	local target_window="sc-res-target" target_name="sc-res-target"
	if ! sc_start_session_window "$target_window" "$target_name"; then
		rs_obs "fact2: target session did not start"
		return 1
	fi
	local target_rec target_pid target_sid
	target_rec="$(sc_wait_name "$target_name" 30)" || return 1
	target_pid="$(sc_record_field "$target_rec" pid)"
	target_sid="$(sc_record_field "$target_rec" sessionId)"
	if ! sc_prompt_turn "$target_window" "$PROMPT" "$PROMPT_NEEDLE" "$target_sid" 90; then
		rs_obs "fact2: target prompt did not complete"
	fi
	sc_snap_records fact2-target
	sc_mcp_snapshot fact2-target
	sc_transcript_structure fact2-target "$target_sid" "$(sc_transcript_of "$target_sid" || true)"
	sc_exit_session "$target_window" "$target_pid"
	sleep 1

	local window="sc-res-a" name="sc-res-a"
	if ! sc_start_session_window "$window" "$name"; then
		rs_obs "fact2: running session did not start"
		return 1
	fi
	local rec pid sid_before name_before old_path
	rec="$(sc_wait_name "$name" 30)" || return 1
	pid="$(sc_record_field "$rec" pid)"
	sid_before="$(sc_record_field "$rec" sessionId)"
	name_before="$(sc_record_field "$rec" name)"
	if ! sc_prompt_turn "$window" "$PROMPT" "$PROMPT_NEEDLE" "$sid_before" 90; then
		rs_obs "fact2: running session prompt did not complete"
	fi
	if ! sc_wait_session_mcp "$sid_before" 30; then
		rs_obs "fact2: no peers MCP child observed for $sid_before before /resume"
	fi
	sc_snap_records fact2-before
	sc_mcp_snapshot fact2-before
	old_path="$(sc_transcript_of "$sid_before" || true)"
	sc_transcript_structure fact2-before-old "$sid_before" "$old_path"
	sc_poll_start "$OUT/fact2-poll.jsonl" 120
	sleep 0.2
	local method=resume-arg fallback=no
	if sc_slash "$window" "/resume $target_sid"; then
		printf 'action\t/resume\nenter_ms\t%s\n' "${SC_ENTER_MS:-}" >>"$OUT/fact2-events.tsv"
	else
		rs_obs "fact2: /resume could not be typed"
	fi
	local deadline=$((SECONDS + 20)) changed=no
	while ((SECONDS < deadline)); do
		if jq -e --arg old "$sid_before" '(.sessionId // "") != $old or (.sessionSince // null) != null' "$rec" >/dev/null 2>&1; then
			changed=yes
			break
		fi
		sleep 0.2
	done
	if [[ "$changed" == no ]]; then
		sc_pane_fields fact2-after-resume "$window"
		fallback=yes
		method="resume-arg-enter"
		rs_obs "fact2: /resume <id> did not switch the record within 20s; sending Enter once"
		rs_keys "$window" Enter 2>/dev/null || true
		deadline=$((SECONDS + 15))
		while ((SECONDS < deadline)); do
			if jq -e --arg old "$sid_before" '(.sessionId // "") != $old or (.sessionSince // null) != null' "$rec" >/dev/null 2>&1; then
				changed=yes
				break
			fi
			sleep 0.2
		done
	fi
	sleep 10
	sc_snap_records fact2-after
	sc_mcp_snapshot fact2-after
	local sid_after since_after name_after
	sid_after="$(sc_record_field "$rec" sessionId)"
	since_after="$(sc_record_field "$rec" sessionSince)"
	name_after="$(sc_record_field "$rec" name)"
	sc_transcript_structure fact2-after-old "$sid_before" "$(sc_transcript_of "$sid_before" || true)"
	if [[ -n "$sid_after" && "$sid_after" != "$sid_before" ]]; then
		sc_transcript_structure fact2-after-new "$sid_after" "$(sc_transcript_of "$sid_after" || true)"
	fi
	sc_poll_stop
	sc_poll_timeline "$OUT/fact2-poll.jsonl" "$OUT/fact2-timeline.tsv"
	local before_mcp after_mcp mcp_restart=no change_ms
	before_mcp="$(sc_mcp_pids_of "$OUT/mcp-fact2-before.tsv")"
	after_mcp="$(sc_mcp_pids_of "$OUT/mcp-fact2-after.tsv")"
	if [[ "$before_mcp" != "$after_mcp" ]]; then mcp_restart=yes; fi
	change_ms="$(jq -r --arg f "$(basename "$rec")" --arg old "$sid_before" '
		select(.event == "records")
		| .observed_at_ms as $t
		| select([.records[] | select(.file == $f and ((.sessionId // "") != $old or (.sessionSince // null) != null))] | length > 0)
		| $t' "$OUT/fact2-poll.jsonl" 2>/dev/null | head -n 1 || true)"
	{
		printf 'fact=in-process-resume\n'
		printf 'target_session_id=%s\n' "$target_sid"
		printf 'session_pid=%s\n' "$pid"
		printf 'method=%s\n' "$method"
		printf 'fallback_enter=%s\n' "$fallback"
		printf 'session_id_before=%s\n' "$sid_before"
		printf 'session_id_after=%s\n' "$sid_after"
		printf 'session_since_after=%s\n' "${since_after:-<absent>}"
		printf 'name_before=%s\n' "$name_before"
		printf 'name_after=%s\n' "$name_after"
		printf 'record_changed=%s\n' "$changed"
		printf 'record_change_first_ms=%s\n' "${change_ms:-<not-observed>}"
		printf 'mcp_restart=%s\n' "$mcp_restart"
		printf 'mcp_before=%s\n' "${before_mcp:-<none>}"
		printf 'mcp_after=%s\n' "${after_mcp:-<none>}"
		printf 'mcp_before_rows:\n'
		sc_mcp_rows "$OUT/mcp-fact2-before.tsv"
		printf 'mcp_after_rows:\n'
		sc_mcp_rows "$OUT/mcp-fact2-after.tsv"
	} >"$OUT/fact2-summary.txt"
	rs_obs "fact2: /resume target=$target_sid method=$method record_changed=$changed sid_after=$sid_after name_after=$name_after mcp_restart=$mcp_restart"
	sc_exit_session "$window" "$pid"
	return 0
}

# ---------------------------------------------------------------------------
# Fact 5: --resume of an ended session keeps the name?
# ---------------------------------------------------------------------------

fact5() {
	local base_window="sc-name" base_name="sc-name"
	if ! sc_start_session_window "$base_window" "$base_name"; then
		rs_obs "fact5: base session did not start"
		return 1
	fi
	local rec pid sid name_before
	rec="$(sc_wait_name "$base_name" 30)" || return 1
	pid="$(sc_record_field "$rec" pid)"
	sid="$(sc_record_field "$rec" sessionId)"
	name_before="$(sc_record_field "$rec" name)"
	if ! sc_prompt_turn "$base_window" "$PROMPT" "$PROMPT_NEEDLE" "$sid" 90; then
		rs_obs "fact5: base prompt did not complete"
	fi
	sc_snap_records fact5-base
	sc_mcp_snapshot fact5-base
	sc_transcript_structure fact5-base "$sid" "$(sc_transcript_of "$sid" || true)"
	sc_exit_session "$base_window" "$pid"
	sleep 1
	local base_record_gone=yes
	if [[ -e "$R/cfg/sessions/$pid.json" ]]; then
		base_record_gone=no
		rs_obs "fact5: base record $pid.json remained after /exit"
	fi
	sc_record_names >"$WORK/fact5-records-before.txt"
	local window="sc-name-resume"
	rs_window "$window" claude --model haiku --permission-mode default --resume "$sid"
	local new_rec="" new_pid="" new_sid="" new_name="" new_since=""
	if new_rec="$(sc_wait_new_record "$WORK/fact5-records-before.txt" 30)"; then
		new_pid="$(sc_record_field "$new_rec" pid)"
		new_sid="$(sc_record_field "$new_rec" sessionId)"
		new_name="$(sc_record_field "$new_rec" name)"
		new_since="$(sc_record_field "$new_rec" sessionSince)"
		if ! sc_ready "$window" 45; then
			rs_obs "fact5: resumed session did not reach its input prompt within 45s"
		else
			rs_obs_mode "$window"
		fi
	else
		rs_obs "fact5: no new session record appeared for --resume within 30s"
		sc_pane_fields fact5-resume "$window"
		sc_ready "$window" 10 || true
	fi
	sleep 6
	sc_snap_records fact5-after
	sc_mcp_snapshot fact5-after
	if [[ -n "$new_sid" ]]; then
		sc_transcript_structure fact5-after-transcript "$new_sid" "$(sc_transcript_of "$new_sid" || true)"
	fi
	local name_kept=unknown
	if [[ -n "$new_rec" ]]; then
		if [[ "$new_name" == "$name_before" ]]; then name_kept=yes; else name_kept=no; fi
	else
		name_kept="no-record"
	fi
	{
		printf 'fact=resume-ended-name\n'
		printf 'base_session_pid=%s\n' "$pid"
		printf 'base_record_gone=%s\n' "$base_record_gone"
		printf 'session_id=%s\n' "$sid"
		printf 'name_before=%s\n' "$name_before"
		printf 'new_record_file=%s\n' "$(basename "${new_rec:-none}")"
		printf 'new_pid=%s\n' "${new_pid:-<none>}"
		printf 'new_session_id=%s\n' "${new_sid:-<none>}"
		printf 'new_session_since=%s\n' "${new_since:-<absent>}"
		printf 'name_after=%s\n' "${new_name:-<none>}"
		printf 'name_kept=%s\n' "$name_kept"
		printf 'mcp_rows:\n'
		sc_mcp_rows "$OUT/mcp-fact5-after.tsv"
	} >"$OUT/fact5-summary.txt"
	rs_obs "fact5: name_before=$name_before name_after=${new_name:-<none>} name_kept=$name_kept new_sid=${new_sid:-<none>}"
	sc_exit_session "$window" "${new_pid:-}"
	return 0
}

# ---------------------------------------------------------------------------
# Fact 4: --resume of a session still running in another process
# ---------------------------------------------------------------------------

fact4() {
	local live_window="sc-live" live_name="sc-live"
	if ! sc_start_session_window "$live_window" "$live_name"; then
		rs_obs "fact4: live session did not start"
		return 1
	fi
	local live_rec live_pid live_sid
	live_rec="$(sc_wait_name "$live_name" 30)" || return 1
	live_pid="$(sc_record_field "$live_rec" pid)"
	live_sid="$(sc_record_field "$live_rec" sessionId)"
	if ! sc_prompt_turn "$live_window" "$PROMPT" "$PROMPT_NEEDLE" "$live_sid" 90; then
		rs_obs "fact4: live session prompt did not complete"
	fi
	sc_snap_records fact4-before
	sc_mcp_snapshot fact4-before
	sc_transcript_structure fact4-before-original "$live_sid" "$(sc_transcript_of "$live_sid" || true)"
	sc_record_names >"$WORK/fact4-records-before.txt"
	sc_transcript_paths >"$WORK/fact4-transcripts-before.txt"
	sc_poll_start "$OUT/fact4-poll.jsonl" 150
	sleep 0.2
	local window="sc-live-resume"
	rs_window "$window" claude --model haiku --permission-mode default --resume "$live_sid"
	local new_rec="" new_pid="" new_sid="" new_name="" new_since="" new_kind="" new_job="" new_parked=""
	if new_rec="$(sc_wait_new_record "$WORK/fact4-records-before.txt" 30)"; then
		new_pid="$(sc_record_field "$new_rec" pid)"
		new_sid="$(sc_record_field "$new_rec" sessionId)"
		new_name="$(sc_record_field "$new_rec" name)"
		new_since="$(sc_record_field "$new_rec" sessionSince)"
		new_kind="$(sc_record_field "$new_rec" kind)"
		new_job="$(sc_record_field "$new_rec" jobId)"
		new_parked="$(sc_record_field "$new_rec" parkedJobId)"
		if ! sc_ready "$window" 45; then
			rs_obs "fact4: second process did not reach its input prompt within 45s"
		else
			rs_obs_mode "$window"
		fi
	else
		rs_obs "fact4: no new session record appeared for --resume of a running session within 30s"
		sc_pane_fields fact4-resume "$window"
	fi
	sleep 12
	sc_snap_records fact4-after
	sc_mcp_snapshot fact4-after
	sc_poll_stop
	sc_poll_timeline "$OUT/fact4-poll.jsonl" "$OUT/fact4-timeline.tsv"
	if [[ -n "$new_rec" ]]; then
		new_sid="$(sc_record_field "$new_rec" sessionId)"
		new_since="$(sc_record_field "$new_rec" sessionSince)"
		new_name="$(sc_record_field "$new_rec" name)"
		sc_transcript_structure fact4-after-second "$new_sid" "$(sc_transcript_of "$new_sid" || true)"
	fi
	sc_transcript_structure fact4-after-original "$live_sid" "$(sc_transcript_of "$live_sid" || true)"
	local same_id=unknown forked_count="" record_ms="" sid_record_ms="" transcript_ms="" original_sid_after original_status_after new_transcript_preexisting=no
	if [[ -n "$new_rec" ]]; then
		if [[ "$new_sid" == "$live_sid" ]]; then same_id=yes; else same_id=no; fi
		local new_transcript_path=""
		new_transcript_path="$(sc_transcript_of "$new_sid" || true)"
		if [[ -n "$new_transcript_path" ]] && grep -Fxq -- "$new_transcript_path" "$WORK/fact4-transcripts-before.txt"; then
			new_transcript_preexisting=yes
		fi
		forked_count="$(sc_forked_count "$OUT/transcript-fact4-after-second.txt" 2>/dev/null || true)"
		record_ms="$(sc_first_record_file_ms "$OUT/fact4-poll.jsonl" "$(basename "$new_rec")")"
		sid_record_ms="$(sc_first_record_sid_ms "$OUT/fact4-poll.jsonl" "$(basename "$new_rec")" "$new_sid")"
		if [[ "$new_transcript_preexisting" == yes ]]; then
			transcript_ms="<preexisting>"
		else
			transcript_ms="$(sc_first_transcript_ms "$OUT/fact4-poll.jsonl" "$new_sid")"
		fi
	else
		same_id="no-new-record"
	fi
	original_sid_after="$(sc_record_field "$live_rec" sessionId)"
	original_status_after="$(sc_record_field "$live_rec" status)"
	{
		printf 'fact=resume-running\n'
		printf 'original_pid=%s\n' "$live_pid"
		printf 'original_session_id_before=%s\n' "$live_sid"
		printf 'original_session_id_after=%s\n' "$original_sid_after"
		printf 'original_status_after=%s\n' "$original_status_after"
		printf 'second_record_file=%s\n' "$(basename "${new_rec:-none}")"
		printf 'second_pid=%s\n' "${new_pid:-<none>}"
		printf 'second_session_id=%s\n' "${new_sid:-<none>}"
		printf 'second_session_since=%s\n' "${new_since:-<absent>}"
		printf 'second_name=%s\n' "${new_name:-<none>}"
		printf 'second_kind=%s\n' "${new_kind:-<none>}"
		printf 'second_jobId=%s\n' "${new_job:-<none>}"
		printf 'second_parkedJobId=%s\n' "${new_parked:-<none>}"
		printf 'same_session_id=%s\n' "$same_id"
		printf 'second_transcript_preexisting=%s\n' "$new_transcript_preexisting"
		printf 'forkedFrom_count=%s\n' "${forked_count:-<none>}"
		printf 'second_record_first_ms=%s\n' "${record_ms:-<not-observed>}"
		printf 'second_new_session_id_first_ms=%s\n' "${sid_record_ms:-<not-observed>}"
		printf 'second_transcript_first_ms=%s\n' "${transcript_ms:-<not-observed>}"
		printf 'mcp_before=%s\n' "$(sc_mcp_pids_of "$OUT/mcp-fact4-before.tsv")"
		printf 'mcp_after=%s\n' "$(sc_mcp_pids_of "$OUT/mcp-fact4-after.tsv")"
		printf 'mcp_after_rows:\n'
		sc_mcp_rows "$OUT/mcp-fact4-after.tsv"
	} >"$OUT/fact4-summary.txt"
	rs_obs "fact4: second_pid=${new_pid:-<none>} second_sid=${new_sid:-<none>} same_id=$same_id forkedFrom_count=${forked_count:-<none>}"
	sc_exit_session "$window" "${new_pid:-}"
	sc_exit_session "$live_window" "$live_pid"
	return 0
}

# ---------------------------------------------------------------------------
# Fact 6: move to a background session (/bg or /background)
# ---------------------------------------------------------------------------

fact6() {
	local window="sc-bg" name="sc-bg" f
	if ! sc_start_session_window "$window" "$name"; then
		rs_obs "fact6: session did not start"
		return 1
	fi
	local rec pid sid
	rec="$(sc_wait_name "$name" 30)" || return 1
	pid="$(sc_record_field "$rec" pid)"
	sid="$(sc_record_field "$rec" sessionId)"
	if ! sc_prompt_turn "$window" "$PROMPT" "$PROMPT_NEEDLE" "$sid" 90; then
		rs_obs "fact6: prompt did not complete"
	fi
	sc_snap_records fact6-before
	sc_mcp_snapshot fact6-before
	sc_transcript_structure fact6-before-old "$sid" "$(sc_transcript_of "$sid" || true)"
	local base_file
	base_file="$(basename "$rec")"
	sc_record_names >"$WORK/fact6-records-before.txt"
	sc_poll_start "$OUT/fact6-poll.jsonl" 180
	sleep 0.2
	local method=/bg
	if sc_slash "$window" '/bg'; then
		printf 'action\t/bg\nenter_ms\t%s\n' "${SC_ENTER_MS:-}" >>"$OUT/fact6-events.tsv"
	else
		rs_obs "fact6: /bg could not be typed"
	fi
	local deadline=$((SECONDS + 15)) changed=no
	while ((SECONDS < deadline)); do
		local parked jobbed
		parked="$(sc_record_field "$rec" parkedJobId)"
		jobbed=no
		while IFS= read -r f; do
			[[ -n "$f" ]] || continue
			if ! grep -Fxq -- "$(basename "$f")" "$WORK/fact6-records-before.txt"; then
				if [[ -n "$(sc_record_field "$f" jobId)" ]]; then
					jobbed=yes
				fi
			fi
		done < <(find "$R/cfg/sessions" -maxdepth 1 -type f -name '*.json' 2>/dev/null | sort)
		if [[ -n "$parked" || "$jobbed" == yes ]]; then
			changed=yes
			break
		fi
		sleep 0.2
	done
	if [[ "$changed" == no ]]; then
		sc_pane_fields fact6-after-bg-attempt "$window"
		rs_obs "fact6: /bg did not change records within 15s; trying /background"
		rs_keys "$window" Escape 2>/dev/null || true
		sleep 1
		if ! sc_ready "$window" 10; then
			rs_keys "$window" Escape 2>/dev/null || true
			sleep 1
			sc_ready "$window" 10 || true
		fi
		method=/background
		if sc_slash "$window" '/background'; then
			printf 'action\t/background\nenter_ms\t%s\n' "${SC_ENTER_MS:-}" >>"$OUT/fact6-events.tsv"
		fi
		deadline=$((SECONDS + 30))
		while ((SECONDS < deadline)); do
			local parked jobbed
			parked="$(sc_record_field "$rec" parkedJobId)"
			jobbed=no
			while IFS= read -r f; do
				[[ -n "$f" ]] || continue
				if ! grep -Fxq -- "$(basename "$f")" "$WORK/fact6-records-before.txt"; then
					if [[ -n "$(sc_record_field "$f" jobId)" ]]; then
						jobbed=yes
					fi
				fi
			done < <(find "$R/cfg/sessions" -maxdepth 1 -type f -name '*.json' 2>/dev/null | sort)
			if [[ -n "$parked" || "$jobbed" == yes ]]; then
				changed=yes
				break
			fi
			sleep 0.2
		done
	fi
	sleep 4
	sc_snap_records fact6-after-bg
	sc_mcp_snapshot fact6-after-bg
	local base_parked base_sid_after base_status_after
	base_parked="$(sc_record_field "$rec" parkedJobId)"
	base_sid_after="$(sc_record_field "$rec" sessionId)"
	base_status_after="$(sc_record_field "$rec" status)"
	local base_present_after_bg=no
	if [[ -e "$rec" ]]; then base_present_after_bg=yes; fi
	# Locate the background record whose jobId matches the parked mark, or a new record with a jobId.
	local bg_rec="" f candidate=""
	if [[ -n "$base_parked" ]]; then
		while IFS= read -r f; do
			[[ -n "$f" ]] || continue
			if [[ "$(sc_record_field "$f" jobId)" == "$base_parked" ]]; then
				bg_rec="$f"
				break
			fi
		done < <(find "$R/cfg/sessions" -maxdepth 1 -type f -name '*.json' 2>/dev/null | sort)
	fi
	if [[ -z "$bg_rec" || ! -e "$bg_rec" ]]; then
		local deadline2=$((SECONDS + 20))
		while ((SECONDS < deadline2)); do
			while IFS= read -r f; do
				[[ -n "$f" ]] || continue
				candidate="$(basename "$f")"
				if ! grep -Fxq -- "$candidate" "$WORK/fact6-records-before.txt" && [[ -n "$(sc_record_field "$f" jobId)" ]]; then
					bg_rec="$f"
					break
				fi
			done < <(find "$R/cfg/sessions" -maxdepth 1 -type f -name '*.json' 2>/dev/null | sort)
			[[ -n "$bg_rec" ]] && break
			sleep 0.2
		done
	fi
	local bg_pid="" bg_sid="" bg_job="" bg_name="" bg_kind=""
	if [[ -n "$bg_rec" && -e "$bg_rec" ]]; then
		bg_pid="$(sc_record_field "$bg_rec" pid)"
		bg_sid="$(sc_record_field "$bg_rec" sessionId)"
		bg_job="$(sc_record_field "$bg_rec" jobId)"
		bg_name="$(sc_record_field "$bg_rec" name)"
		bg_kind="$(sc_record_field "$bg_rec" kind)"
	fi
	if [[ -n "$bg_sid" ]]; then
		sc_transcript_structure fact6-after-bg-new "$bg_sid" "$(sc_transcript_of "$bg_sid" || true)"
	fi
	sc_transcript_structure fact6-after-bg-old "$sid" "$(sc_transcript_of "$sid" || true)"
	# Esc in the original window.
	local base_window_present=no
	if sc_window_exists "$window"; then
		base_window_present=yes
		rs_keys "$window" Escape 2>/dev/null || true
	fi
	sleep 3
	sc_snap_records fact6-after-esc-base
	local parked_after_esc base_present_after_esc=no
	if [[ -e "$rec" ]]; then base_present_after_esc=yes; fi
	parked_after_esc="$(sc_record_field "$rec" parkedJobId)"
	# Attach to the running background session.
	local attach_window="sc-bg-attach" attach_window2="sc-bg-attach2"
	local attach_id="" attach_kind="" attach_ok=no
	if [[ -n "$bg_job" ]]; then
		attach_id="$bg_job"
		attach_kind=jobId
	elif [[ -n "$bg_sid" ]]; then
		attach_id="$bg_sid"
		attach_kind=sessionId
	fi
	if [[ -n "$attach_id" ]]; then
		rs_window "$attach_window" claude attach "$attach_id"
		sleep 4
		if sc_window_exists "$attach_window"; then
			if sc_ready "$attach_window" 25; then
				attach_ok=yes
			else
				sc_pane_fields fact6-attach-jobid "$attach_window"
				attach_ok="window-open"
			fi
		else
			sc_pane_fields fact6-attach-jobid "$attach_window"
			if [[ "$attach_kind" == jobId && -n "$bg_sid" ]]; then
				attach_id="$bg_sid"
				attach_kind=sessionId
				rs_window "$attach_window2" claude attach "$attach_id"
				sleep 4
				if sc_window_exists "$attach_window2"; then
					if sc_ready "$attach_window2" 25; then
						attach_ok=yes
					else
						sc_pane_fields fact6-attach-sessionid "$attach_window2"
						attach_ok="window-open"
					fi
					attach_window="$attach_window2"
				else
					sc_pane_fields fact6-attach-sessionid "$attach_window2"
				fi
			fi
		fi
	else
		rs_obs "fact6: no background jobId or sessionId to attach to"
	fi
	sleep 5
	sc_snap_records fact6-after-attach
	local parked_after_attach base_present_after_attach=no
	if [[ -e "$rec" ]]; then base_present_after_attach=yes; fi
	parked_after_attach="$(sc_record_field "$rec" parkedJobId)"
	if [[ "$attach_ok" != no ]] && sc_window_exists "$attach_window"; then
		rs_keys "$attach_window" Escape 2>/dev/null || true
		sleep 3
	fi
	sc_snap_records fact6-after-esc-attach
	sc_mcp_snapshot fact6-after
	sc_poll_stop
	sc_poll_timeline "$OUT/fact6-poll.jsonl" "$OUT/fact6-timeline.tsv"
	local parked_after_attach_esc parked_final base_present_after_attach_esc=no base_present_final=no
	if [[ -e "$rec" ]]; then base_present_after_attach_esc=yes; fi
	if [[ -e "$rec" ]]; then base_present_final=yes; fi
	parked_after_attach_esc="$(sc_record_field "$rec" parkedJobId)"
	parked_final="$(sc_record_field "$rec" parkedJobId)"
	jq -r --arg f "$base_file" '
		select(.event == "records")
		| .observed_at_ms as $t
		| .records[] | select(.file == $f)
		| [$t, (.parkedJobId // ""), (.sessionId // ""), (.name // ""), (.kind // ""), (.jobId // ""), (.status // "")]
		| @tsv' "$OUT/fact6-poll.jsonl" >"$OUT/fact6-base-record-timeline.tsv" 2>/dev/null || true
	jq -r '
		select(.event == "records")
		| .observed_at_ms as $t
		| .records[] | select((.jobId // "") != "")
		| [$t, .file, (.pid // ""), (.sessionId // ""), (.jobId // ""), (.parkedJobId // ""), (.name // ""), (.kind // ""), (.status // "")]
		| @tsv' "$OUT/fact6-poll.jsonl" >"$OUT/fact6-job-record-timeline.tsv" 2>/dev/null || true
	local first_parked first_job cleared_parked diff order mcp_first transcript_first
	local base_removed_ms base_last_status
	first_parked="$(awk -F'\t' '$2 != "" { print $1; exit }' "$OUT/fact6-base-record-timeline.tsv" 2>/dev/null || true)"
	first_job="$(awk -F'\t' 'NF { print $1; exit }' "$OUT/fact6-job-record-timeline.tsv" 2>/dev/null || true)"
	cleared_parked="$(awk -F'\t' 'BEGIN{s=0} $2 != "" { if (!s) s=1 } s && $2 == "" { print $1; exit }' "$OUT/fact6-base-record-timeline.tsv" 2>/dev/null || true)"
	base_removed_ms="$(jq -r --arg f "$base_file" '
		select(.event == "records")
		| select(([.records[].file] | index($f)) == null)
		| .observed_at_ms' "$OUT/fact6-poll.jsonl" 2>/dev/null | head -n 1 || true)"
	base_last_status="$(awk -F'\t' 'NF { s=$7 } END { print s }' "$OUT/fact6-base-record-timeline.tsv" 2>/dev/null || true)"
	diff=""
	order=""
	if [[ "$first_parked" =~ ^[0-9]+$ && "$first_job" =~ ^[0-9]+$ ]]; then
		diff=$((first_job - first_parked))
		if ((first_parked <= first_job)); then order="parked-then-job"; else order="job-then-parked"; fi
	elif [[ "$first_parked" =~ ^[0-9]+$ ]]; then
		order="parked-only"
	elif [[ "$first_job" =~ ^[0-9]+$ ]]; then
		order="job-only"
	else
		order="neither-observed"
	fi
	if [[ -n "$bg_sid" ]]; then
		mcp_first="$(sc_first_mcp_env_ms "$OUT/fact6-poll.jsonl" "$bg_sid")"
		transcript_first="$(sc_first_transcript_ms "$OUT/fact6-poll.jsonl" "$bg_sid")"
	else
		mcp_first=""
		transcript_first=""
	fi
	{
		printf 'fact=background-move\n'
		printf 'method=%s\n' "$method"
		printf 'base_window_present=%s\n' "$base_window_present"
		printf 'base_file=%s\n' "$base_file"
		printf 'base_pid=%s\n' "$pid"
		printf 'base_session_id_before=%s\n' "$sid"
		printf 'base_session_id_after=%s\n' "$base_sid_after"
		printf 'base_status_after=%s\n' "$base_status_after"
		printf 'base_parkedJobId_first_ms=%s\n' "${first_parked:-<not-observed>}"
		printf 'base_record_removed_ms=%s\n' "${base_removed_ms:-<not-observed>}"
		printf 'base_last_status=%s\n' "${base_last_status:-<none>}"
		printf 'background_record_first_jobId_ms=%s\n' "${first_job:-<not-observed>}"
		printf 'order=%s\n' "$order"
		printf 'job_minus_parked_ms=%s\n' "${diff:-<not-computable>}"
		printf 'base_record_present_after_bg=%s\n' "$base_present_after_bg"
		printf 'base_record_present_after_esc=%s\n' "$base_present_after_esc"
		printf 'base_record_present_after_attach=%s\n' "$base_present_after_attach"
		printf 'base_record_present_after_attach_esc=%s\n' "$base_present_after_attach_esc"
		printf 'base_record_present_final=%s\n' "$base_present_final"
		printf 'base_parkedJobId_after_bg=%s\n' "${base_parked:-<absent>}"
		printf 'base_parkedJobId_after_esc=%s\n' "${parked_after_esc:-<absent>}"
		printf 'base_parkedJobId_after_attach=%s\n' "${parked_after_attach:-<absent>}"
		printf 'base_parkedJobId_after_attach_esc=%s\n' "${parked_after_attach_esc:-<absent>}"
		printf 'base_parkedJobId_final=%s\n' "${parked_final:-<absent>}"
		printf 'parkedJobId_cleared_ms=%s\n' "${cleared_parked:-<not-observed>}"
		printf 'background_record_file=%s\n' "$(basename "${bg_rec:-none}")"
		printf 'background_pid=%s\n' "${bg_pid:-<none>}"
		printf 'background_session_id=%s\n' "${bg_sid:-<none>}"
		printf 'background_jobId=%s\n' "${bg_job:-<none>}"
		printf 'background_name=%s\n' "${bg_name:-<none>}"
		printf 'background_kind=%s\n' "${bg_kind:-<none>}"
		printf 'background_mcp_first_env_ms=%s\n' "${mcp_first:-<not-observed>}"
		printf 'background_transcript_first_ms=%s\n' "${transcript_first:-<not-observed>}"
		printf 'base_transcript_continued_in_count=%s\n' "$(sc_continued_count "$OUT/transcript-fact6-after-bg-old.txt" 2>/dev/null || true)"
		printf 'attach_id_kind=%s\n' "${attach_kind:-<none>}"
		printf 'attach_ok=%s\n' "$attach_ok"
		printf 'mcp_before=%s\n' "$(sc_mcp_pids_of "$OUT/mcp-fact6-before.tsv")"
		printf 'mcp_after=%s\n' "$(sc_mcp_pids_of "$OUT/mcp-fact6-after.tsv")"
		printf 'mcp_after_rows:\n'
		sc_mcp_rows "$OUT/mcp-fact6-after.tsv"
	} >"$OUT/fact6-summary.txt"
	rs_obs "fact6: method=$method order=$order parked_first=${first_parked:-none} job_first=${first_job:-none} parked_final=${parked_final:-<absent>} attach_ok=$attach_ok"
	sc_exit_session "$window" "$pid"
	return 0
}

# ---------------------------------------------------------------------------
# Fact 3: /fork and --fork-session
# ---------------------------------------------------------------------------

sc_fact3_fork_session() {
	local base_window="sc-fs-base" base_name="sc-fs-base"
	if ! sc_start_session_window "$base_window" "$base_name"; then
		rs_obs "fact3 --fork-session: base session did not start"
		return 1
	fi
	local rec pid sid
	rec="$(sc_wait_name "$base_name" 30)" || return 1
	pid="$(sc_record_field "$rec" pid)"
	sid="$(sc_record_field "$rec" sessionId)"
	if ! sc_prompt_turn "$base_window" "$PROMPT" "$PROMPT_NEEDLE" "$sid" 90; then
		rs_obs "fact3 --fork-session: base prompt did not complete"
	fi
	sc_snap_records fact3-fs-base
	sc_mcp_snapshot fact3-fs-base
	sc_transcript_structure fact3-fs-base "$sid" "$(sc_transcript_of "$sid" || true)"
	sc_exit_session "$base_window" "$pid"
	sleep 1
	sc_record_names >"$WORK/fact3-fs-records-before.txt"
	sc_transcript_paths >"$WORK/fact3-fs-transcripts-before.txt"
	sc_poll_start "$OUT/fact3-fs-poll.jsonl" 150
	sleep 0.2
	local window="sc-fs"
	rs_window "$window" claude --model haiku --permission-mode default --resume "$sid" --fork-session
	local new_rec="" new_pid="" new_sid="" new_name="" new_since="" new_kind="" new_job="" new_parked=""
	local ready_ok=no
	if new_rec="$(sc_wait_new_record "$WORK/fact3-fs-records-before.txt" 30)"; then
		new_pid="$(sc_record_field "$new_rec" pid)"
		new_sid="$(sc_record_field "$new_rec" sessionId)"
		new_kind="$(sc_record_field "$new_rec" kind)"
		if ! sc_ready "$window" 45; then
			rs_obs "fact3 --fork-session: process did not reach its input prompt within 45s"
		else
			ready_ok=yes
			rs_obs_mode "$window"
		fi
		if [[ -n "$new_rec" ]]; then
			new_sid="$(sc_record_field "$new_rec" sessionId)"
		fi
		if [[ "$ready_ok" == yes && -n "$new_sid" ]]; then
			local prompt_start
			prompt_start="$(rs_now_ms)"
			if sc_prompt_turn "$window" "$PROMPT" "$PROMPT_NEEDLE" "$new_sid" 90; then
				printf 'action\tprompt\nstart_ms\t%s\nend_ms\t%s\n' "$prompt_start" "$(rs_now_ms)" >>"$OUT/fact3-fs-events.tsv"
			else
				rs_obs "fact3 --fork-session: prompt did not complete"
			fi
		fi
	else
		rs_obs "fact3 --fork-session: no new record appeared within 30s"
		sc_pane_fields fact3-fs "$window"
	fi
	sleep 6
	sc_snap_records fact3-fs-after
	sc_mcp_snapshot fact3-fs-after
	sc_poll_stop
	sc_poll_timeline "$OUT/fact3-fs-poll.jsonl" "$OUT/fact3-fs-timeline.tsv"
	local forked_count="" record_ms="" sid_ms="" transcript_ms="" same_id=unknown new_transcript_preexisting=no
	if [[ -n "$new_rec" ]]; then
		new_sid="$(sc_record_field "$new_rec" sessionId)"
		new_since="$(sc_record_field "$new_rec" sessionSince)"
		new_name="$(sc_record_field "$new_rec" name)"
		new_kind="$(sc_record_field "$new_rec" kind)"
		new_job="$(sc_record_field "$new_rec" jobId)"
		new_parked="$(sc_record_field "$new_rec" parkedJobId)"
		if [[ "$new_sid" == "$sid" ]]; then same_id=yes; else same_id=no; fi
		local new_transcript_path=""
		new_transcript_path="$(sc_transcript_of "$new_sid" || true)"
		if [[ -n "$new_transcript_path" ]] && grep -Fxq -- "$new_transcript_path" "$WORK/fact3-fs-transcripts-before.txt"; then
			new_transcript_preexisting=yes
		fi
		sc_transcript_structure fact3-fs-new "$new_sid" "$new_transcript_path"
		forked_count="$(sc_forked_count "$OUT/transcript-fact3-fs-new.txt" 2>/dev/null || true)"
		record_ms="$(sc_first_record_file_ms "$OUT/fact3-fs-poll.jsonl" "$(basename "$new_rec")")"
		sid_ms="$(sc_first_record_sid_ms "$OUT/fact3-fs-poll.jsonl" "$(basename "$new_rec")" "$new_sid")"
		if [[ "$new_transcript_preexisting" == yes ]]; then
			transcript_ms="<preexisting>"
		else
			transcript_ms="$(sc_first_transcript_ms "$OUT/fact3-fs-poll.jsonl" "$new_sid")"
		fi
	else
		same_id="no-new-record"
	fi
	sc_transcript_structure fact3-fs-base-after "$sid" "$(sc_transcript_of "$sid" || true)"
	local base_forked_count base_continued_count
	base_forked_count="$(sc_forked_count "$OUT/transcript-fact3-fs-base-after.txt" 2>/dev/null || true)"
	base_continued_count="$(sc_continued_count "$OUT/transcript-fact3-fs-base-after.txt" 2>/dev/null || true)"
	{
		printf 'fact=fork-session-flag\n'
		printf 'base_pid=%s\n' "$pid"
		printf 'base_session_id=%s\n' "$sid"
		printf 'base_transcript_forkedFrom_count=%s\n' "${base_forked_count:-0}"
		printf 'base_transcript_continued_in_count=%s\n' "${base_continued_count:-0}"
		printf 'new_record_file=%s\n' "$(basename "${new_rec:-none}")"
		printf 'new_pid=%s\n' "${new_pid:-<none>}"
		printf 'new_session_id=%s\n' "${new_sid:-<none>}"
		printf 'new_session_since=%s\n' "${new_since:-<absent>}"
		printf 'new_name=%s\n' "${new_name:-<none>}"
		printf 'new_kind=%s\n' "${new_kind:-<none>}"
		printf 'new_jobId=%s\n' "${new_job:-<none>}"
		printf 'new_parkedJobId=%s\n' "${new_parked:-<none>}"
		printf 'same_session_id=%s\n' "$same_id"
		printf 'new_transcript_preexisting=%s\n' "$new_transcript_preexisting"
		printf 'new_transcript_forkedFrom_count=%s\n' "${forked_count:-<none>}"
		printf 'new_record_first_ms=%s\n' "${record_ms:-<not-observed>}"
		printf 'new_session_id_first_ms=%s\n' "${sid_ms:-<not-observed>}"
		printf 'new_transcript_first_ms=%s\n' "${transcript_ms:-<not-observed>}"
		printf 'mcp_after=%s\n' "$(sc_mcp_pids_of "$OUT/mcp-fact3-fs-after.tsv")"
		printf 'mcp_after_rows:\n'
		sc_mcp_rows "$OUT/mcp-fact3-fs-after.tsv"
	} >"$OUT/fact3-fork-session-summary.txt"
	rs_obs "fact3 --fork-session: new_pid=${new_pid:-<none>} new_sid=${new_sid:-<none>} same_id=$same_id forkedFrom_count=${forked_count:-<none>}"
	sc_exit_session "$window" "${new_pid:-}"
	return 0
}

sc_fact3_slash_fork() {
	local base_window="sc-fork-base" base_name="sc-fork-base" f
	if ! sc_start_session_window "$base_window" "$base_name"; then
		rs_obs "fact3 /fork: base session did not start"
		return 1
	fi
	local rec pid sid
	rec="$(sc_wait_name "$base_name" 30)" || return 1
	pid="$(sc_record_field "$rec" pid)"
	sid="$(sc_record_field "$rec" sessionId)"
	if ! sc_prompt_turn "$base_window" "$PROMPT" "$PROMPT_NEEDLE" "$sid" 90; then
		rs_obs "fact3 /fork: base prompt did not complete"
	fi
	sc_snap_records fact3-fork-base
	sc_mcp_snapshot fact3-fork-base
	sc_transcript_structure fact3-fork-base "$sid" "$(sc_transcript_of "$sid" || true)"
	sc_record_names >"$WORK/fact3-fork-records-before.txt"
	sc_poll_start "$OUT/fact3-fork-poll.jsonl" 180
	sleep 0.2
	local method=/fork
	if sc_slash "$base_window" '/fork'; then
		printf 'action\t/fork\nenter_ms\t%s\n' "${SC_ENTER_MS:-}" >>"$OUT/fact3-fork-events.tsv"
	else
		rs_obs "fact3 /fork: /fork could not be typed"
	fi
	local deadline=$((SECONDS + 20)) changed=no new_rec="" new_sid="" base_sid_after="" base_parked=""
	while ((SECONDS < deadline)); do
		new_rec=""
		while IFS= read -r f; do
			[[ -n "$f" ]] || continue
			if ! grep -Fxq -- "$(basename "$f")" "$WORK/fact3-fork-records-before.txt"; then
				new_rec="$f"
				break
			fi
		done < <(find "$R/cfg/sessions" -maxdepth 1 -type f -name '*.json' 2>/dev/null | sort)
		base_sid_after="$(sc_record_field "$rec" sessionId)"
		base_parked="$(sc_record_field "$rec" parkedJobId)"
		if [[ -n "$new_rec" || ( -n "$base_sid_after" && "$base_sid_after" != "$sid" ) || -n "$base_parked" ]]; then
			changed=yes
			break
		fi
		sleep 0.2
	done
	if [[ "$changed" == no ]]; then
		sc_pane_fields fact3-fork-attempt "$base_window"
		if [[ -f "$OUT/pane-flags-fact3-fork-attempt.txt" ]] && grep -qF $'present\tUsage: /fork' "$OUT/pane-flags-fact3-fork-attempt.txt"; then
			rs_obs "fact3 /fork: /fork printed a usage line; trying /fork probe"
			method='/fork probe'
			sc_slash "$base_window" '/fork probe'
			printf 'action\t/fork probe\nenter_ms\t%s\n' "${SC_ENTER_MS:-}" >>"$OUT/fact3-fork-events.tsv"
		else
			rs_obs "fact3 /fork: no record change within 20s; sending Enter once"
			method="/fork-enter"
			rs_keys "$base_window" Enter 2>/dev/null || true
		fi
		deadline=$((SECONDS + 20))
		while ((SECONDS < deadline)); do
			new_rec=""
			while IFS= read -r f; do
				[[ -n "$f" ]] || continue
				if ! grep -Fxq -- "$(basename "$f")" "$WORK/fact3-fork-records-before.txt"; then
					new_rec="$f"
					break
				fi
			done < <(find "$R/cfg/sessions" -maxdepth 1 -type f -name '*.json' 2>/dev/null | sort)
			base_sid_after="$(sc_record_field "$rec" sessionId)"
			base_parked="$(sc_record_field "$rec" parkedJobId)"
			if [[ -n "$new_rec" || ( -n "$base_sid_after" && "$base_sid_after" != "$sid" ) || -n "$base_parked" ]]; then
				changed=yes
				break
			fi
			sleep 0.2
		done
	fi
	if [[ "$changed" == yes ]]; then
		# Allow the fork's transcript or record switch to settle.
		sleep 12
	fi
	sc_snap_records fact3-fork-after
	sc_mcp_snapshot fact3-fork-after
	local new_pid="" new_name="" new_kind="" new_job="" new_parked="" new_since=""
	if [[ -n "$new_rec" && -e "$new_rec" ]]; then
		new_pid="$(sc_record_field "$new_rec" pid)"
		new_sid="$(sc_record_field "$new_rec" sessionId)"
		new_name="$(sc_record_field "$new_rec" name)"
		new_kind="$(sc_record_field "$new_rec" kind)"
		new_job="$(sc_record_field "$new_rec" jobId)"
		new_parked="$(sc_record_field "$new_rec" parkedJobId)"
		new_since="$(sc_record_field "$new_rec" sessionSince)"
	else
		base_sid_after="$(sc_record_field "$rec" sessionId)"
		if [[ -n "$base_sid_after" && "$base_sid_after" != "$sid" ]]; then
			new_sid="$base_sid_after"
			new_since="$(sc_record_field "$rec" sessionSince)"
		fi
	fi
	if [[ -n "$new_sid" && "$new_sid" != "$sid" ]]; then
		sc_wait_transcript "$new_sid" 10 || true
	fi
	sc_poll_stop
	sc_poll_timeline "$OUT/fact3-fork-poll.jsonl" "$OUT/fact3-fork-timeline.tsv"
	local new_transcript_file="$OUT/transcript-fact3-fork-new.txt" forked_count="" record_ms="" sid_ms="" transcript_ms=""
	if [[ -n "$new_sid" && "$new_sid" != "$sid" ]]; then
		sc_transcript_structure fact3-fork-new "$new_sid" "$(sc_transcript_of "$new_sid" || true)"
		forked_count="$(sc_forked_count "$new_transcript_file" 2>/dev/null || true)"
		transcript_ms="$(sc_first_transcript_ms "$OUT/fact3-fork-poll.jsonl" "$new_sid")"
	fi
	base_sid_after="$(sc_record_field "$rec" sessionId)"
	base_parked="$(sc_record_field "$rec" parkedJobId)"
	local base_base_file base_new_sid_ms=""
	base_base_file="$(basename "$rec")"
	if [[ -n "$new_rec" ]]; then
		record_ms="$(sc_first_record_file_ms "$OUT/fact3-fork-poll.jsonl" "$(basename "$new_rec")")"
		sid_ms="$(sc_first_record_sid_ms "$OUT/fact3-fork-poll.jsonl" "$(basename "$new_rec")" "$new_sid")"
	fi
	if [[ -n "$new_sid" ]]; then
		base_new_sid_ms="$(sc_first_record_sid_ms "$OUT/fact3-fork-poll.jsonl" "$base_base_file" "$new_sid")"
	fi
	sc_transcript_structure fact3-fork-base-after "$sid" "$(sc_transcript_of "$sid" || true)"
	local base_forked base_continued
	base_forked="$(sc_forked_count "$OUT/transcript-fact3-fork-base-after.txt" 2>/dev/null || true)"
	base_continued="$(sc_continued_count "$OUT/transcript-fact3-fork-base-after.txt" 2>/dev/null || true)"
	{
		printf 'fact=slash-fork\n'
		printf 'method=%s\n' "$method"
		printf 'base_file=%s\n' "$(basename "$rec")"
		printf 'base_pid=%s\n' "$pid"
		printf 'base_session_id_before=%s\n' "$sid"
		printf 'base_session_id_after=%s\n' "$base_sid_after"
		printf 'base_parkedJobId=%s\n' "${base_parked:-<absent>}"
		printf 'base_transcript_forkedFrom_count=%s\n' "${base_forked:-0}"
		printf 'base_transcript_continued_in_count=%s\n' "${base_continued:-0}"
		printf 'new_record_file=%s\n' "$(basename "${new_rec:-none}")"
		printf 'new_pid=%s\n' "${new_pid:-<none>}"
		printf 'new_session_id=%s\n' "${new_sid:-<none>}"
		printf 'new_session_since=%s\n' "${new_since:-<absent>}"
		printf 'new_name=%s\n' "${new_name:-<none>}"
		printf 'new_kind=%s\n' "${new_kind:-<none>}"
		printf 'new_jobId=%s\n' "${new_job:-<none>}"
		printf 'new_parkedJobId=%s\n' "${new_parked:-<none>}"
		printf 'new_transcript_forkedFrom_count=%s\n' "${forked_count:-<not-observed>}"
		printf 'new_record_first_ms=%s\n' "${record_ms:-<not-observed>}"
		printf 'new_session_id_first_ms=%s\n' "${sid_ms:-<not-observed>}"
		printf 'base_record_new_session_id_first_ms=%s\n' "${base_new_sid_ms:-<not-observed>}"
		printf 'new_transcript_first_ms=%s\n' "${transcript_ms:-<not-observed>}"
		printf 'mcp_after=%s\n' "$(sc_mcp_pids_of "$OUT/mcp-fact3-fork-after.tsv")"
		printf 'mcp_after_rows:\n'
		sc_mcp_rows "$OUT/mcp-fact3-fork-after.tsv"
	} >"$OUT/fact3-fork-summary.txt"
	rs_obs "fact3 /fork: method=$method new_pid=${new_pid:-<none>} new_sid=${new_sid:-<none>} forkedFrom_count=${forked_count:-<not-observed>} base_parked=${base_parked:-<absent>}"
	sc_exit_session "$base_window" "$pid"
	return 0
}

fact3() {
	sc_fact3_fork_session || true
	sc_fact3_slash_fork || true
	return 0
}

# ---------------------------------------------------------------------------
# Run every fact. Fact 1 failing before the first session becomes ready is a
# prerequisite failure; every other failure is recorded and the rest proceed.
# ---------------------------------------------------------------------------

set +e
fact1
rc1=$?
set -e
if ((rc1 == 2)); then
	rs_obs "prerequisite failure: Claude Code session did not start"
	exit 1
fi
if ((rc1 != 0)); then
	rs_obs "fact1 finished with status $rc1; continuing"
fi

sc_run_fact() {
	local name="$1"
	shift
	set +e
	"$@"
	local rc=$?
	set -e
	if ((rc != 0)); then
		rs_obs "fact $name finished with status $rc; continuing"
	fi
	return 0
}

sc_run_fact 7 fact7
sc_run_fact 2 fact2
sc_run_fact 5 fact5
sc_run_fact 4 fact4
sc_run_fact 6 fact6
sc_run_fact 3 fact3

rs_obs "session-continuation probe finished"
exit 0
