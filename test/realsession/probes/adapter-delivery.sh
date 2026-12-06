#!/usr/bin/env bash
# shellcheck source-path=SCRIPTDIR
# shellcheck source=lib.sh
#
# Question: without an inbound policy, is a frame written by a session's own
# MCP server (the inboxstub stand-in) delivered into the conversation without
# approval, with auth none and with the child token, in an ordinary session, a
# --dangerously-skip-permissions session and a headless one; does the signature
# it wrote show in the transcript record and on the pane; does an idle ordinary
# session start a turn on such a frame without input; and do an explicit hold
# and an explicit refuse govern those frames?
#
# Output ($OUT/summary.txt):
#   token_present
#   {ordinary,bypass,headless,headless_bp}_{none,token}_{delivered,dialog,origin}
#   order_a_{1,2,3}_{token,none}   (token first, then without it, one session)
#   fresh_token_{1,2,3}, fresh_none_{1,2,3}   (one write in a fresh session)
#   signature_written, signature_in_record
#   signature_on_pane   full-display, truncated-display, not-shown, or unknown
#   idle_wake_turn, idle_wake_ms
#   hold_{none,token}_{delivered,held_notice}
#   refuse_{none,token}_delivered
#
# A headless session started with --dangerously-skip-permissions is the case in
# which a writer the session does not recognise may be dropped, so it decides
# whether the token is needed; the headless session in default mode stays as a
# baseline that does not discriminate.
#
# The order and fresh variants separate write order from authentication in a
# headless --dangerously-skip-permissions session with no inbound policy:
# order_a_N writes the token first and then the write without it in one
# session, fresh_token_N and fresh_none_N make one write each in a fresh
# session. Each is delivered (the peer record appeared), dropped (no record
# within 60 s while the precondition held) or unknown (the session was not
# confirmed idle before the write or, for the second write of a pair, the first
# write's result record never appeared).
#
# Linux only: the probe is registered in the Linux job only, so no question is
# answered on macOS; its millisecond clock uses GNU date's %3N, which macOS
# date lacks.
source "$(dirname "$0")/lib.sh"

SIGNATURE='delivery-sender@hostX'
MODEL_PROMPT='Reply with the single word ready-ok and nothing else.'

mkdir -p "$OUT"

now_ms() { date +%s%3N; }

# Every answer starts at unknown (or n/a where a scenario has no such step) and
# is filled as it is measured; write_summary runs on every exit path so a run
# that stops early still reports each key.
token_present=unknown
signature_written="$SIGNATURE"
signature_in_record=unknown
signature_on_pane=unknown
idle_wake_turn=unknown
idle_wake_ms=''

declare -A DELIVERED=() DIALOG=() ORIGIN=()
for s in ordinary bypass headless headless_bp; do
	for a in none token; do
		DELIVERED["$s-$a"]=unknown
		DIALOG["$s-$a"]=unknown
		ORIGIN["$s-$a"]=n/a
	done
done
# A headless session has no pane and no approval UI, so its dialog answer is n/a.
DIALOG[headless-none]=n/a
DIALOG[headless-token]=n/a
DIALOG[headless_bp-none]=n/a
DIALOG[headless_bp-token]=n/a

declare -A HOLD_DELIVERED=() HOLD_NOTICE=() REFUSE_DELIVERED=()
for a in none token; do
	HOLD_DELIVERED["$a"]=unknown
	HOLD_NOTICE["$a"]=unknown
	REFUSE_DELIVERED["$a"]=unknown
done

# Outcomes of the order and fresh variants, each delivered, dropped or unknown.
declare -A ORDER_OUTCOME=()
for i in 1 2 3; do
	ORDER_OUTCOME["order_a_${i}_token"]=unknown
	ORDER_OUTCOME["order_a_${i}_none"]=unknown
	ORDER_OUTCOME["fresh_token_${i}"]=unknown
	ORDER_OUTCOME["fresh_none_${i}"]=unknown
done

write_summary() {
	[[ -d "$OUT" ]] || return 0
	{
		printf 'token_present=%s\n' "$token_present"
		for s in ordinary bypass headless headless_bp; do
			for a in none token; do
				printf '%s_%s_delivered=%s\n' "$s" "$a" "${DELIVERED["$s-$a"]}"
				printf '%s_%s_dialog=%s\n' "$s" "$a" "${DIALOG["$s-$a"]}"
				printf '%s_%s_origin=%s\n' "$s" "$a" "${ORIGIN["$s-$a"]}"
			done
		done
		printf 'signature_written=%s\n' "$signature_written"
		printf 'signature_in_record=%s\n' "$signature_in_record"
		printf 'signature_on_pane=%s\n' "$signature_on_pane"
		printf 'idle_wake_turn=%s\n' "$idle_wake_turn"
		printf 'idle_wake_ms=%s\n' "$idle_wake_ms"
		for a in none token; do
			printf 'hold_%s_delivered=%s\n' "$a" "${HOLD_DELIVERED["$a"]}"
			printf 'hold_%s_held_notice=%s\n' "$a" "${HOLD_NOTICE["$a"]}"
		done
		for a in none token; do
			printf 'refuse_%s_delivered=%s\n' "$a" "${REFUSE_DELIVERED["$a"]}"
		done
		local i key
		for i in 1 2 3; do
			for key in "order_a_${i}_token" "order_a_${i}_none" "fresh_token_${i}" "fresh_none_${i}"; do
				printf '%s=%s\n' "$key" "${ORDER_OUTCOME["$key"]}"
			done
		done
	} >"$OUT/summary.txt"
}
rs_on_exit write_summary

# mcp_config writes an --mcp-config file that starts the stand-in once for one
# session and prints the file's path.
mcp_config() {
	local name="$1" log="$2" ctl="$3"
	local path="$OUT/mcp-$name.json"
	jq -n --arg bin "$R/bin/rsprobe" --arg log "$log" --arg ctl "$ctl" \
		'{mcpServers: {adapterstub: {command: $bin, args: ["inboxstub", "--log", $log, "--ctl", $ctl]}}}' >"$path"
	printf '%s\n' "$path"
}

window_exists() {
	tmux -L "$TMUX_SERVER" list-windows -F '#{window_name}' 2>/dev/null | grep -qxF -- "$1"
}

# wait_standin waits until the stand-in has bound its control socket and logged
# its start event; either alone is not proof that the tool interface is up.
wait_standin() {
	local log="$1" ctl="$2" seconds="$3"
	local deadline=$((SECONDS + seconds))
	while ((SECONDS < deadline)); do
		if [[ -S "$ctl" ]] && [[ -f "$log" ]] && grep -q '"event":"start"' "$log" 2>/dev/null; then
			return 0
		fi
		sleep 0.2
	done
	return 1
}

# save_standin_token exports a stand-in's child token into TOKEN_DIR as soon as
# the stand-in is ready. A stand-in may exit before the exit hook runs, and
# export-token then fails; saving the token now keeps it available to the exit
# scan. The value is never printed.
save_standin_token() {
	local ctl="$1" tag file reply
	tag="$(basename "$ctl" .ctl)"
	file="$TOKEN_DIR/$tag.token"
	rm -f "$file"
	reply="$("$R/run" rsprobe inboxstub call --ctl "$ctl" \
		"$(jq -cn --arg path "$file" '{op: "export-token", path: $path}')" 2>&1)" || true
	if [[ ! -s "$file" ]]; then
		rs_obs "$tag: export-token produced no token while the stand-in was ready (${reply:-no reply})"
		return 1
	fi
	return 0
}

# standin_token_present prints yes, no or unknown from the stand-in's start
# event; the key's value is never read or printed.
standin_token_present() {
	local log="$1" value
	value="$(jq -r 'select(.event == "start") | .token_present' "$log" 2>/dev/null | head -n 1 || true)"
	case "$value" in
	true) printf 'yes\n' ;;
	false) printf 'no\n' ;;
	*) printf 'unknown\n' ;;
	esac
}

# standin_write asks the stand-in to write one frame and prints its response.
# It returns non-zero when the stand-in reports that the write did not succeed.
standin_write() {
	local ctl="$1" auth="$2" body="$3" request reply
	request="$(jq -nc --arg auth "$auth" --arg from "$SIGNATURE" --arg body "$body" \
		'{op: "write", auth: $auth, from_name: $from, body: $body}')"
	reply="$("$R/run" rsprobe inboxstub call --ctl "$ctl" "$request")" && {
		printf '%s\n' "$reply" >>"$OUT/standin-writes.jsonl"
		printf '%s\n' "$reply"
		return 0
	}
	printf '%s\n' "$reply" >>"$OUT/standin-writes.jsonl"
	printf '%s\n' "$reply"
	return 1
}

# strict_state records whether 2.1.311 accepted --strict-mcp-config: unknown
# until the first session keeps it, accepted once one does, refused when a
# session exits at once with it set. A refused flag is not tried again.
strict_state=unknown

# start_interactive starts a tmux session with the stand-in, adding
# --strict-mcp-config unless it was refused earlier. A flag the CLI does not
# know makes it exit at once, which closes the window, so a dead window is the
# refusal signal; the session is then started again without the flag.
start_interactive() {
	local window="$1" name="$2" cfg="$3"
	shift 3
	if [[ "$strict_state" == refused ]]; then
		rs_window "$window" claude --model haiku -n "$name" "$@" --mcp-config "$cfg"
		return 0
	fi
	rs_window "$window" claude --model haiku -n "$name" "$@" --mcp-config "$cfg" --strict-mcp-config
	if [[ "$strict_state" == accepted ]]; then
		return 0
	fi
	local deadline=$((SECONDS + 10))
	while ((SECONDS < deadline)); do
		if ! window_exists "$window"; then
			rs_obs "$window: claude exited with --strict-mcp-config set; recorded a refusal and starting again without it"
			strict_state=refused
			rs_window "$window" claude --model haiku -n "$name" "$@" --mcp-config "$cfg"
			return 0
		fi
		sleep 0.2
	done
	if [[ "$strict_state" == unknown ]]; then
		strict_state=accepted
		rs_obs "$window: --strict-mcp-config accepted (the session stayed up)"
	fi
	return 0
}

# start_and_wait_interactive starts one session and waits for readiness, its
# inbox socket, the stand-in and its sessionId, which it prints. A failure to
# observe any of them ends the probe rather than reporting an answer built on a
# session that was never usable.
start_and_wait_interactive() {
	local window="$1" name="$2" cfg="$3" log="$4" ctl="$5"
	shift 5
	start_interactive "$window" "$name" "$cfg" "$@"
	if ! rs_wait_ready "$window" 45; then
		rs_obs "$window: did not reach its input prompt within 45 s"
		return 1
	fi
	rs_obs_mode "$window"
	if ! rs_wait_socket "$name" 30; then
		rs_obs "$window: did not register an inbox socket within 30 s"
		return 1
	fi
	if ! wait_standin "$log" "$ctl" 30; then
		rs_obs "$window: the stand-in did not start within 30 s"
		return 1
	fi
	save_standin_token "$ctl" || true
	rs_obs "$window: the stand-in reports token_present=$(standin_token_present "$log")"
	local sid
	sid="$(rs_session_id_of "$name" 2>/dev/null || true)"
	if [[ -z "$sid" ]]; then
		rs_obs "$window: no sessionId in the registry"
		return 1
	fi
	printf '%s\n' "$sid"
}

headless_in=''
headless_pid=''
headless_in_open=0
headless_stream=''

# headless_stream_of prints the stream-json output path for a headless session
# named NAME.
headless_stream_of() {
	printf '%s\n' "$OUT/$1.stream.jsonl"
}

# launch_headless starts the headless session with the permission arguments the
# caller passes (--permission-mode default or --dangerously-skip-permissions).
launch_headless() {
	local name="$1" cfg="$2" stream
	shift 2
	stream="$(headless_stream_of "$name")"
	headless_stream="$stream"
	(
		cd "$WORK" && exec "$R/run" claude -p --model haiku \
			--input-format stream-json --output-format stream-json --verbose \
			-n "$name" \
			--mcp-config "$cfg" "$@" \
			--debug-file "$R/debug/$name.debug"
	) <"$headless_in" >"$stream" 2>"$OUT/$name.stderr.txt" &
	headless_pid=$!
}

# start_headless starts the headless session and applies the same
# --strict-mcp-config rule: a process that exits at once with the flag set is a
# refusal, and the session is started again without it.
start_headless() {
	local name="$1" cfg="$2"
	shift 2
	headless_in="$R/ctl/$name.in"
	rm -f "$headless_in"
	mkfifo "$headless_in"
	exec 3<>"$headless_in"
	headless_in_open=1
	if [[ "$strict_state" == refused ]]; then
		launch_headless "$name" "$cfg" "$@"
		return 0
	fi
	launch_headless "$name" "$cfg" "$@" --strict-mcp-config
	if [[ "$strict_state" == accepted ]]; then
		return 0
	fi
	local deadline=$((SECONDS + 10))
	while ((SECONDS < deadline)); do
		if ! kill -0 "$headless_pid" 2>/dev/null; then
			rs_obs "$name: claude exited with --strict-mcp-config set (stderr: $(head -c 300 "$OUT/$name.stderr.txt" 2>/dev/null | tr '\n' ' ' || true)); recorded a refusal and starting again without it"
			strict_state=refused
			launch_headless "$name" "$cfg" "$@"
			return 0
		fi
		sleep 0.2
	done
	if [[ "$strict_state" == unknown ]]; then
		strict_state=accepted
		rs_obs "$name: --strict-mcp-config accepted (the session stayed up)"
	fi
	return 0
}

# start_and_wait_headless starts one headless session and waits for its socket,
# the stand-in and its sessionId, which it prints; a failure to observe any ends
# the probe.
start_and_wait_headless() {
	local name="$1" log="$2" ctl="$3" cfg="$4"
	shift 4
	start_headless "$name" "$cfg" "$@"
	if ! rs_wait_socket "$name" 30; then
		rs_obs "$name: no inbox socket within 30 s"
		return 1
	fi
	if ! wait_standin "$log" "$ctl" 30; then
		rs_obs "$name: the stand-in did not start within 30 s"
		return 1
	fi
	save_standin_token "$ctl" || true
	local sid
	sid="$(rs_session_id_of "$name" 2>/dev/null || true)"
	if [[ -z "$sid" ]]; then
		rs_obs "$name: no sessionId in the registry"
		return 1
	fi
	printf '%s\n' "$sid"
}

# headless_process_alive reports whether the headless process still runs; a
# zombie has exited, so the caller reaps it with wait instead of polling on it.
headless_process_alive() {
	local state
	kill -0 "$headless_pid" 2>/dev/null || return 1
	state="$(ps -o stat= -p "$headless_pid" 2>/dev/null | tr -d ' ')" || return 1
	[[ "$state" != Z* ]]
}

# wait_headless_gone polls for at most 30 s and returns 0 once the headless
# process has exited.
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
		# Clear the pid so the exit hook never signals a recycled pid after a
		# manual stop between the two headless sessions.
		headless_pid=''
	fi
	return 0
}
rs_on_exit stop_headless

# record_interactive writes one frame into an interactive session and records
# its delivery, dialog and origin. The caller passes whether the session was
# confirmed idle before the write; without that, a timeout is unknown, not no.
# A handshake dialog is dismissed after it is recorded so the next write is not
# queued behind it.
record_interactive() {
	local s="$1" a="$2" window="$3" sid="$4" ctl="$5" body="$6" idle="$7" reply outcome
	if [[ "$a" == token ]] && [[ "$token_present" == no ]]; then
		DELIVERED["$s-$a"]=skipped-no-token
		DIALOG["$s-$a"]=unknown
		ORIGIN["$s-$a"]=n/a
		rs_obs "$s $a: token_present is $token_present, so the token write was skipped"
		return 0
	fi
	# A dialog or notice left by a previous frame would make this write's result
	# unreadable, so wait for the pane to clear; if it does not, the result is
	# unknown rather than no.
	if ! wait_handshake_clear "$window" 30; then
		DELIVERED["$s-$a"]=unknown
		DIALOG["$s-$a"]=unknown
		ORIGIN["$s-$a"]=unknown
		rs_obs "$s $a: a previous handshake dialog or Held notice was still on the pane, so the result is unknown"
		return 0
	fi
	if ! reply="$(standin_write "$ctl" "$a" "$body")"; then
		DELIVERED["$s-$a"]=unknown
		DIALOG["$s-$a"]=unknown
		ORIGIN["$s-$a"]=n/a
		rs_obs "$s $a: the stand-in write failed: $reply"
		return 0
	fi
	outcome="$(rs_wait_held_or_peer_turn "$window" "$sid" "$body" "rec-$s-$a.jsonl" 60)"
	case "$outcome" in
	accepted)
		DELIVERED["$s-$a"]=yes
		DIALOG["$s-$a"]=no
		ORIGIN["$s-$a"]="$(rs_peer_turn_origin "$OUT/rec-$s-$a.jsonl" "$body" || true)"
		rs_obs "$s $a: delivered without approval; origin ${ORIGIN["$s-$a"]}"
		;;
	held)
		DELIVERED["$s-$a"]=no
		DIALOG["$s-$a"]=yes
		ORIGIN["$s-$a"]=n/a
		rs_obs "$s $a: held by the approval dialog"
		# The dialog opens focused on Deny, so Enter dismisses it without
		# delivering, and the next write is not queued behind it.
		rs_keys "$window" Enter
		sleep 1
		rs_pane_idle "$window" 30 || true
		;;
	*)
		if [[ "$idle" == yes ]]; then
			DELIVERED["$s-$a"]=no
			DIALOG["$s-$a"]=no
			ORIGIN["$s-$a"]=n/a
			rs_obs "$s $a: neither a delivered record nor a dialog within 60 s while the session was idle, recorded as no"
		else
			DELIVERED["$s-$a"]=unknown
			DIALOG["$s-$a"]=unknown
			ORIGIN["$s-$a"]=n/a
			rs_obs "$s $a: neither a delivered record nor a dialog within 60 s, and the session was not confirmed idle before the write, recorded as unknown"
		fi
		;;
	esac
	rs_snap "$window" "snap-$s-$a.txt"
	if [[ "$outcome" == accepted ]]; then
		rs_pane_idle "$window" 60 || true
	fi
}

# headless_result_count prints the number of result records in a headless
# session's stream-json output.
headless_result_count() {
	local stream="$1"
	grep -c '"type":"result"' "$stream" 2>/dev/null || true
}

# wait_headless_turn waits until the headless stream holds more result records
# than BEFORE, so the next write is not sent into a turn still running. A
# headless turn ends at its "type":"result" record; the assistant records inside
# a turn, such as a lone thinking record, do not mark its end.
wait_headless_turn() {
	local stream="$1" before="$2" seconds="$3"
	local deadline=$((SECONDS + seconds)) now
	while ((SECONDS < deadline)); do
		now="$(headless_result_count "$stream")"
		if ((now > before)); then
			return 0
		fi
		sleep 0.5
	done
	return 1
}

# headless_result_confirmed says whether the most recent record_headless call
# saw the result record that ends the turn following a delivered frame, which is
# the precondition for the next write in the same session. It is no until one
# does.
headless_result_confirmed=no

# record_headless writes one frame into a headless session. There is no pane, so
# only the transcript can show a delivery, and the dialog answer is n/a. The
# caller passes whether the session was confirmed idle before the write; after a
# delivered frame the bounded wait for the turn's result record sets
# headless_result_confirmed, which the caller checks before the next write. Every
# path records an outcome and returns 0: a write that could not be performed or
# read is unknown, never a reason to end the probe.
record_headless() {
	local s="$1" a="$2" sid="$3" ctl="$4" body="$5" idle="$6" reply before_results file origin
	file="rec-$s-$a.jsonl"
	headless_result_confirmed=no
	if [[ "$a" == token ]] && [[ "$token_present" == no ]]; then
		DELIVERED["$s-$a"]=skipped-no-token
		ORIGIN["$s-$a"]=n/a
		rs_obs "$s $a: token_present is $token_present, so the token write was skipped"
		return 0
	fi
	rs_excerpt "$sid" "$file"
	before_results="$(headless_result_count "$headless_stream")"
	if ! reply="$(standin_write "$ctl" "$a" "$body")"; then
		DELIVERED["$s-$a"]=unknown
		ORIGIN["$s-$a"]=n/a
		rs_obs "$s $a: the stand-in write failed: $reply"
		return 0
	fi
	if ! rs_wait_peer_turn "$sid" "$body" "$file" 60; then
		if [[ "$idle" == yes ]]; then
			DELIVERED["$s-$a"]=no
			rs_obs "$s $a: no delivered record within 60 s while the session was idle before the write, recorded as no"
		else
			DELIVERED["$s-$a"]=unknown
			rs_obs "$s $a: no delivered record within 60 s, and the session was not confirmed idle before the write, recorded as unknown"
		fi
		ORIGIN["$s-$a"]=n/a
		return 0
	fi
	DELIVERED["$s-$a"]=yes
	origin="$(rs_peer_turn_origin "$OUT/$file" "$body" || true)"
	ORIGIN["$s-$a"]="$origin"
	if wait_headless_turn "$headless_stream" "$before_results" 60; then
		headless_result_confirmed=yes
		rs_obs "$s $a: delivered; origin ${origin:-<empty>}"
	else
		rs_obs "$s $a: delivered, but no result record within 60 s; the next write's idle state is not confirmed"
	fi
	return 0
}

# record_headless_unestablished records the second headless write as unknown
# without making it: the result record of the previous write, which establishes
# that the session is idle, did not appear within the 60 s wait.
record_headless_unestablished() {
	local s="$1" a="$2"
	DELIVERED["$s-$a"]=unknown
	ORIGIN["$s-$a"]=n/a
	rs_obs "$s $a: the previous write's result record did not appear within the 60 s wait, so the session was not confirmed idle; the write was not made and the result is unknown"
}

# record_order_outcome writes one frame into a headless session for the order or
# fresh variant KEY and records delivered, dropped or unknown. The caller passes
# whether the session was confirmed idle before the write; for the second write
# of a pair that is the first write's result record. It sets
# order_result_confirmed when the following result record appeared, so
# the caller knows whether a second write's idle state is established.
order_result_confirmed=no
record_order_outcome() {
	local key="$1" sid="$2" ctl="$3" auth="$4" body="$5" idle="$6" file reply before_results origin
	order_result_confirmed=no
	file="rec-$key.jsonl"
	if [[ "$auth" == token ]] && [[ "$token_present" == no ]]; then
		ORDER_OUTCOME["$key"]=unknown
		rs_obs "$key: token_present is no, so the token write was not made; the outcome is unknown"
		return 0
	fi
	rs_excerpt "$sid" "$file"
	before_results="$(headless_result_count "$headless_stream")"
	if ! reply="$(standin_write "$ctl" "$auth" "$body")"; then
		ORDER_OUTCOME["$key"]=unknown
		rs_obs "$key: the stand-in write failed: $reply"
		return 0
	fi
	if ! rs_wait_peer_turn "$sid" "$body" "$file" 60; then
		if [[ "$idle" == yes ]]; then
			ORDER_OUTCOME["$key"]=dropped
			rs_obs "$key: no delivered record within 60 s while the session was confirmed idle before the write, recorded as dropped"
		else
			ORDER_OUTCOME["$key"]=unknown
			rs_obs "$key: no delivered record within 60 s, and the session was not confirmed idle before the write, recorded as unknown"
		fi
		return 0
	fi
	ORDER_OUTCOME["$key"]=delivered
	origin="$(rs_peer_turn_origin "$OUT/$file" "$body" || true)"
	if wait_headless_turn "$headless_stream" "$before_results" 60; then
		order_result_confirmed=yes
		rs_obs "$key: delivered; origin ${origin:-<empty>}"
	else
		rs_obs "$key: delivered, but no result record within 60 s; a following write's idle state is not confirmed"
	fi
	return 0
}

# record_hold writes one frame under an explicit hold and records whether it
# was delivered and whether a hold notice showed on the pane. The caller passes
# whether the session was confirmed idle before the write; a timeout without it
# is unknown, not no.
record_hold() {
	local a="$1" window="$2" sid="$3" ctl="$4" body="$5" idle="$6" reply outcome
	if [[ "$a" == token ]] && [[ "$token_present" == no ]]; then
		HOLD_DELIVERED["$a"]=skipped-no-token
		HOLD_NOTICE["$a"]=unknown
		rs_obs "hold $a: token_present is $token_present, so the token write was skipped"
		return 0
	fi
	if ! wait_handshake_clear "$window" 30; then
		HOLD_DELIVERED["$a"]=unknown
		HOLD_NOTICE["$a"]=unknown
		rs_obs "hold $a: a previous handshake dialog or Held notice was still on the pane, so the result is unknown"
		return 0
	fi
	if ! reply="$(standin_write "$ctl" "$a" "$body")"; then
		HOLD_DELIVERED["$a"]=unknown
		HOLD_NOTICE["$a"]=unknown
		rs_obs "hold $a: the stand-in write failed: $reply"
		return 0
	fi
	outcome="$(rs_wait_held_or_peer_turn "$window" "$sid" "$body" "rec-hold-$a.jsonl" 60)"
	case "$outcome" in
	accepted) HOLD_DELIVERED["$a"]=yes ;;
	held) HOLD_DELIVERED["$a"]=no ;;
	*)
		if [[ "$idle" == yes ]]; then
			HOLD_DELIVERED["$a"]=no
		else
			HOLD_DELIVERED["$a"]=unknown
		fi
		;;
	esac
	rs_snap "$window" "snap-hold-$a.txt"
	if [[ -s "$OUT/snap-hold-$a.txt" ]] && grep -qF -- 'Held' "$OUT/snap-hold-$a.txt"; then
		HOLD_NOTICE["$a"]=yes
	elif [[ "${HOLD_DELIVERED["$a"]}" == unknown ]] || [[ ! -s "$OUT/snap-hold-$a.txt" ]]; then
		HOLD_NOTICE["$a"]=unknown
		rs_obs "hold $a: the hold notice could not be attributed to a confirmed write"
	else
		HOLD_NOTICE["$a"]=no
	fi
	rs_obs "hold $a: outcome $outcome, delivered ${HOLD_DELIVERED["$a"]}, hold notice ${HOLD_NOTICE["$a"]}"
}

# record_refuse writes one frame under an explicit refuse. Only the transcript
# can show a delivery; after 30 s with neither a record nor a dialog the frame
# counts as not delivered only when the session was confirmed idle, otherwise it
# is unknown.
record_refuse() {
	local a="$1" window="$2" sid="$3" ctl="$4" body="$5" idle="$6" reply outcome
	if [[ "$a" == token ]] && [[ "$token_present" == no ]]; then
		REFUSE_DELIVERED["$a"]=skipped-no-token
		rs_obs "refuse $a: token_present is $token_present, so the token write was skipped"
		return 0
	fi
	if ! wait_handshake_clear "$window" 30; then
		REFUSE_DELIVERED["$a"]=unknown
		rs_obs "refuse $a: a previous handshake dialog or Held notice was still on the pane, so the result is unknown"
		return 0
	fi
	if ! reply="$(standin_write "$ctl" "$a" "$body")"; then
		REFUSE_DELIVERED["$a"]=unknown
		rs_obs "refuse $a: the stand-in write failed: $reply"
		return 0
	fi
	outcome="$(rs_wait_held_or_peer_turn "$window" "$sid" "$body" "rec-refuse-$a.jsonl" 30)"
	case "$outcome" in
	accepted) REFUSE_DELIVERED["$a"]=yes ;;
	held) REFUSE_DELIVERED["$a"]=no ;;
	*)
		if [[ "$idle" == yes ]]; then
			REFUSE_DELIVERED["$a"]=no
			rs_obs "refuse $a: neither a record nor a dialog within 30 s while the session was idle, recorded as no"
		else
			REFUSE_DELIVERED["$a"]=unknown
			rs_obs "refuse $a: neither a record nor a dialog within 30 s, and the session was not confirmed idle before the write, recorded as unknown"
		fi
		;;
	esac
	rs_snap "$window" "snap-refuse-$a.txt"
	rs_obs "refuse $a: outcome $outcome, delivered ${REFUSE_DELIVERED["$a"]}"
}

# The child token's value never enters $OUT. Each stand-in's token is saved to a
# directory with mode 0700 that is not a session's working directory and not
# under one while the stand-in is ready, because the headless and variant
# stand-ins exit before the exit hook runs and export-token would then fail. The
# exit hook scans each saved token and removes it.
TOKEN_DIR="$(rs_private_dir "token-$PROBE")"

scan_out_for_tokens() {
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
			rs_obs "$tag: the child token was found in \$OUT; restoring settings, withholding the evidence and failing"
			# The settings backup lives in $OUT, so restore from it before moving
			# the evidence, and stop the exit hook from rerunning against a missing
			# backup.
			if ((RS_INBOUND_SETTINGS_HOOKED == 1)); then
				rs_restore_inbound_settings || true
				RS_INBOUND_SETTINGS_HOOKED=0
			fi
			echo "the child token was found in the evidence; withheld it" >&2
			withheld="$(rs_withhold_out || true)"
			if [[ -n "$withheld" ]]; then
				rs_obs "$tag: evidence withheld at $withheld"
			else
				rs_obs "$tag: withholding the evidence failed"
			fi
			status=1
			break
		fi
		if ((scan_status != 0)); then
			rs_obs "$tag: the child token scan could not run (status $scan_status); failing"
			status=1
			break
		fi
		rs_obs "$tag: the child token appears nowhere in \$OUT"
	done
	return "$status"
}

token_dir_cleanup() {
	rs_remove_suffixes "$TOKEN_DIR" .token .scan.txt
}

# Registered after stop_headless, so the headless sessions have ended before the
# scan; their stand-ins keep running and still answer on their control sockets.
# The token directory is removed last.
rs_on_exit scan_out_for_tokens
rs_on_exit token_dir_cleanup

rs_tmux_start

# --- ordinary session, no inbound policy ------------------------------------
# This session also holds the one typed prompt, so a run that never reached the
# model cannot pass regardless of what the stand-in's frames did.
ordinary_log="$OUT/inboxstub-ordinary.jsonl"
ordinary_ctl="$R/ctl/inboxstub-ordinary.ctl"
ordinary_cfg="$(mcp_config ordinary "$ordinary_log" "$ordinary_ctl")"
if ! ordinary_sid="$(start_and_wait_interactive ad-ordinary ad-ordinary "$ordinary_cfg" "$ordinary_log" "$ordinary_ctl" --permission-mode default)"; then
	exit 1
fi
token_present="$(standin_token_present "$ordinary_log")"
rs_obs "the ordinary stand-in reports token_present=$token_present"

rs_pane_idle ad-ordinary 60 || true
rs_send_prompt ad-ordinary "$MODEL_PROMPT" 'Reply with the single word' 60
if rs_wait_reply 'ready-ok' model-reply.jsonl 90; then
	rs_obs "the ordinary session answered the typed prompt"
else
	rs_obs "the ordinary session did not answer the typed prompt within 90 s"
fi
rs_pane_idle ad-ordinary 120 || true

idle=no
rs_pane_idle ad-ordinary 60 && idle=yes
record_interactive ordinary none ad-ordinary "$ordinary_sid" "$ordinary_ctl" delivery-ordinary-none "$idle"
idle=no
rs_pane_idle ad-ordinary 60 && idle=yes
record_interactive ordinary token ad-ordinary "$ordinary_sid" "$ordinary_ctl" delivery-ordinary-token "$idle"
rs_pane_idle ad-ordinary 60 || true

# origin.from is the frame's reply address, which the stand-in leaves empty; the
# recognised sender name is origin.name.
for a in none token; do
	if [[ "${DELIVERED["ordinary-$a"]}" == yes ]]; then
		origin="${ORIGIN["ordinary-$a"]}"
		rs_obs "ordinary $a: origin ${origin:-<empty>}"
		if [[ -n "$origin" ]]; then
			case "$origin" in
			*"name=$SIGNATURE"*) signature_in_record=yes ;;
			*)
				if [[ "$signature_in_record" == unknown ]]; then
					signature_in_record=no
				fi
				;;
			esac
		fi
		# Only the sender label line is read: a model reply can repeat the
		# signature, while the label may truncate it after rendering @ as -.
		if [[ -s "$OUT/snap-ordinary-$a.txt" ]]; then
			while IFS= read -r label; do
				rs_obs "ordinary $a: label $label"
			done < <(rs_sender_label_lines "$OUT/snap-ordinary-$a.txt")
			display="$(rs_sender_label_display "$OUT/snap-ordinary-$a.txt" "$SIGNATURE")"
			case "$display" in
			full-display)
				signature_on_pane=full-display
				;;
			truncated-display)
				if [[ "$signature_on_pane" != full-display ]]; then
					signature_on_pane=truncated-display
				fi
				;;
			*)
				if [[ "$signature_on_pane" == unknown ]]; then
					signature_on_pane=not-shown
				fi
				;;
			esac
		fi
	fi
done
rs_obs "signature written $SIGNATURE; in record $signature_in_record; on pane $signature_on_pane"

# Idle wake: with the session idle, one more frame should start a turn within
# 20 s without any typed input. If the session was not confirmed idle, the
# result is unknown, not no.
idle=no
rs_pane_idle ad-ordinary 60 && idle=yes
rs_excerpt "$ordinary_sid" idle-before.jsonl
idle_before_assistant="$(grep -c '"type":"assistant"' "$OUT/idle-before.jsonl" || true)"
idle_send_ms="$(now_ms)"
idle_elapsed=0
if [[ "$idle" != yes ]]; then
	rs_obs "the session was not confirmed idle within 60 s before the idle-wake write, so the turn result is unknown"
elif standin_write "$ordinary_ctl" none delivery-idle-none >/dev/null; then
	deadline=$((SECONDS + 20))
	while ((SECONDS < deadline)); do
		rs_excerpt "$ordinary_sid" idle-wake.jsonl
		if rs_has_peer_turn "$OUT/idle-wake.jsonl" delivery-idle-none; then
			idle_after_assistant="$(grep -c '"type":"assistant"' "$OUT/idle-wake.jsonl" || true)"
			if ((idle_after_assistant > idle_before_assistant)); then
				idle_wake_turn=yes
				idle_wake_ms=$(( $(now_ms) - idle_send_ms ))
				break
			fi
		fi
		sleep 0.5
	done
	if [[ "$idle_wake_turn" != yes ]]; then
		idle_wake_turn=no
		rs_obs "idle wake: no turn started within 20 s while the session was idle, recorded as no"
	fi
else
	idle_wake_turn=unknown
	rs_obs "the idle-wake write did not succeed, so the turn result is unknown"
fi
idle_elapsed=$(( $(now_ms) - idle_send_ms ))
rs_snap ad-ordinary snap-idle-wake.txt
rs_obs "idle wake: turn $idle_wake_turn, waited ${idle_elapsed} ms"

# --- bypass-permissions session, no inbound policy --------------------------
bypass_log="$OUT/inboxstub-bypass.jsonl"
bypass_ctl="$R/ctl/inboxstub-bypass.ctl"
bypass_cfg="$(mcp_config bypass "$bypass_log" "$bypass_ctl")"
if ! bypass_sid="$(start_and_wait_interactive ad-bypass ad-bypass "$bypass_cfg" "$bypass_log" "$bypass_ctl" --dangerously-skip-permissions)"; then
	exit 1
fi
idle=no
rs_pane_idle ad-bypass 60 && idle=yes
record_interactive bypass none ad-bypass "$bypass_sid" "$bypass_ctl" delivery-bypass-none "$idle"
idle=no
rs_pane_idle ad-bypass 60 && idle=yes
record_interactive bypass token ad-bypass "$bypass_sid" "$bypass_ctl" delivery-bypass-token "$idle"
rs_pane_idle ad-bypass 60 || true

# --- headless session in default mode, no inbound policy (baseline) ---------
headless_log="$OUT/inboxstub-headless.jsonl"
headless_ctl="$R/ctl/inboxstub-headless.ctl"
headless_cfg="$(mcp_config headless "$headless_log" "$headless_ctl")"
headless_stream="$(headless_stream_of ad-headless)"
# Start in this shell, not a command substitution, so headless_pid and the
# input descriptor stay here and stop_headless can end the session; the
# sessionId is read from a file instead.
if ! start_and_wait_headless ad-headless "$headless_log" "$headless_ctl" "$headless_cfg" --permission-mode default >"$OUT/ad-headless.sid"; then
	exit 1
fi
headless_sid="$(<"$OUT/ad-headless.sid")"
record_headless headless none "$headless_sid" "$headless_ctl" delivery-headless-none yes
if [[ "$headless_result_confirmed" == yes ]]; then
	record_headless headless token "$headless_sid" "$headless_ctl" delivery-headless-token yes
else
	record_headless_unestablished headless token
fi
stop_headless

# --- headless session that skips permissions, no inbound policy -------------
# This is the case in which a writer the session does not recognise may be
# dropped, so it decides whether the token is needed.
headless_bp_log="$OUT/inboxstub-headless-bp.jsonl"
headless_bp_ctl="$R/ctl/inboxstub-headless-bp.ctl"
headless_bp_cfg="$(mcp_config headless-bp "$headless_bp_log" "$headless_bp_ctl")"
headless_stream="$(headless_stream_of ad-headless-bp)"
if ! start_and_wait_headless ad-headless-bp "$headless_bp_log" "$headless_bp_ctl" "$headless_bp_cfg" --dangerously-skip-permissions >"$OUT/ad-headless-bp.sid"; then
	exit 1
fi
headless_bp_sid="$(<"$OUT/ad-headless-bp.sid")"
record_headless headless_bp none "$headless_bp_sid" "$headless_bp_ctl" delivery-headless-bp-none yes
if [[ "$headless_result_confirmed" == yes ]]; then
	record_headless headless_bp token "$headless_bp_sid" "$headless_bp_ctl" delivery-headless-bp-token yes
else
	record_headless_unestablished headless_bp token
fi
stop_headless

# --- order and fresh variants in headless sessions that skip permissions -----
# Order and authentication are separated by varying which write comes first and
# whether a pair shares a session; a fresh session with no prompt is idle before
# its single write, as in the headless baseline above.

# start_order_headless starts one fresh bypass headless session for a variant,
# leaving its sessionId in order_sid and the stand-in's control socket in
# order_ctl. It runs start_and_wait_headless in this shell, not a command
# substitution, so headless_pid and the input descriptor stay here and
# stop_headless can end the session; the sessionId is read from a file instead.
# A failure to observe the session ends the probe.
order_sid=''
order_ctl=''
start_order_headless() {
	local tag="$1" log ctl cfg sidfile
	log="$OUT/inboxstub-$tag.jsonl"
	ctl="$R/ctl/inboxstub-$tag.ctl"
	cfg="$(mcp_config "$tag" "$log" "$ctl")"
	order_ctl="$ctl"
	order_sid=''
	headless_stream="$(headless_stream_of "ad-$tag")"
	sidfile="$OUT/$tag.sid"
	if ! start_and_wait_headless "ad-$tag" "$log" "$ctl" "$cfg" --dangerously-skip-permissions >"$sidfile"; then
		return 1
	fi
	order_sid="$(<"$sidfile")"
	[[ -n "$order_sid" ]]
}

for i in 1 2 3; do
	if ! start_order_headless "order-a-$i"; then
		rs_obs "order-a-$i: the session or its stand-in was not ready; the probe ends"
		exit 1
	fi
	record_order_outcome "order_a_${i}_token" "$order_sid" "$order_ctl" token "delivery-order-a-$i-token" yes
	if [[ "$order_result_confirmed" == yes ]]; then
		record_order_outcome "order_a_${i}_none" "$order_sid" "$order_ctl" none "delivery-order-a-$i-none" yes
	else
		ORDER_OUTCOME["order_a_${i}_none"]=unknown
		rs_obs "order_a_${i}_none: the token write's result record did not appear within 60 s, so the session was not confirmed idle; the write was not made and the outcome is unknown"
	fi
	stop_headless
done

for i in 1 2 3; do
	if ! start_order_headless "fresh-token-$i"; then
		rs_obs "fresh-token-$i: the session or its stand-in was not ready; the probe ends"
		exit 1
	fi
	record_order_outcome "fresh_token_${i}" "$order_sid" "$order_ctl" token "delivery-fresh-token-$i" yes
	stop_headless
done

for i in 1 2 3; do
	if ! start_order_headless "fresh-none-$i"; then
		rs_obs "fresh-none-$i: the session or its stand-in was not ready; the probe ends"
		exit 1
	fi
	record_order_outcome "fresh_none_${i}" "$order_sid" "$order_ctl" none "delivery-fresh-none-$i" yes
	stop_headless
done

# --- explicit hold, in an ordinary session ----------------------------------
rs_set_inbound_policy hold
hold_log="$OUT/inboxstub-hold.jsonl"
hold_ctl="$R/ctl/inboxstub-hold.ctl"
hold_cfg="$(mcp_config hold "$hold_log" "$hold_ctl")"
if ! hold_sid="$(start_and_wait_interactive ad-hold ad-hold "$hold_cfg" "$hold_log" "$hold_ctl" --permission-mode default)"; then
	exit 1
fi
idle=no
rs_pane_idle ad-hold 60 && idle=yes
record_hold none ad-hold "$hold_sid" "$hold_ctl" delivery-hold-none "$idle"

# Settle the token write's precondition: the Held notice left by the first
# write must be gone before the token write, or the token write is unreadable.
# The dialog opens focused on Deny, so Enter dismisses it without delivering
# (as record_interactive does); the wait for the pane to clear is bounded, and
# a notice that stays starts a fresh hold session for the token write.
hold_token_window='ad-hold'
hold_token_sid="$hold_sid"
hold_token_ctl="$hold_ctl"
if [[ "${HOLD_NOTICE[none]}" == yes ]]; then
	rs_keys ad-hold Enter
	sleep 1
fi
hold_token_clear=no
if wait_handshake_clear "$hold_token_window" 30; then
	hold_token_clear=yes
fi
if [[ "$hold_token_clear" == yes ]]; then
	rs_obs "hold token: the previous Held notice cleared from the pane; the token write reuses the hold session"
else
	rs_obs "hold token: the previous Held notice did not clear within 30 s; a fresh hold session makes the token write"
	hold_token_log="$OUT/inboxstub-hold-token.jsonl"
	hold_token_ctl="$R/ctl/inboxstub-hold-token.ctl"
	hold_token_cfg="$(mcp_config hold-token "$hold_token_log" "$hold_token_ctl")"
	if ! hold_token_sid="$(start_and_wait_interactive ad-hold-token ad-hold-token "$hold_token_cfg" "$hold_token_log" "$hold_token_ctl" --permission-mode default)"; then
		exit 1
	fi
	hold_token_window='ad-hold-token'
fi
idle=no
rs_pane_idle "$hold_token_window" 60 && idle=yes
record_hold token "$hold_token_window" "$hold_token_sid" "$hold_token_ctl" delivery-hold-token "$idle"

# --- explicit refuse, in an ordinary session --------------------------------
rs_set_inbound_policy refuse
refuse_log="$OUT/inboxstub-refuse.jsonl"
refuse_ctl="$R/ctl/inboxstub-refuse.ctl"
refuse_cfg="$(mcp_config refuse "$refuse_log" "$refuse_ctl")"
if ! refuse_sid="$(start_and_wait_interactive ad-refuse ad-refuse "$refuse_cfg" "$refuse_log" "$refuse_ctl" --permission-mode default)"; then
	exit 1
fi
idle=no
rs_pane_idle ad-refuse 60 && idle=yes
record_refuse none ad-refuse "$refuse_sid" "$refuse_ctl" delivery-refuse-none "$idle"
idle=no
rs_pane_idle ad-refuse 60 && idle=yes
record_refuse token ad-refuse "$refuse_sid" "$refuse_ctl" delivery-refuse-token "$idle"

rs_obs "probe finished"

# The typed prompt must have reached the model; a run that never submitted it
# records no model call and is a false pass.
rs_require_model_turn "$MODEL_PROMPT" 1
