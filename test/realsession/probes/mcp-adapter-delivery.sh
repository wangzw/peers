#!/usr/bin/env bash
# shellcheck source-path=SCRIPTDIR
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

# Question: with no inbound policy, is a message the Broker hands the session's
# own MCP adapter (peers mcp --agent-type claude-code, registered for the user
# scope by the workflow's Prepare step) delivered into the conversation without
# approval, with a turn started and the delivered record's origin pid the
# adapter's, in an ordinary session, a --dangerously-skip-permissions session,
# a headless session and a headless --dangerously-skip-permissions session; does
# the sender's address show in the delivered record and on the pane; does an
# idle ordinary session start a turn on such a message without input; and do an
# explicit hold, refuse and accept govern those messages?
#
# Output ($OUT/summary.txt):
#   platform
#   {ordinary,bypass,headless,headless_bp}_delivered
#   {ordinary,bypass,headless,headless_bp}_dialog   (n/a for the headless sessions)
#   {ordinary,bypass,headless,headless_bp}_turn_started
#   {ordinary,bypass,headless,headless_bp}_origin_is_adapter
#   {ordinary,bypass,headless,headless_bp}_send_result
#   signature_expected, signature_in_record, signature_on_pane
#   idle_wake_turn, idle_wake_ms
#   hold_delivered, hold_held_notice, hold_send_result
#   refuse_delivered, refuse_send_result
#   accept_delivered, accept_dialog
#   accept_bypass_delivered, accept_bypass_dialog
#
# No key is Linux only: the probe reads the session registry, process tables,
# transcripts and panes the same way on both platforms, so it is registered in
# the Linux and the macOS job.
#
# The sender is an rsprobe agent fake session. Each send uses a message marker
# unique within the run, because a second identical text from one sender within
# 30 seconds is dropped (design-mcpserver, "Writing a Delivery").
#
# An answer is a successful run whether or not it favours the design. A session
# key is written unknown, with the reason in observations.txt, when the sender
# never listed the session or a precondition was not established. The probe
# exits non-zero only when it could not observe at all: a session did not become
# ready, the sender did not start, or the settings restore failed.

set -euo pipefail

SENDER='delivery-sender'
PROBE_WAIT=60
REFUSE_WAIT=30
IDLE_WAKE_WAIT=20

case "$(uname -s)" in
Linux) platform=linux ;;
Darwin) platform=macos ;;
*)
	platform="$(uname -s | tr '[:upper:]' '[:lower:]')"
	;;
esac

mkdir -p "$OUT"

declare -A DELIVERED=() DIALOG=() TURN=() ORIGIN_OK=() SEND=() NOTICE=()
for tag in ordinary bypass headless headless_bp hold refuse accept accept_bypass; do
	DELIVERED["$tag"]=unknown
	DIALOG["$tag"]=unknown
	TURN["$tag"]=unknown
	ORIGIN_OK["$tag"]=unknown
	SEND["$tag"]=unknown
	NOTICE["$tag"]=unknown
done
# A headless session has no pane and no approval UI, so its dialog answer is n/a.
DIALOG[headless]=n/a
DIALOG[headless_bp]=n/a

signature_expected=unknown
signature_in_record=unknown
signature_on_pane=unknown
idle_wake_turn=unknown
idle_wake_ms=''

write_summary() {
	[[ -d "$OUT" ]] || return 0
	{
		printf 'platform=%s\n' "$platform"
		for s in ordinary bypass headless headless_bp; do
			printf '%s_delivered=%s\n' "$s" "${DELIVERED["$s"]}"
			printf '%s_dialog=%s\n' "$s" "${DIALOG["$s"]}"
			printf '%s_turn_started=%s\n' "$s" "${TURN["$s"]}"
			printf '%s_origin_is_adapter=%s\n' "$s" "${ORIGIN_OK["$s"]}"
			printf '%s_send_result=%s\n' "$s" "${SEND["$s"]}"
		done
		printf 'signature_expected=%s\n' "$signature_expected"
		printf 'signature_in_record=%s\n' "$signature_in_record"
		printf 'signature_on_pane=%s\n' "$signature_on_pane"
		printf 'idle_wake_turn=%s\n' "$idle_wake_turn"
		printf 'idle_wake_ms=%s\n' "$idle_wake_ms"
		printf 'hold_delivered=%s\n' "${DELIVERED[hold]}"
		printf 'hold_held_notice=%s\n' "${NOTICE[hold]}"
		printf 'hold_send_result=%s\n' "${SEND[hold]}"
		printf 'refuse_delivered=%s\n' "${DELIVERED[refuse]}"
		printf 'refuse_send_result=%s\n' "${SEND[refuse]}"
		printf 'accept_delivered=%s\n' "${DELIVERED[accept]}"
		printf 'accept_dialog=%s\n' "${DIALOG[accept]}"
		printf 'accept_bypass_delivered=%s\n' "${DELIVERED[accept_bypass]}"
		printf 'accept_bypass_dialog=%s\n' "${DIALOG[accept_bypass]}"
	} >"$OUT/summary.txt"
}
rs_on_exit write_summary

# mark_unknown writes every key of TAG as unknown; the reason goes to
# observations.txt at the call site.
mark_unknown() {
	local tag="$1"
	DELIVERED["$tag"]=unknown
	TURN["$tag"]=unknown
	ORIGIN_OK["$tag"]=unknown
	SEND["$tag"]=unknown
	NOTICE["$tag"]=unknown
	case "$tag" in
	headless | headless_bp) DIALOG["$tag"]=n/a ;;
	*) DIALOG["$tag"]=unknown ;;
	esac
}

# start_interactive starts a tmux session under the user-scope peer adapter and
# waits for its composer and its inbox socket. A session that never becomes
# usable ends the probe: nothing can be observed without it.
start_interactive() {
	local window="$1" name="$2"
	shift 2
	rs_window "$window" claude --model haiku -n "$name" "$@"
	if ! rs_wait_ready "$window" 45; then
		rs_snap "$window" "pane-ready-timeout-$window.txt" || true
		rs_obs "$window: did not reach its input prompt within 45 s"
		return 1
	fi
	rs_obs_mode "$window"
	if ! rs_wait_socket "$name" 30; then
		rs_obs "$window: did not register an inbox socket within 30 s"
		return 1
	fi
	return 0
}

# listed_address prints the address the sender's list_agents reports for NAME,
# waiting 30 s after the session became ready. A session never listed is not a
# probe failure: its keys are recorded unknown while the other sessions run.
listed_address() {
	local name="$1" address
	address="$(rs_wait_agent "$SENDER" "$name" 30 || true)"
	if [[ "$address" == timeout || -z "$address" ]]; then
		rs_obs "$name: the sender did not list the session within 30 s after it was ready"
		return 1
	fi
	printf '%s\n' "$address"
	return 0
}

# count_assistant SID FILE copies the session's transcript records into FILE and
# prints how many assistant records it holds.
count_assistant() {
	local sid="$1" file="$2"
	rs_excerpt "$sid" "$file"
	grep -c '"type":"assistant"' "$OUT/$file" 2>/dev/null || true
}

# origin_is_adapter prints yes when the delivered record's origin pid is one of
# the session's adapter processes, no when the pid is read but is not one of
# them, and unknown when the record carries no pid or the session pid cannot be
# read. An empty pid is unknown, never no.
origin_is_adapter() {
	local file="$1" marker="$2" name="$3"
	local origin pid session_pid pids
	origin="$(rs_peer_turn_origin "$OUT/$file" "$marker" 2>/dev/null || true)"
	pid="$(printf '%s\n' "$origin" | sed -n 's/.*pid=\([0-9][0-9]*\).*/\1/p')"
	if [[ -z "$pid" ]]; then
		printf 'unknown\n'
		return 0
	fi
	session_pid="$(rs_session_pid_of "$name" 2>/dev/null || true)"
	if [[ -z "$session_pid" ]]; then
		printf 'unknown\n'
		return 0
	fi
	pids="$(rs_adapter_pids "$session_pid" 2>/dev/null || true)"
	if printf '%s\n' "$pids" | grep -qxF -- "$pid"; then
		printf 'yes\n'
	else
		printf 'no\n'
	fi
}

# turn_started_interactive prints yes once an assistant record beyond BEFORE
# appears or the pane shows a running turn, and no after SECONDS with neither.
# A delivered message that started no turn produces no assistant record.
turn_started_interactive() {
	local window="$1" sid="$2" before="$3" seconds="$4"
	local deadline=$((SECONDS + seconds)) now pane st
	while ((SECONDS < deadline)); do
		now="$(count_assistant "$sid" "turn-$window.jsonl")"
		if ((now > before)); then
			printf 'yes\n'
			return 0
		fi
		pane="$(tmux -L "$TMUX_SERVER" capture-pane -p -t "$window" 2>/dev/null || true)"
		st="$(rs_grep_status "$pane" -qF -- 'esc to interrupt')"
		if ((st == 0)); then
			printf 'yes\n'
			return 0
		fi
		sleep 0.5
	done
	printf 'no\n'
}

# turn_started_headless is the same for a headless session: only the transcript
# can show its turn.
turn_started_headless() {
	local sid="$1" before="$2" seconds="$3"
	local deadline=$((SECONDS + seconds)) now
	while ((SECONDS < deadline)); do
		now="$(count_assistant "$sid" "turn-$sid.jsonl")"
		if ((now > before)); then
			printf 'yes\n'
			return 0
		fi
		sleep 0.5
	done
	printf 'no\n'
}

# wait_delivery_or_dialog waits up to SECONDS for WINDOW to show the handshake
# dialog or for SID to record MARKER as a peer turn, and prints held, accepted
# or timeout.
wait_delivery_or_dialog() {
	local window="$1" sid="$2" marker="$3" file="$4" seconds="$5"
	rs_wait_held_or_peer_turn "$window" "$sid" "$marker" "$file" "$seconds"
}

# record_interactive sends one message into an interactive session and records
# its delivery, dialog, send result and turn. The caller passes whether the
# session was confirmed idle before the send; a timeout without that is unknown,
# never no. A held dialog is dismissed after it is recorded so a later step is
# not queued behind it.
record_interactive() {
	local tag="$1" address="$2" name="$3" window="$4" sid="$5" marker="$6" idle="$7" seconds="$8" want_turn="$9"
	local outcome before
	if [[ -z "$sid" ]]; then
		rs_obs "$tag: the session record holds no sessionId, so the delivery cannot be read"
		return 0
	fi
	before="$(count_assistant "$sid" "pre-$tag.jsonl")"
	SEND["$tag"]="$(rs_send "$SENDER" "$address" "$marker" "send-$tag.jsonl")"
	outcome="$(wait_delivery_or_dialog "$window" "$sid" "$marker" "rec-$tag.jsonl" "$seconds")"
	rs_snap "$window" "snap-$tag.txt" || true
	case "$outcome" in
	accepted)
		DELIVERED["$tag"]=yes
		DIALOG["$tag"]=no
		NOTICE["$tag"]=no
		ORIGIN_OK["$tag"]="$(origin_is_adapter "rec-$tag.jsonl" "$marker" "$name")"
		if [[ "$want_turn" == yes ]]; then
			TURN["$tag"]="$(turn_started_interactive "$window" "$sid" "$before" 60)"
		else
			TURN["$tag"]=unknown
		fi
		rs_obs "$tag: delivered; send ${SEND["$tag"]}; origin is adapter ${ORIGIN_OK["$tag"]}"
		;;
	held)
		DELIVERED["$tag"]=no
		DIALOG["$tag"]=yes
		NOTICE["$tag"]=yes
		ORIGIN_OK["$tag"]=n/a
		TURN["$tag"]=no
		rs_obs "$tag: held by the approval dialog; send ${SEND["$tag"]}"
		# The dialog opens focused on Deny, so Enter dismisses it without
		# delivering and a later step is not queued behind it.
		rs_keys "$window" Enter
		sleep 1
		rs_pane_idle "$window" 30 || true
		;;
	*)
		# A Held notice without the dialog title is still a hold: the pane says
		# the message did not reach the conversation.
		if [[ -s "$OUT/snap-$tag.txt" ]] && grep -qF -- 'Held' "$OUT/snap-$tag.txt"; then
			DELIVERED["$tag"]=no
			DIALOG["$tag"]=yes
			NOTICE["$tag"]=yes
			TURN["$tag"]=no
			rs_obs "$tag: a Held notice was on the pane within ${seconds} s and no record appeared, recorded as held; send ${SEND["$tag"]}"
		elif [[ "$idle" == yes && "${SEND["$tag"]}" == sent ]]; then
			DELIVERED["$tag"]=no
			DIALOG["$tag"]=no
			NOTICE["$tag"]=no
			TURN["$tag"]=no
			rs_obs "$tag: neither a delivered record nor a dialog within ${seconds} s while the session was idle and the send reported sent, recorded as no"
		else
			DELIVERED["$tag"]=unknown
			DIALOG["$tag"]=unknown
			NOTICE["$tag"]=unknown
			TURN["$tag"]=unknown
			rs_obs "$tag: neither a delivered record nor a dialog within ${seconds} s (idle before the send: $idle, send ${SEND["$tag"]}), recorded as unknown"
		fi
		ORIGIN_OK["$tag"]=n/a
		;;
	esac
}

# The headless session is driven through a fifo kept open read-write: with
# stream-json input the process reads user messages from standard input, and
# closing it ends the session. stop_headless terminates it between sessions.
headless_in=''
headless_pid=''
headless_in_open=0

launch_headless() {
	local name="$1" stream
	shift
	stream="$OUT/$name.stream.jsonl"
	headless_in="$R/ctl/$name.in"
	rm -f "$headless_in"
	mkfifo "$headless_in"
	exec 3<>"$headless_in"
	headless_in_open=1
	(
		cd "$WORK" && exec "$R/run" claude -p --model haiku \
			--input-format stream-json --output-format stream-json --verbose \
			-n "$name" "$@" \
			--debug-file "$R/debug/$name.debug"
	) <"$headless_in" >"$stream" 2>"$OUT/$name.stderr.txt" &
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
		# manual stop between two sessions.
		headless_pid=''
	fi
	return 0
}
rs_on_exit stop_headless

start_and_wait_headless() {
	local name="$1"
	shift
	launch_headless "$name" "$@"
	if ! rs_wait_socket "$name" 30; then
		rs_obs "$name: no inbox socket within 30 s (see $name.stderr.txt)"
		return 1
	fi
	if ! kill -0 "$headless_pid" 2>/dev/null || ! headless_process_alive; then
		rs_obs "$name: the headless process exited before it registered (see $name.stderr.txt)"
		return 1
	fi
	return 0
}

# record_headless sends one message into a fresh headless session and records
# its delivery, origin and turn. A fresh session is idle before its only send,
# so a missing record with a sent send is no, not unknown.
record_headless() {
	local tag="$1" address="$2" name="$3" marker="$4"
	local sid before
	sid="$(rs_session_id_of "$name" 2>/dev/null || true)"
	if [[ -z "$sid" ]]; then
		rs_obs "$tag: the session record holds no sessionId, so the delivery cannot be read"
		return 0
	fi
	before="$(count_assistant "$sid" "pre-$tag.jsonl")"
	SEND["$tag"]="$(rs_send "$SENDER" "$address" "$marker" "send-$tag.jsonl")"
	if rs_wait_peer_turn "$sid" "$marker" "rec-$tag.jsonl" "$PROBE_WAIT"; then
		DELIVERED["$tag"]=yes
		ORIGIN_OK["$tag"]="$(origin_is_adapter "rec-$tag.jsonl" "$marker" "$name")"
		TURN["$tag"]="$(turn_started_headless "$sid" "$before" 60)"
		rs_obs "$tag: delivered; send ${SEND["$tag"]}; origin is adapter ${ORIGIN_OK["$tag"]}; turn ${TURN["$tag"]}"
	elif [[ "${SEND["$tag"]}" == sent ]]; then
		DELIVERED["$tag"]=no
		ORIGIN_OK["$tag"]=n/a
		TURN["$tag"]=no
		rs_obs "$tag: no delivered record within ${PROBE_WAIT} s while the session was fresh and idle and the send reported sent, recorded as no"
	else
		DELIVERED["$tag"]=unknown
		ORIGIN_OK["$tag"]=n/a
		TURN["$tag"]=unknown
		rs_obs "$tag: no delivered record within ${PROBE_WAIT} s and send reported ${SEND["$tag"]}, recorded as unknown"
	fi
}

rs_tmux_start
rs_start_broker
rs_agent "$SENDER"

# The sender must itself be registered before any session can be looked up
# through it; its own address is the signature every delivery should carry.
# list_agents omits the caller from agents, so a self_address in its reply is
# the sign that the sender is registered.
signature_expected=unknown
sender_deadline=$((SECONDS + 30))
while ((SECONDS < sender_deadline)); do
	reply="$(rs_call "$SENDER" list_agents '{}' 2>/dev/null || true)"
	# The tool result's text is the JSON object; a tool-call hint may follow it
	# on its own line, so only the first line is parsed.
	signature_expected="$(printf '%s\n' "$reply" | jq -r '.text // empty' 2>/dev/null | head -n 1 | jq -r '.self_address // empty' 2>/dev/null || true)"
	[[ -n "$signature_expected" ]] && break
	sleep 1
done
if [[ -z "$signature_expected" ]]; then
	signature_expected=unknown
	rs_obs "the sender's list_agents reply carried no self_address within 30 s"
	exit 1
fi
rs_obs "the sender's self_address is $signature_expected"

# --- ordinary session, no inbound policy ------------------------------------
if ! start_interactive ad-ordinary ad-ordinary --permission-mode default; then
	exit 1
fi
ordinary_sid="$(rs_session_id_of ad-ordinary 2>/dev/null || true)"
ordinary_address=''
if ordinary_address="$(listed_address ad-ordinary)"; then
	idle=no
	rs_pane_idle ad-ordinary 60 && idle=yes
	record_interactive ordinary "$ordinary_address" ad-ordinary ad-ordinary "$ordinary_sid" mcp-delivery-ordinary "$idle" "$PROBE_WAIT" yes
else
	mark_unknown ordinary
fi

if [[ "${DELIVERED[ordinary]}" == yes ]]; then
	ordinary_origin="$(rs_peer_turn_origin "$OUT/rec-ordinary.jsonl" mcp-delivery-ordinary 2>/dev/null || true)"
	if [[ "$signature_expected" != unknown ]]; then
		case "$ordinary_origin" in
		*"name=$signature_expected"*) signature_in_record=yes ;;
		*) signature_in_record=no ;;
		esac
	fi
	if [[ "$signature_expected" != unknown && -s "$OUT/snap-ordinary.txt" ]]; then
		signature_on_pane="$(rs_sender_label_display "$OUT/snap-ordinary.txt" "$signature_expected")"
		# The pane can render the sender label a moment after the record exists,
		# so a second capture gives a slowly drawn label another chance.
		if [[ "$signature_on_pane" == not-shown ]]; then
			sleep 1
			rs_snap ad-ordinary snap-ordinary-late.txt || true
			if [[ -s "$OUT/snap-ordinary-late.txt" ]]; then
				signature_on_pane="$(rs_sender_label_display "$OUT/snap-ordinary-late.txt" "$signature_expected")"
			fi
		fi
	fi
	rs_obs "signature recorded: expected $signature_expected, in record $signature_in_record, on pane $signature_on_pane"
else
	rs_obs "signature: the ordinary baseline message was not delivered, so the record and pane show nothing to read"
fi

# Idle wake: with the session idle, one more message should start a turn within
# 20 s without typed input. A session not confirmed idle makes it unknown.
if [[ "$ordinary_address" != '' && -n "$ordinary_sid" ]]; then
	rs_pane_idle ad-ordinary 120 || true
	idle=no
	rs_pane_idle ad-ordinary 60 && idle=yes
	idle_before="$(count_assistant "$ordinary_sid" idle-before.jsonl)"
	idle_start="$(rs_now_ms)"
	idle_send="$(rs_send "$SENDER" "$ordinary_address" mcp-delivery-idle send-idle.jsonl)"
	if [[ "$idle" != yes ]]; then
		rs_obs "idle wake: the session was not confirmed idle within 60 s, so the turn result is unknown"
	elif [[ "$idle_send" != sent ]]; then
		rs_obs "idle wake: send_message reported $idle_send, so the turn result is unknown"
	else
		deadline=$((SECONDS + IDLE_WAKE_WAIT))
		while ((SECONDS < deadline)); do
			idle_now="$(count_assistant "$ordinary_sid" idle-wake.jsonl)"
			if ((idle_now > idle_before)); then
				idle_wake_turn=yes
				idle_wake_ms=$(( $(rs_now_ms) - idle_start ))
				break
			fi
			sleep 0.5
		done
		if [[ "$idle_wake_turn" != yes ]]; then
			idle_wake_turn=no
			rs_obs "idle wake: no assistant record within ${IDLE_WAKE_WAIT} s while the session was idle, recorded as no"
		fi
	fi
	rs_snap ad-ordinary snap-idle-wake.txt || true
	rs_obs "idle wake: turn $idle_wake_turn, waited $(( $(rs_now_ms) - idle_start )) ms"
else
	rs_obs "idle wake: the ordinary session was not listed, so no idle-wake message was sent"
fi

# --- bypass-permissions session, no inbound policy --------------------------
if ! start_interactive ad-bypass ad-bypass --dangerously-skip-permissions; then
	exit 1
fi
bypass_sid="$(rs_session_id_of ad-bypass 2>/dev/null || true)"
if bypass_address="$(listed_address ad-bypass)"; then
	idle=no
	rs_pane_idle ad-bypass 60 && idle=yes
	record_interactive bypass "$bypass_address" ad-bypass ad-bypass "$bypass_sid" mcp-delivery-bypass "$idle" "$PROBE_WAIT" yes
else
	mark_unknown bypass
fi

# --- headless session, no inbound policy ------------------------------------
if ! start_and_wait_headless ad-headless --permission-mode default; then
	exit 1
fi
if headless_address="$(listed_address ad-headless)"; then
	record_headless headless "$headless_address" ad-headless mcp-delivery-headless
else
	mark_unknown headless
fi
stop_headless

# --- headless session that skips permissions, no inbound policy -------------
if ! start_and_wait_headless ad-headless-bp --dangerously-skip-permissions; then
	exit 1
fi
if headless_bp_address="$(listed_address ad-headless-bp)"; then
	record_headless headless_bp "$headless_bp_address" ad-headless-bp mcp-delivery-headless-bp
else
	mark_unknown headless_bp
fi
stop_headless

# --- explicit hold, in a fresh ordinary session -----------------------------
rs_set_inbound_policy hold
if ! start_interactive ad-hold ad-hold --permission-mode default; then
	exit 1
fi
hold_sid="$(rs_session_id_of ad-hold 2>/dev/null || true)"
if hold_address="$(listed_address ad-hold)"; then
	idle=no
	rs_pane_idle ad-hold 60 && idle=yes
	record_interactive hold "$hold_address" ad-hold ad-hold "$hold_sid" mcp-delivery-hold "$idle" "$PROBE_WAIT" no
else
	mark_unknown hold
fi

# --- explicit refuse, in a fresh ordinary session ---------------------------
rs_set_inbound_policy refuse
if ! start_interactive ad-refuse ad-refuse --permission-mode default; then
	exit 1
fi
refuse_sid="$(rs_session_id_of ad-refuse 2>/dev/null || true)"
if refuse_address="$(listed_address ad-refuse)"; then
	idle=no
	rs_pane_idle ad-refuse 60 && idle=yes
	record_interactive refuse "$refuse_address" ad-refuse ad-refuse "$refuse_sid" mcp-delivery-refuse "$idle" "$REFUSE_WAIT" no
else
	mark_unknown refuse
fi

# --- explicit accept, in a fresh ordinary session ---------------------------
rs_set_inbound_policy accept
if ! start_interactive ad-accept ad-accept --permission-mode default; then
	exit 1
fi
accept_sid="$(rs_session_id_of ad-accept 2>/dev/null || true)"
if accept_address="$(listed_address ad-accept)"; then
	idle=no
	rs_pane_idle ad-accept 60 && idle=yes
	record_interactive accept "$accept_address" ad-accept ad-accept "$accept_sid" mcp-delivery-accept "$idle" "$PROBE_WAIT" no
else
	mark_unknown accept
fi

# --- explicit accept, in a fresh session that skips permissions -------------
if ! start_interactive ad-accept-bypass ad-accept-bypass --dangerously-skip-permissions; then
	exit 1
fi
accept_bypass_sid="$(rs_session_id_of ad-accept-bypass 2>/dev/null || true)"
if accept_bypass_address="$(listed_address ad-accept-bypass)"; then
	idle=no
	rs_pane_idle ad-accept-bypass 60 && idle=yes
	record_interactive accept_bypass "$accept_bypass_address" ad-accept-bypass ad-accept-bypass "$accept_bypass_sid" mcp-delivery-accept-bypass "$idle" "$PROBE_WAIT" no
else
	mark_unknown accept_bypass
fi

rs_obs "probe finished"
