#!/bin/sh
# The entrypoint of a demo host. The recorder mounts the host's runtime
# directory at /home/user, which is HOME: it holds bin/, demo/, stub/ and the
# Broker's .peers/. The entrypoint starts the Broker and the stub model, which
# the Claude Code session talks to, and the one demo service this host runs.
set -eu

: "${HOME:=/home/user}"
: "${DEMO_HOST:?DEMO_HOST is required}"
: "${DEMO_ROLE:?DEMO_ROLE is required}"

mkdir -p "$HOME/.peers" "$HOME/stub" /var/log/checkout /var/log/orders
chmod 700 "$HOME/.peers"

if [ ! -d "$HOME/demo" ]; then
	mkdir -p "$HOME/demo"
fi

"$HOME/bin/peers-broker" run >"$HOME/broker.log" 2>&1 &

"$HOME/bin/stubmodel" \
	-listen 127.0.0.1:0 \
	-control "$HOME/stub/control.json" \
	-log "$HOME/stub/requests.jsonl" \
	-port-file "$HOME/stub/port" >"$HOME/stub.log" 2>&1 &

case "$DEMO_ROLE" in
checkout)
	python3 /opt/demo/checkout.py >"$HOME/checkout.log" 2>&1 &
	;;
orders)
	python3 /opt/demo/orders.py >"$HOME/orders.log" 2>&1 &
	;;
esac

exec sleep infinity
