#!/bin/sh
# hosta-init.sh prepares the peer host container: it writes the user Broker
# configuration, starts the user Broker as the container's account, and prints
# the container IP.
set -eu

# The container runs as an ordinary account, so `peers service run` starts a
# user Broker: it reads $HOME/.peers/config.yaml and keeps its runtime
# directory at /tmp/peers-<uid>, not the system /etc/peers and /run/peers.
CONFIG_DIR="${HOME:?HOME must be set}/.peers"
BROKER_SOCKET="/tmp/peers-$(id -u)/broker.sock"

mkdir -p "$CONFIG_DIR" /rs/cfg/sessions /rs/work
# The Broker refuses a configuration directory accessible by group or other,
# and the simulated Agent session directory stays private to the account.
chmod 700 "$CONFIG_DIR" /rs/cfg/sessions

cat >"$CONFIG_DIR/config.yaml" <<'EOF'
broker:
  listen: 0.0.0.0:17443
  alias: hostA
EOF
chmod 600 "$CONFIG_DIR/config.yaml"

cat >/rs/work/.peers.yaml <<'EOF'
topics: [rs-probe]
EOF

peers service run >/rs/broker.log 2>&1 &
broker_pid=$!

# Wait for the socket: the Broker announces readiness only on standard error,
# which goes to the log.
attempt=0
while [ ! -S "$BROKER_SOCKET" ]; do
	attempt=$((attempt + 1))
	if [ "$attempt" -gt 100 ]; then
		echo "hosta-init: broker socket $BROKER_SOCKET did not appear" >&2
		exit 1
	fi
	if ! kill -0 "$broker_pid" 2>/dev/null; then
		echo "hosta-init: broker exited before creating $BROKER_SOCKET" >&2
		cat /rs/broker.log >&2 || true
		exit 1
	fi
	sleep 0.1
done

# Print only the address: the caller captures the whole output as the container IP.
hostname -i | awk '{print $1}'
