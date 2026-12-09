# hosta runs as an ordinary account so its Broker is a user Broker; no
# requirement these probes verify runs the peer host as root.
FROM debian:bookworm-slim

# The peers binary is mounted at /usr/local/bin/peers; the links let hosta-init
# start peers-broker run as a program name from that same binary.
RUN useradd --uid 1000 --create-home --home-dir /home/rs --shell /bin/sh rs \
	&& mkdir -p /rs \
	&& chown rs:rs /rs \
	&& ln -s peers /usr/local/bin/peers-broker \
	&& ln -s peers /usr/local/bin/peers-relay

USER 1000:1000
WORKDIR /home/rs
