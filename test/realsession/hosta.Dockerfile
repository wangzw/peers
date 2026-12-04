# hosta runs as an ordinary account so its Broker is a user Broker; no
# requirement these probes verify runs the peer host as root.
FROM debian:bookworm-slim

RUN useradd --uid 1000 --create-home --home-dir /home/rs --shell /bin/sh rs \
	&& mkdir -p /rs \
	&& chown rs:rs /rs

USER 1000:1000
WORKDIR /home/rs
