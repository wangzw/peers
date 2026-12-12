# The image of a demo host: the Claude Code version the real-agent suite pins,
# the programs the two hosts run, and the files of the incident the demo
# investigates. The base image and the Claude Code version must move together
# with test/realagent/claude.Dockerfile, which pins the same two.
#
# The Debian packages come from a snapshot.debian.org timestamp, so apt
# resolves the same versions on every build. The base image digest alone does
# not pin them: the tag's apt sources move. tmux is pinned here because the
# recorder drives both sessions through it.
FROM node:22-bookworm-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070

ARG DEBIAN_SNAPSHOT=20261201T000000Z

# The modification time of the root-owned orders configuration, which the
# demo's replies quote. The recorder computes it as the run's time minus the
# interval the original recording showed, so the timestamp moves with the
# recording's real clock.
ARG DEMO_CONFIG_MTIME="2026-12-12 02:25:00"

RUN printf 'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/%s bookworm main\n' "$DEBIAN_SNAPSHOT" >/etc/apt/sources.list \
	&& rm -f /etc/apt/sources.list.d/*.sources \
	&& apt-get update \
	&& apt-get install -y --no-install-recommends \
		ca-certificates=20230311+deb12u1 \
		procps=2:4.0.2-3 \
		python3=3.11.2-1+b1 \
		tmux=3.3a-3 \
	&& apt-get clean \
	&& rm -rf /var/lib/apt/lists

RUN npm install --global @anthropic-ai/claude-code@2.1.332

COPY orders.py checkout.py /opt/demo/
COPY orders/config.yaml /etc/orders/config.yaml
RUN touch -d "${DEMO_CONFIG_MTIME}" /etc/orders/config.yaml

COPY entrypoint.sh /usr/local/bin/demo-entrypoint
RUN chmod 0755 /usr/local/bin/demo-entrypoint /opt/demo/orders.py /opt/demo/checkout.py \
	&& mkdir -p /home/user/demo /var/log/checkout /var/log/orders \
	&& chmod 0777 /home/user /home/user/demo /var/log/checkout /var/log/orders

WORKDIR /home/user/demo
CMD ["/usr/local/bin/demo-entrypoint"]
