# Claude Code for the real-agent tests. The npm version and the base image
# digest are pinned so a Claude Code or base image update changes this file and
# the suite deliberately, not silently. The version is the npm `stable` tag at
# the time of probe #757 (2026-12-12), above the v2.1.224 floor the agent
# messaging requirements state. The container runs as the invoking account with
# no network and no added capability; the stub model it talks to listens on
# loopback inside the container.
FROM node:22-bookworm-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070

RUN apt-get update \
	&& apt-get install -y --no-install-recommends ca-certificates procps tmux \
	&& apt-get clean

RUN npm install --global @anthropic-ai/claude-code@2.1.332

WORKDIR /work
CMD ["sleep", "infinity"]
