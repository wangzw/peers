# Codex CLI for the real-agent tests. The version is pinned so a Codex update
# changes this file and the suite deliberately, not silently. The container
# runs as the invoking account with no network and no added capability; the
# stub model it talks to listens on loopback inside the container.
FROM node:22-bookworm-slim

RUN apt-get update \
	&& apt-get install -y --no-install-recommends ca-certificates procps tmux \
	&& apt-get clean

RUN npm install --global @openai/codex@0.175.0

WORKDIR /work
CMD ["sleep", "infinity"]
