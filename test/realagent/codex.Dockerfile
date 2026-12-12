# Codex CLI for the real-agent tests. The version is pinned so a Codex update
# changes this file and the suite deliberately, not silently. The base image is
# pinned by digest, with the tag kept for reading. The container runs as the
# invoking account with no network and no added capability; the stub model it
# talks to listens on loopback inside the container.
FROM node:22-bookworm-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070

RUN apt-get update \
	&& apt-get install -y --no-install-recommends ca-certificates procps tmux \
	&& apt-get clean

RUN npm install --global @openai/codex@0.175.0

WORKDIR /work
CMD ["sleep", "infinity"]
