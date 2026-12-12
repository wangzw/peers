# opencode for the real-agent tests. The version and both release archives'
# SHA-256 sums are pinned so an opencode update changes this file and the suite
# deliberately, not silently. opencode 2.x ships only as GitHub release
# binaries, never as an npm package (ruling A3). The base image is pinned by
# digest, with the tag kept for reading. The container runs as the invoking
# account with no network and no added capability; the stub model it talks to
# listens on loopback inside the container.
FROM ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391

# The release tag and the SHA-256 of each linux archive at that tag. The
# amd64 archive is the x64 one; the baseline and musl variants are not used.
ARG OPENCODE_VERSION=v2.5.0
ARG OPENCODE_ARM64_SHA256=23ca0076a63c187405eb16a659cb4de319200b16d022915baa84fda5f759836c
ARG OPENCODE_X64_SHA256=2f98ccdfaeb230b02cefc2088cf550bd35bc4e25118d1e4def4da953acd3e128

RUN apt-get update \
	&& apt-get install -y --no-install-recommends ca-certificates curl git procps tmux \
	&& apt-get clean

# Pick the archive for the build's architecture, verify its pinned SHA-256
# before unpacking, and install the single `opencode` executable it holds.
RUN set -eux; \
	arch="$(uname -m)"; \
	case "$arch" in \
		aarch64|arm64) asset="opencode-linux-arm64.tar.gz"; sum="$OPENCODE_ARM64_SHA256" ;; \
		x86_64|amd64) asset="opencode-linux-x64.tar.gz"; sum="$OPENCODE_X64_SHA256" ;; \
		*) echo "opencode.Dockerfile: unsupported architecture $arch" >&2; exit 1 ;; \
	esac; \
	curl -fsSL --max-time 900 -o "/tmp/$asset" \
		"https://github.com/anomalyco/opencode/releases/download/$OPENCODE_VERSION/$asset"; \
	echo "$sum  /tmp/$asset" | sha256sum -c -; \
	tar -xzf "/tmp/$asset" -C /usr/local/bin opencode; \
	chmod 0755 /usr/local/bin/opencode; \
	rm -f "/tmp/$asset"

# A writable home is mounted at /ra by the driver; the working directory is
# /ra/work. The terminal runs in tmux, started by the driver as the invoking
# account.
WORKDIR /ra/work
CMD ["sleep", "infinity"]
