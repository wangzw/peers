# The conformance suite's scenario image: an SDK-neutral base with the fixed
# ordinary accounts the scenarios switch between, a writable /run/user for the
# runtime-directory fallback, and the system Broker's configuration. The suite
# copies the Broker and each language's program directory in at run time, so
# the image carries only what a Go driver needs.
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e

RUN groupadd --gid 61000 conformance \
 && useradd --uid 61000 --gid 61000 --create-home --home-dir /home/conformance --shell /bin/sh conformance \
 && groupadd --gid 61001 other \
 && useradd --uid 61001 --gid 61001 --create-home --home-dir /home/other --shell /bin/sh other \
 && groupadd --gid 61002 peers \
 && usermod --append --groups peers conformance \
 && mkdir -p /etc/peers /opt/conformance/bin /opt/conformance/testenv /opt/conformance/work /run/user \
 && chown -R conformance:conformance /opt/conformance \
 && chmod 1777 /run/user \
 && printf 'broker:\n  listen: ""\n  local_socket_group: peers\n  local_socket_mode: "0660"\nupdate:\n  check: false\n' > /etc/peers/config.yaml \
 && chmod 0644 /etc/peers/config.yaml \
 && apt-get clean

USER conformance
