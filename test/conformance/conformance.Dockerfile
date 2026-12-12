# The conformance suite's scenario image: the official python:3.11.18 image
# (python:3.11-slim-bookworm), pinned by its multi-platform index digest, which
# is Debian bookworm with Python at the SDK's minimum version. It carries the
# fixed ordinary accounts the scenarios switch between, a writable /run/user
# for the runtime-directory fallback, the system Broker's configuration, and a
# wheelhouse of every Python package the SDK's lock file names. The suite
# copies the Broker and each language's program directory in at run time, so
# the image carries only what a driver needs, and no Go toolchain.
FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1

# requirements-dev.txt joins the build context, so a changed lock file changes
# the image tag. Downloading the wheelhouse here is the container mode's only
# use of the network; pip caches nothing.
COPY requirements-dev.txt /opt/conformance/requirements-dev.txt

RUN groupadd --gid 61000 conformance \
 && useradd --uid 61000 --gid 61000 --create-home --home-dir /home/conformance --shell /bin/sh conformance \
 && groupadd --gid 61001 other \
 && useradd --uid 61001 --gid 61001 --create-home --home-dir /home/other --shell /bin/sh other \
 && groupadd --gid 61002 peers \
 && usermod --append --groups peers conformance \
 && mkdir -p /etc/peers /opt/conformance/bin /opt/conformance/testenv /opt/conformance/work /opt/conformance/wheelhouse /run/user \
 && chown -R conformance:conformance /opt/conformance \
 && chmod 1777 /run/user \
 && printf 'broker:\n  listen: ""\n  local_socket_group: peers\n  local_socket_mode: "0660"\nupdate:\n  check: false\n' > /etc/peers/config.yaml \
 && chmod 0644 /etc/peers/config.yaml \
 && python3 -m pip download --no-cache-dir --require-hashes --disable-pip-version-check --quiet \
      -r /opt/conformance/requirements-dev.txt -d /opt/conformance/wheelhouse

USER conformance
