# The conformance suite's scenario image: the official python:3.11.18 image
# (python:3.11-slim-bookworm), pinned by its multi-platform index digest, which
# is Debian bookworm with Python at the SDK's minimum version. It carries the
# fixed ordinary accounts the scenarios switch between, a writable /run/user
# for the runtime-directory fallback, the system Broker's configuration, a
# wheelhouse of every Python package the SDK's lock file names, Node.js 22 with
# its headers and Node.js 24, and the npm cache of the TypeScript SDK's lock
# file. The suite copies the Broker and each language's program directory in at
# run time, so the image carries only what a driver needs, and no Go toolchain.
# It reaches the network only while it is built; a scenario container runs
# offline.
FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1 AS node

# Node.js 22 is the TypeScript SDK's minimum release line and Node.js 24 the
# newest one it supports. Each tarball is pinned by version and SHA-256, checked
# here, and unpacked for the architecture the image is built for.
ARG TARGETARCH

RUN python3 - <<'PY'
import hashlib, os, shutil, tarfile, urllib.request

sums = {
    "22.24.0": {
        "arm64": "2c80687029b236cb3db838be270e061391b6cee0bf32ac9aa303a3f15c405152",
        "x64": "d97f6cf3dcda8aac8401ffc168b0e6b6debb387a10816752e40e4bc88de33fa2",
    },
    "24.24.0": {
        "arm64": "1d72b6c0f94bed300f455af7a57c373b1b899cf6768c51176b336a200db5de31",
        "x64": "e18f625c59096773a08eabc889e41a9b44a265478ca3ad36441b66f8216dde17",
    },
}
arch = {"amd64": "x64", "arm64": "arm64"}[os.environ["TARGETARCH"]]
for version, by_arch in sums.items():
    name = "node-v%s-linux-%s" % (version, arch)
    path = "/tmp/" + name + ".tar.xz"
    url = "https://nodejs.org/dist/v%s/%s.tar.xz" % (version, name)
    with urllib.request.urlopen(url) as resp, open(path, "wb") as out:
        shutil.copyfileobj(resp, out)
    with open(path, "rb") as tarball:
        digest = hashlib.sha256(tarball.read()).hexdigest()
    if digest != by_arch[arch]:
        raise SystemExit("%s: sha256 is %s, want %s" % (name, digest, by_arch[arch]))
    with tarfile.open(path, "r:xz") as tar:
        tar.extractall("/opt", filter="data")
    os.rename("/opt/" + name, "/opt/node" + version.split(".")[0])
PY

# The npm cache holds every package the TypeScript SDK's lock file names, so the
# final stage installs offline. npm ci here runs with no lifecycle script, which
# needs no compiler and builds no addon.
FROM node AS npmcache

ENV PATH=/opt/node22/bin:$PATH \
    npm_config_cache=/opt/npm-cache

COPY package.json package-lock.json /opt/typescript/
WORKDIR /opt/typescript
RUN npm ci --ignore-scripts

FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1

# requirements-dev.txt, package.json and package-lock.json join the build
# context, so a changed lock file changes the image tag. Downloading the
# wheelhouse here and filling the npm cache in its own stage are the container
# mode's only use of the network; pip caches nothing.
COPY requirements-dev.txt /opt/conformance/requirements-dev.txt

# g++ and make are pinned to the versions Debian bookworm carries; node-gyp uses
# them with the image's Python to build the TypeScript SDK's addon against the
# Node.js 22 headers.
RUN apt-get update \
 && apt-get install -y --no-install-recommends g++=4:12.2.0-3 make=4.3-4.1 \
 && groupadd --gid 61000 conformance \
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

COPY --from=node /opt/node22 /opt/node22
COPY --from=node /opt/node24 /opt/node24
# The cache is the conformance account's, so a run's npm ci may write its logs
# there; the final stage copies only the cache, never the cache stage's tree.
COPY --from=npmcache --chown=conformance:conformance /opt/npm-cache /opt/npm-cache
ENV npm_config_cache=/opt/npm-cache

USER conformance
