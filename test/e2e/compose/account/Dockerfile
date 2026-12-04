# Account image for the end-to-end tests: the base test image with its peer
# account renamed to ACCOUNT, keeping that account's uid, gid and home
# directory. The base image ends with USER peer, so the rename runs as root and
# the image switches back to the renamed account. Docker resolves the name
# against the container's /etc/passwd when it starts it.
ARG BASE
FROM ${BASE}

ARG ACCOUNT

USER root
RUN set -eu; \
    if ! getent passwd peer >/dev/null; then \
        echo "the base image has no peer account" >&2; \
        exit 1; \
    fi; \
    sed -i "s/^peer:/${ACCOUNT}:/" /etc/passwd; \
    getent passwd "${ACCOUNT}" >/dev/null

USER ${ACCOUNT}
