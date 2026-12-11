# Container image for the system Broker end-to-end tests: the base image plus
# systemd, the peers-users (gid 2001) and peers-admins (gid 2002) groups, the
# linger files for the peer, other and diruser accounts, the fake claude, the
# coverage sudoers drop-in, the e2e sudoers drop-in with its secure_path, the
# adminmember, alice and e2elog accounts, and the world-writable /shared
# directory a pair exchange uses.
ARG BASE
FROM ${BASE}

# REQ-broker-config-096: the systemd image runs systemd and the system-level
# services as root.
USER root

# The program-name links the base image carries; a scenario that tests creating,
# replacing or removing a link starts without them.
RUN ln -sfn peers /usr/local/bin/peers-broker \
 && ln -sfn peers /usr/local/bin/peers-relay

ENV LANG=C.UTF-8
ENV DEBIAN_FRONTEND=noninteractive

# apt recreates /var/lib/apt/lists, partial/ included, at its next update.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        systemd \
        systemd-sysv \
        dbus \
        dbus-user-session \
        libpam-systemd \
        libnss-extrausers \
        acl \
        sudo \
        strace \
        curl \
        fish \
        zsh \
 && rm -rf /var/lib/apt/lists

# These units write state the host kernel shares with every process on the
# machine: sysctls, binfmt_misc registrations, kernel modules, udev's devices
# and rules, the system clock and the hardware database. Masking them keeps a
# container from changing the host (CLAUDE.md, "Tests"), while logind, the user
# managers, journald and dbus stay available to the scenarios.
RUN systemctl mask -- \
        systemd-sysctl.service \
        systemd-binfmt.service \
        proc-sys-fs-binfmt_misc.automount \
        proc-sys-fs-binfmt_misc.mount \
        systemd-modules-load.service \
        systemd-udevd.service \
        systemd-udevd-control.socket \
        systemd-udevd-kernel.socket \
        systemd-udev-trigger.service \
        systemd-udev-settle.service \
        systemd-timesyncd.service \
        systemd-hwdb-update.service

RUN groupadd --gid 2001 peers-users \
 && groupadd --gid 2002 peers-admins \
 && usermod -aG peers-users peer

# The default image carries the relay account and group a system-level relay
# runs as, for the scenarios that need a system relay but do not test creating
# it. The image built with RELAY_ACCOUNT=0 omits them, and the tests of
# REQ-broker-config-124 and REQ-broker-config-135 run in that one.
ARG RELAY_ACCOUNT=1
RUN if [ "$RELAY_ACCOUNT" = "1" ]; then \
        groupadd --system peers-relay \
        && useradd --system --gid peers-relay --home-dir /var/lib/peers-relay \
               --no-create-home --shell /usr/sbin/nologin --comment "peers relay" peers-relay; \
    fi

# diruser and dirgroup exist only in the extrausers source so the Broker must
# resolve them through NSS. dirshare is only a supplementary group of diruser,
# so only an initgroups lookup grants access through it. The locked shadow entry
# exists because starting diruser's user manager goes through PAM, which needs
# one to set up the session.
RUN mkdir -p /var/lib/extrausers \
 && printf 'diruser:x:2100:2100:Directory Services User:/home/diruser:/bin/sh\n' \
        > /var/lib/extrausers/passwd \
 && printf 'dirgroup:x:2100:\ndirshare:x:2101:diruser\n' > /var/lib/extrausers/group \
 && printf 'diruser:*:19000:0:99999:7:::\n' > /var/lib/extrausers/shadow \
 && chgrp shadow /var/lib/extrausers/shadow \
 && chmod 0644 /var/lib/extrausers/passwd /var/lib/extrausers/group \
 && chmod 0640 /var/lib/extrausers/shadow \
 && mkdir -p /home/diruser \
 && chown 2100:2100 /home/diruser \
 && chmod 0755 /home/diruser \
 && sed -i -E \
        -e 's/^(passwd:[[:space:]]*).*/\1files extrausers/' \
        -e 's/^(group:[[:space:]]*).*/\1files extrausers/' \
        -e 's/^(shadow:[[:space:]]*).*/\1files extrausers/' \
        /etc/nsswitch.conf \
 && grep -Eq '^passwd:[[:space:]]+files[[:space:]]+extrausers' /etc/nsswitch.conf \
 && grep -Eq '^group:[[:space:]]+files[[:space:]]+extrausers' /etc/nsswitch.conf \
 && grep -Eq '^shadow:[[:space:]]+files[[:space:]]+extrausers' /etc/nsswitch.conf

# The linger files start these three accounts' user managers at boot. The step
# comes after the extrausers layer for diruser, which logind resolves through
# NSS.
RUN mkdir -p /var/lib/systemd/linger \
 && touch /var/lib/systemd/linger/peer /var/lib/systemd/linger/other /var/lib/systemd/linger/diruser \
 && chmod 0644 /var/lib/systemd/linger/peer /var/lib/systemd/linger/other /var/lib/systemd/linger/diruser

# The accounts a scenario needs come from the image. adminmember is a member of
# peers-admins, alice is a plain home account, and e2elog is a system account in
# systemd-journal so the full journal stays readable without root. None of them
# carries a linger file.
RUN groupadd --gid 2200 adminmember \
 && useradd --uid 2200 --gid 2200 --create-home --home-dir /home/adminmember \
        --shell /bin/sh --groups peers-admins adminmember \
 && useradd --uid 2300 --create-home --home-dir /home/alice \
        --shell /bin/sh alice \
 && useradd --system --no-create-home --home-dir /nonexistent \
        --shell /usr/sbin/nologin --groups systemd-journal e2elog

# /shared is the mount point of the pair-shared volume. A fresh volume copies
# this directory and keeps its mode, so every role's account can write the
# exchange files.
RUN install -d -o root -g root -m 1777 /shared

# Restart=always lets an account bring its user manager back without root: the
# account SIGKILLs its own systemd --user, systemd[1] starts user@UID again, and
# the new manager reads default.target and starts the enabled user services, as
# a login would. RestartSec is short because the test waits seconds for the
# service to return.
RUN install -d -o root -g root -m 0755 /etc/systemd/system/user@.service.d \
 && printf '[Service]\nRestart=always\nRestartSec=1s\n' > /etc/systemd/system/user@.service.d/restart.conf \
 && chown root:root /etc/systemd/system/user@.service.d/restart.conf \
 && chmod 0644 /etc/systemd/system/user@.service.d/restart.conf

# The fake claude every system test shares: /usr/bin/claude lets the fixed
# account PATH find it, and the state directory is world-writable without the
# sticky bit so every account can replace what another account wrote.
COPY claude /usr/local/bin/claude
RUN chmod 0755 /usr/local/bin/claude \
 && ln -sf /usr/local/bin/claude /usr/bin/claude \
 && install -d -o root -g root -m 0777 /var/lib/peers-claude-state

# The fake codex every system test shares. /usr/local/bin is on the account
# PATH the install script resolves through the target account's login shell,
# and the state directory is world-writable without the sticky bit so every
# account can replace what another account wrote.
COPY codex /usr/local/bin/codex
RUN chmod 0755 /usr/local/bin/codex \
 && install -d -o root -g root -m 0777 /var/lib/peers-codex-state

# The fake opencode is the shared fakeopencode program answering to the name
# opencode: it keeps the account's global configuration file for mcp add and
# mcp list, which the install script and peers uninstall read and edit. It is
# linked only under /usr/local/bin so a test can hide it with a PATH that omits
# that directory.
RUN ln -sf /usr/local/bin/fakeopencode /usr/local/bin/opencode

# The coverage drop-in keeps GOCOVERDIR across sudo. sudo ignores a file not
# owned by uid 0, and visudo checks the content at build time.
RUN printf 'Defaults env_keep += "GOCOVERDIR"\n' > /etc/sudoers.d/e2e-cover \
 && chown root:root /etc/sudoers.d/e2e-cover \
 && chmod 0440 /etc/sudoers.d/e2e-cover \
 && visudo -cf /etc/sudoers.d/e2e-cover

# The e2e drop-in gives diruser, the NSS-only install account, the sudo rights
# the product-sudo scenarios need, and sets the secure_path SudoEnv reproduces
# for a root command. visudo checks the content at build time.
RUN printf '%s\n' \
        'Defaults secure_path="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"' \
        'Defaults !use_pty' \
        'Defaults env_keep += "PEERS_TEST_RELEASE_BASE"' \
        'diruser ALL=(ALL:ALL) NOPASSWD: ALL' \
        > /etc/sudoers.d/e2e-sudo \
 && chown root:root /etc/sudoers.d/e2e-sudo \
 && chmod 0440 /etc/sudoers.d/e2e-sudo \
 && visudo -cf /etc/sudoers.d/e2e-sudo


STOPSIGNAL SIGRTMIN+3
ENTRYPOINT []
CMD ["/sbin/init"]
