# Container image for the system Broker end-to-end tests: the base image plus
# systemd, the peers-users (gid 2001) and peers-admins (gid 2002) groups, the
# linger files for the peer, other and diruser accounts, the fake claude and
# the coverage sudoers drop-in. A test adds members to peers-admins at run
# time.
ARG BASE
FROM ${BASE}

USER root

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
 && rm -rf /var/lib/apt/lists

RUN groupadd --gid 2001 peers-users \
 && groupadd --gid 2002 peers-admins \
 && usermod -aG peers-users peer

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

# The coverage drop-in keeps GOCOVERDIR across sudo. sudo ignores a file not
# owned by uid 0, and visudo checks the content at build time.
RUN printf 'Defaults env_keep += "GOCOVERDIR"\n' > /etc/sudoers.d/e2e-cover \
 && chown root:root /etc/sudoers.d/e2e-cover \
 && chmod 0440 /etc/sudoers.d/e2e-cover \
 && visudo -cf /etc/sudoers.d/e2e-cover

STOPSIGNAL SIGRTMIN+3
ENTRYPOINT []
CMD ["/sbin/init"]
