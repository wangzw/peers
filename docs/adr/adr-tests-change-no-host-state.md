# Tests change no network configuration, capture no packets, assume neither sudo nor their account, and use root only where a requirement says so

## Context

Tests in this project run on a developer's machine under whatever account the developer uses, root included, on CI runners, and inside containers that the end-to-end harness starts through docker compose. Fault, address-change and byte-recording scenarios are most easily built with network changes and packet capture: `iptables` and `ip6tables` rules refuse, drop or count packets and rewrite addresses; `ss -K` ends a connection; routes, interface addresses, links and `sysctl` values change; `tcpdump` captures packets. Setup steps most easily reach for root through `sudo`, or through a root shell in a container, where the product needs none.

These tools reach beyond the test that uses them. Changing network configuration needs `CAP_NET_ADMIN`, and on a developer's machine or CI runner the change outlives the run; a privileged system container's root reaches the host, whose cgroup tree the container mounts read-write. Packet capture needs `CAP_NET_RAW` and records traffic that is not the test's own. Root held for a purpose other than the product's own behaviour lets a test exercise paths no requirement describes.

A test that obtains root itself behaves differently from machine to machine. Where `sudo` asks for a password the test waits or fails; where sudo needs no password, as on GitHub-hosted runners, it acts as root although an ordinary account started the run; where sudo is missing it fails. A test that depends on not running as root, such as one that observes a permission denial, fails when the suite runs as root, and a test that picks its account from `SUDO_UID` or `SUDO_USER` depends on how it was started. Which account runs a test is decided by whoever starts it.

Some behaviour does need root, because the product requires it: a [system Broker](../glossary.md) runs as root, and installing and starting a system-level [relay](../glossary.md) service and creating its relay account need root, and the system Broker decides a caller's permission in a check process that runs as root. Some product behaviour itself runs `sudo`: the install script and `peers uninstall` re-execute through sudo when an ordinary account asks for a system-level action. A test that needs a network change, or root the product itself does not need, depends on that privilege wherever it runs, a container included.

## Options Considered

### Restrict only the machine that runs the tests and leave container internals free

The rules bind the developer's machine and the CI runner, while a test inside a disposable container may still run `iptables`, `tcpdump` and `ss -K` and act as root.

**Rejected**: the network changes and packet captures of the test tree are made inside containers, so the rules would bind only the uses outside them. A privileged system container is not isolated either: its root reaches the host through the cgroup tree the container mounts read-write. The rules would split two places that the same test code shares.

### Keep the rules through review alone

The rules are stated for authors and reviewers, with no automated check.

**Rejected**: a review sees the change under review, while an `iptables` call, a capability in a compose file or a `sudo` in a CI step can reach a test from a file outside that change; a check in `make lint` reads the whole tree on every run.

### Run the whole suite in rootless Docker or a disposable virtual machine

Every run uses rootless Docker, or a virtual machine whose network and disk state is thrown away.

**Rejected**: both change where a network change or root takes effect, not whether a test depends on one, which Context rules out inside containers too.

### Let a test obtain root through sudo behind a requirement marker

A test that exercises behaviour a requirement says runs as root calls `sudo -n` itself, and a marker naming the requirement exempts the call.

**Rejected**: whether such a test runs, fails or waits depends on the sudo configuration of the machine, not on who started the run. On a machine where sudo needs no password a run started by an ordinary account acts as root; on one where it does, the test fails instead of reporting that it did not run. Product paths that run sudo would also be exercised against the real machine's sudo.

### Run the whole suite as root

CI and developers run every test as root, so a test that needs root needs no escalation.

**Rejected**: most behaviour under test is an ordinary account's, and a permission denial or an ownership check cannot be observed as root. Root would become the default of every test rather than a privilege confined to the behaviour a requirement describes. Running the ordinary suites a second time as root inside a container, beside their run as an ordinary account, is not this option: it leaves the ordinary account as the default and checks that a test needing no privilege passes under any account, root included, as Decision requires.

### Keep network configuration and packet capture out of every test, and take root only from whoever starts it

Every test, together with the harness helpers and the compose files, Dockerfiles and CI steps that run it, follows rules that forbid network changes and packet capture, never escalates privilege itself, and confines root to behaviour a requirement says runs as root.

**Adopted**; see Decision.

## Decision

Adopt the following rules, for every test of the project together with the harness helpers and the compose files, Dockerfiles and CI steps that run it.

- No test changes network configuration on the machine that runs it or inside a container, such as an `iptables`, `ip6tables`, `nft`, `tc` or `sysctl` change, a change through `ip route`, `ip addr` or `ip link`, or `ss -K`.
- No test captures packets.
- A systemd image that a test boots masks every unit that writes kernel-wide or host state on the host's kernel: the sysctl, binfmt_misc, kernel-module, udev, system-clock and hardware-database units. The units a scenario needs, such as logind, user managers, journald and dbus, stay unmasked.
- A test assumes neither that sudo is available nor which account runs it. An ordinary test needs no privilege and passes under any account, root included; a test whose behaviour can only be observed from an unprivileged account skips with a stated reason when run as root; no test picks its account from how it was started.
- No test, helper or harness code calls `sudo`, `su`, `doas`, `runuser`, `pkexec`, `setpriv`, `gosu`, `su-exec` or `nsenter`. A test that needs root on the machine that runs it runs only when a privileged account starts it from outside, and otherwise skips its whole package before any setup with one line that says how to start it; its steps that must run as an ordinary account drop privileges to an account the run names.
- Root, started from outside or inside a container the test starts, is used only to exercise behaviour that a requirement in the [requirements documentation](../prd/README.md) explicitly says runs as root, and every such use names that requirement. Root inside a container the test starts is not privilege on the machine that runs the test. The test process of a system container, which runs as root and drops to the accounts the system Broker under test serves, counts as behaviour a requirement says runs as root. A requirement says so only when its statement says, not negated, that the behaviour runs as root; a statement that names root only to exclude it, such as "non-root" or "without root", does not.
- The unit and testenv suites also run as root inside a container, beside their run as an ordinary account, to show that a test needing no privilege does not depend on the account that runs it. That root exercises no product behaviour and is the one root use that names no requirement; it is confined to one make target, holds no added capability and no network, and mounts the source read-only.
- Product behaviour that itself runs sudo is exercised inside a container the test starts, whose image installs sudo and its sudoers entries; a scenario in which an administrator ran a command through sudo starts the command as root in that container with the environment sudo would set.
- Creating docker containers, and the networks docker creates for them from compose definitions, is allowed.
- A scenario that relied on a network change is rebuilt with test tools, product injection points and mocks; a product injection point exists only in a test build and is absent from a release build.

The rules are enforced by checks in `make lint`, in which a call of a sudo-family program has no exemption, and by the root guard that `make test` runs, which fails a run as root in a system container that performs no behaviour a requirement says runs as root.

## Consequences

An end-to-end scenario that needs a fault, recorded bytes or a given address view takes it from a test tool, a product injection point or a mock. Whoever starts a run decides its privilege: a run by an ordinary account skips the root suites and says how to start them, and a run started as root executes them. A systemd image that a test boots masks the units that write kernel-wide or host state, and `TestSystemdImageHostStateUnitsMasked` and `TestSystemdImageHostStateUnitsInactive` in `test/e2e/system` check the image and its boot.

**Costs accepted:**

- The container end-to-end tests do not cover the product's own dialing path; that path is covered by the local-host end-to-end tests and the unit tests.
- The macOS system Broker tests keep root behind a requirement, because real launchd needs root and no container holds it; they run only where CI or a person starts them as root.
- The macOS system Broker tests create and remove, as root, the local accounts and groups their requirement scenarios need, because macOS has no image to provide them; they do so only behind their refusal to run outside CI and remove them in their own cleanup.
- A suite that needs root reports success with a skip line, not a failure, when an ordinary account starts it, so a CI job that loses its root start passes without running the suite.
- Product paths that run sudo are covered only inside containers, through the image's sudo, not against a developer's or CI runner's sudo.
- A test that observes a permission denial does not run when the suite runs as root.
- A root test cannot be added before a requirement says the behaviour it exercises runs as root.
- The unit and testenv suites run twice in CI, once as root, and the root run adds nothing to the coverage figures.
- A file that uses root under a directory exemption names the requirement it exercises, and a requirement whose behaviour runs as root says so in the words "run as root", "runs as root" or "running as root".
- A systemd image must mask each host-affecting unit a later base image adds, or the image writes host state again.

## Invalidation Conditions

A requirement scenario that no test tool, product injection point or mock can reproduce.
