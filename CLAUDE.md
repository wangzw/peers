# peers

A cross-host communication system for agents. A host runs a Broker either as a system service that serves every account or as a user service that serves one account. Claude Code sessions join their Broker through MCP tools, and once two Brokers are paired, agents on different hosts can discover each other and exchange messages.

## Language

- **Documents under `docs/` are written in English.** This covers the requirements, design documents, architecture decision records, glossary, references and roadmap.
- **The website under `docs/site/` is bilingual.** Every page exists in English under `docs/site/content/en/` and in Chinese under `docs/site/content/zh/`, and the rule above for documents under `docs/` does not apply to it. The two versions of a page say the same thing: the English page is written first and the Chinese page is its translation, with the same headings, code blocks and links. A change to one version changes the other in the same commit. Its configuration and layouts are written in English.
- **Everything else is written in English.** This covers source code, identifiers, comments, log and error messages, MCP tool names and descriptions, tests, commit messages, `README.md`, this file, skills under `.claude/`, and configuration files.
- When English text names a concept registered in `docs/glossary.md`, use that entry's English counterpart rather than a fresh translation.

## Documentation

- design: docs/design
- requirements: docs/prd
- adr: docs/adr
- glossary: docs/glossary.md
- references: docs/references.md
- language: en

`docs/roadmap.md` records priorities and milestones and belongs to none of the documentation trees above. ADRs are part of the design: a design change that adopts, replaces or reverses a significant decision adds or revises the record under `docs/adr` in the same change.

## Tests

- **Tests change no network configuration and capture no packets.** No test, harness helper, compose file, Dockerfile or CI step changes network configuration on the test machine or inside a container: no `iptables`, `ip6tables`, `nft`, `tc`, `sysctl`, `ip route`, `ip addr`, `ip link` or `ss -K`, and no `NET_ADMIN`, `NET_RAW`, `sysctls` or routed gateway in a compose file. No test captures packets (`tcpdump`, `pcap`, `AF_PACKET`). Creating containers, and the networks Docker creates for them from a compose definition, is allowed. Every non-privileged e2e service drops `NET_RAW` with `cap_drop`.
- **Root or `sudo` only for behavior a requirement says runs as root.** A test uses root only to exercise behavior a requirement in `docs/prd` explicitly says runs as root, and names that requirement. Accounts, certificates and files a scenario needs come from the image, the compose definition or a step run as an ordinary account.
- **A scenario that needs a network fault is built with test tools.** Use the dial proxy, the forwarder or the test gateway of `test/e2e/node`, a product injection point enabled only by the `peers_testenv` build tag and documented in the owning design document, or a mock. `docs/adr/adr-tests-change-no-host-state.md` records the decision.
- **`make lint` enforces this.** `scripts/check-test-privilege` scans test code, harness code, test compose files, Dockerfiles and CI workflows. A network change or a capture has no exemption. Root or `sudo` is exempt only with `//rootreq:allow REQ-<id> <reason>` (`# rootreq:allow` outside Go) on the line or the workflow step, `rootreq:file REQ-<id> <reason>` in a file's first comment block, or a `.rootreq` file for a directory whose whole suite runs as root. The requirement must exist under `docs/prd/features` and its statement must contain the word root, the reason must not be empty, and a marker that exempts nothing fails. `go run ./scripts/check-test-privilege -report` lists every finding without failing.

## Checks

`make check` runs every gate in order: `lint`, `e2e-shards-check`, `proto-lint`, `gen-check`, `test`, `e2e`, `cover-check` and `docs-check`. Each is also a target of its own. Run the gates that cover what a change touches before committing it, and leave them passing with no warning ignored. `make check` collects coverage into `.cover` in the repository root ($(CURDIR)/.cover) unless the caller sets `COVER_DIR` to an absolute directory, so it needs `setfacl` from the `acl` package. An empty or relative `COVER_DIR` makes `make check` fail before any gate runs. `test` and `e2e` run alone collect coverage only when `COVER_DIR` names an absolute directory.

`make lint` also runs `scripts/check-test-privilege`, which `## Tests` describes. It also runs `scripts/check-deps`, which fails when a package under `internal/` or `cmd/`, or a root package, imports a package of this project along no arrow of the module dependency graph in `docs/design/architecture.md`, test files included; a root package may import no package under `internal/`, `internal/testkit` included.

`cover-check` enforces the coverage thresholds over the data `make test` writes as `unit` and `testenv` and `make e2e` writes as `e2e`: total statement coverage of at least `COVER_TOTAL` (90) and at least `COVER_PACKAGE` (80) for every package. Inside `make check` both floors are read only from the command line, so an exported value cannot loosen the gate; a standalone `make cover-check` honours them from the environment too. The denominator is every package under `internal/` and `cmd/peers` and every root package, excluding generated code (files with the `// Code generated ... DO NOT EDIT.` header), `internal/testkit`, `test/`, `scripts/` and `third_party/`. A root package is a package of the module in a directory at the repository root other than `cmd`, `internal`, `scripts`, `test` and `third_party`, such as `relayaddr` and `relayproto`, with its subdirectories. Programs outside this module import root packages, and a root package imports no package under `internal/`, so that its exported API names nothing those programs cannot import and a change under `internal/` never changes what it offers. `make cover-report` prints the same table without enforcing the floors, and `COVER_FORMAT=markdown` prints the Markdown table CI appends to the step summary.

The reference pages under `docs/site/content/{en,zh}/docs/reference/` are checked against the code by tests that `make test` runs: `cmd/peers` compares `cli.md` with the command tree, `internal/mcpserver` compares `mcp-tools.md` with the registered tools and their parameters, `internal/adapter` compares `project-config.md` with the project configuration keys, `internal/config` compares `configuration.md` with the configuration keys and their defaults, and `internal/relay` compares `relay-configuration.md` with the relay's configuration keys and their defaults. A change that adds, removes or renames a command, flag, tool, parameter or key, or changes a parameter's required mark or a key's default, updates the English and the Chinese page in the same commit. The tests read a fixed structure: a command is a `## peers <path>` heading (siblings may share one, as in `## peers service start, stop and restart`), a flag is a list item that begins with its code span, and the identifiers of the other pages are in the first table of the page. Prose, types and descriptions are not compared. `docs/adr/adr-reference-pages-checked-by-tests.md` records the decision.

`make site-check` builds and checks every version of the website under `docs/site/`: each `vX.Y.Z` tag from the oldest release `docs/site/versions.yaml` names on, built from its own content (or from the commit that file names for it) with the working tree's other site files, and the working tree itself as `/dev/`. It checks the en and zh parity of the working tree's content. It also fails when a page under `docs/site/content/` writes a bare release number that equals a `vX.Y.Z` tag: a page that needs the release its install commands fetch uses the `release` shortcode, which renders the build's `params.release`, and a release named as history keeps its `v` prefix. It builds each version strictly, checks each version's Markdown renditions and metadata, assembles `docs/site/public` as the site is deployed and checks the internal links of the assembled tree. The version checkouts go to the git-ignored `.site-build/` and keep their full history, so the repository needs its full history and tags. `SITE_AS_RELEASE=vX.Y.Z` also builds the working tree as release vX.Y.Z, the latest, which must be higher than every other version; when that tag exists, the working tree's build replaces the tag's. The Site workflow runs it on pull requests that touch the website, and on main with `SITE_RELEASES` naming the list of published GitHub releases, which then replaces the tags, before it deploys the assembled tree. It is not part of `make check`; run it when a change touches the website or a script it runs.

`make release-check VERSION=vX.Y.Z` checks that the commit at HEAD can be tagged as release `VERSION`: the version has that form and is higher than every `vX.Y.Z` tag, the commit is on `origin/main` and the working tree is clean, `CHANGELOG.md` has a dated section for the version that `scripts/release-notes` extracts, the Makefile's `RELEASE_NOTES_VERSION` names it, the reference-page tests pass, and `make site-check SITE_AS_RELEASE=$(VERSION)` passes. It reads `origin/main` as it is and does not fetch. It is not part of `make check`; the Releases section says when to run it, and the Release workflow runs it again before publishing.

`make third-party-check` compares every vendored library under `third_party/` with the upstream module version `third_party/UPSTREAM` records, and `make vulncheck` scans the module graph for known vulnerabilities on both supported platforms. Both reach the network, so neither is part of `make check`; run them when a change touches the vendored source or the module graph.

## Releases

A release is an annotated tag `vX.Y.Z` on a commit of main. It is made in this order:

1. Prepare one change on main that adds a dated `## [X.Y.Z] - YYYY-MM-DD` section to `CHANGELOG.md`, sets `RELEASE_NOTES_VERSION` in the `Makefile` to `vX.Y.Z`, and brings `docs/site/content/` in line with that section: review every page, in English and Chinese, that the section's entries affect, because the website publishes this content as the release's documentation.
2. Merge that change into main and push it.
3. Fetch `origin`, check out the commit to tag with a clean working tree, and run `make release-check VERSION=vX.Y.Z`. It needs Hugo at `HUGO_VERSION`, lychee, and the full history with every tag.
4. Create the annotated tag `vX.Y.Z` on that commit and push the tag.
5. The Release workflow runs `make release-check` again and only then publishes the release with goreleaser. A failure stops it before anything is published, and the website keeps the previous release as its default.
6. After the Release workflow succeeds, the Site workflow deploys the website with the new release as its default.

A prerelease tag `vX.Y.Z-<suffix>` skips `make release-check`, is published as a prerelease and never appears on the website.

## Signals

Sending a signal to a real process must go through `procsig.SendSignal`, and asking whether a pid names a live process must go through `procsig.Alive`, both in `internal/procsig/signal.go`. They refuse pids at or below 1, which would otherwise reach init, the caller's process group or every process the account may signal. `make lint` checks every Go file outside `third_party/`, test files included, and fails on a direct `syscall.Kill` or `unix.Kill` call outside that file. A direct call that is genuinely intended is exempt only with `//procsig:allow <reason>` on the same line or the line above, and the reason must not be empty. This covers signaling the caller's own process, signaling a process group on purpose with a negative pid, and a signal-0 probe that must distinguish EPERM from success rather than only check liveness.

## Dials

Product code dials TCP only through `netdial.DialContext` in `internal/netdial`; a gRPC client it builds passes a `grpc.WithContextDialer`. A root package cannot import `internal/netdial`, so it dials no TCP connection and takes the connections it needs from its caller. `make lint` runs `scripts/checkdials` over the Go files under `internal/` and `cmd/peers` and of the root packages (`## Checks`), outside `internal/netdial`, `internal/testkit` and test files, and fails on a raw TCP dial: `net.Dial`, `net.DialTimeout` and `net.DialTCP`; `Dial` and `DialContext` on a `net.Dialer` value; `tls.Dial` and `tls.DialWithDialer`; and `Dial` and `DialContext` on a `tls.Dialer` value. A dial function used as a value, such as `var dial = net.Dial`, is flagged too. A `grpc.NewClient`, `grpc.Dial` or `grpc.DialContext` is flagged unless it passes `grpc.WithContextDialer` or names a target beginning with `unix:`. A call whose network argument is the literal `"unix"` is exempt, because it reaches a local socket. Any other direct dial that is genuinely intended is exempt only with `//netdial:allow <reason>` on the same line or on its own line above the call, and the reason must not be empty; a marker at the end of a line exempts only that line. The check also covers HTTP clients in product code: it fails on an `http.Transport` whose `DialContext` does not come from `netdial`, on an `http.Transport` composite literal that leaves `DialContext` unset, and on any use of `http.DefaultTransport`, `http.DefaultClient` and the package-level `http.Get`, `http.Post`, `http.Head` and `http.PostForm`, with the same `//netdial:allow <reason>` marker as the only exemption. The HTTP clients of updates and the release check stay outside it: these HTTP rules do not scan `internal/update`, which holds the client of both, and the `cmd/peers` code that builds the update command's client is scanned and carries a `//netdial:allow` marker naming that reason.

## Commit Convention

Supplements the `commit-convention` skill.

### Scopes

- a module name, such as `broker`, `link` or `relayaddr`: the module's Go package, under `internal/` or, for a root package, at the repository root, and its design document `docs/design/modules/design-<module>.md`. The module table in `docs/design/README.md` defines which modules exist.
- `cmd`: `cmd/peers`, the entry point and the command wiring that belongs to no module
- `e2e`: `test/e2e/`, the end-to-end tests and their container topologies
- `realsession`: `test/realsession/`, the probes that run real Claude Code sessions, and their workflow `.github/workflows/real-session.yml`
- `site`: `docs/site/`, the project website, and its workflow `.github/workflows/site.yml`
- `deps`: vendored source under `third_party/` and dependency versions
- `architecture`: `docs/design/architecture.md`
- `adr`: `docs/adr/`
- `prd`: `docs/prd/`
- `glossary`: `docs/glossary.md`
- `references`: `docs/references.md`
- `roadmap`: `docs/roadmap.md`
- `design`: cross-cutting changes
- `repo`: repository-level configuration, such as `CLAUDE.md`, `.claude/`, `.github/`, `Makefile`, `scripts/`, `.golangci.yml`, the `buf` configuration and `.gitignore`

Shared test support under `internal/testkit/` takes the scope of the module it simulates; `internal/testkit/refpage`, which reads the website's reference pages, takes `site`.

### Rules

- A change is breaking when it removes, renames or changes the meaning of an MCP tool name or parameter, a configuration key, the one-time pairing key format, a link frame, the local interface version, a requirement id, or a glossary term used by an interface.
