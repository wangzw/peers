# Build gates for peers.
#
# Every parallel-capable target takes its job count from JOBS, which the caller
# sets explicitly (default 4). The unit and testenv rounds of test read
# TEST_JOBS and the e2e run reads E2E_JOBS, both defaulting to JOBS. Nothing
# here probes the host's CPU count. E2E_SHARD_JOBS has no default: unset, check
# runs the e2e suite as one job; a positive integer runs every shard of
# scripts/e2e-shards/e2e-shards.txt as its own e2e run, that many at once.

JOBS ?= 4
TEST_JOBS ?= $(JOBS)
E2E_JOBS ?= $(JOBS)

# Packages the unit and peers_testenv rounds of test run. The default is every
# package. Each unit-test job passes one part of the platform's table in
# scripts/test-split/test-split.txt, which the check in make lint keeps
# covering every package exactly once on each platform. One Linux partition
# serves both the plain and the root jobs. The peers_testenv round discovers
# its hook packages among these, so a hook package runs in the one job that
# owns it.
TEST_PKGS ?= ./...

# Whether the darwin kqueue round of test runs. The third_party/fsnotify tests
# are not packages of this module, so the part table cannot select them: one
# macOS part runs the round and the others pass TEST_KQUEUE=0. Linux prints
# the GOOS skip line when it is 1.
TEST_KQUEUE ?= 1

# A scope file names the tests one segment's gate runs (scripts/test-scope).
# make check-scope SCOPE=<absolute file> runs the static gates and only the
# unit, testenv and e2e tests the scope selects, collecting no coverage; make
# test-scope and make e2e-scope run just their own rounds. SCOPE is empty by
# default, so a scope target without one refuses before any work.
SCOPE ?=

# Statement coverage for the two test rounds, off by default. When COVER_DIR
# names an absolute directory, each round moves the previous round aside into a
# fresh <round>.old.XXXXXX directory under COVER_DIR and has the instrumented
# test binaries write Go's covdata files there, which cover-report merges. An
# empty value runs exactly the plain commands, so a developer's make test
# neither pays for instrumentation nor needs a coverage directory.
#
# make check collects into CHECK_COVER_DIR: $(CURDIR)/.cover unless the caller
# set COVER_DIR at all. $(origin ...) is read here, before the default below
# assigns COVER_DIR, so an explicit COVER_DIR= passes through as empty and
# makes check fail at its guard instead of running without data.
CHECK_COVER_DIR := $(if $(filter undefined,$(origin COVER_DIR)),$(CURDIR)/.cover,$(COVER_DIR))
COVER_DIR ?=

# The reusable packages are the packages under pkg/. COVER_PKGS is the
# -coverpkg of the unit round and COVER_TESTENV_PKGS that of the testenv round;
# both name internal/..., cmd/... and pkg/..., so each package's code is
# instrumented in the round where it compiles, and a file built only under
# peers_testenv, such as the local client's selection and runtime root, is
# instrumented in the testenv round alone.
COVER_COMMA := ,
COVER_PKGS = $(if $(COVER_DIR),github.com/wangzw/peers/internal/...$(COVER_COMMA)github.com/wangzw/peers/cmd/...$(COVER_COMMA)github.com/wangzw/peers/pkg/...)
COVER_TESTENV_PKGS = $(if $(COVER_DIR),github.com/wangzw/peers/internal/...$(COVER_COMMA)github.com/wangzw/peers/cmd/...$(COVER_COMMA)github.com/wangzw/peers/pkg/...)

# Settings for cover-report and cover-check. COVER_INPUTS names the producer
# directories under COVER_DIR to merge; COVER_TOTAL and COVER_PACKAGE are the
# floors cover-check enforces, and COVER_FORMAT selects the plain table (text)
# or the Markdown table CI appends to the step summary. COVER_FORMAT and
# COVER_DIR are free: a caller may still choose them however it likes.
COVER_INPUTS ?= unit testenv e2e
COVER_TOTAL ?= 90
COVER_PACKAGE ?= 80
COVER_FORMAT ?= text

# The gate's own floors and input set. make check passes these to cover-check
# explicitly, and each honours only a command-line value: an exported
# COVER_TOTAL=0 or COVER_INPUTS= in the environment cannot loosen the gate.
CHECK_COVER_TOTAL := $(if $(filter command line,$(origin COVER_TOTAL)),$(COVER_TOTAL),90)
CHECK_COVER_PACKAGE := $(if $(filter command line,$(origin COVER_PACKAGE)),$(COVER_PACKAGE),80)
CHECK_COVER_INPUTS := $(if $(filter command line,$(origin COVER_INPUTS)),$(COVER_INPUTS),unit testenv e2e)

# Guard and prepare one coverage round: refuse a relative directory, then move
# the round's previous directory aside into a fresh <round>.old.XXXXXX directory
# under COVER_DIR and make the round with mkdir, so no stale data survives and a
# round that reappeared in between fails loudly. Nothing removes the moved-aside
# directories; the owner of COVER_DIR does. The shell body is a separate
# variable so the $(if) below never parses the ')' in its case patterns; both
# expand to nothing when coverage is off.
COVER_ROUND_PREP_ON = case "$(COVER_DIR)" in /*) ;; *) echo "test: COVER_DIR must name an absolute path (got '$(COVER_DIR)')" >&2; exit 2 ;; esac; mkdir -p "$(COVER_DIR)"; if [ -e "$(COVER_DIR)/$(1)" ]; then old="$$(mktemp -d "$(COVER_DIR)/$(1).old.XXXXXX")" || exit 1; mv "$(COVER_DIR)/$(1)" "$$old" || exit 1; fi; mkdir "$(COVER_DIR)/$(1)" || exit 1;
COVER_ROUND_PREP = $(if $(COVER_DIR),$(COVER_ROUND_PREP_ON))

# Instrumentation flags for a test round, and the trailing -args that sends the
# round's covdata directory to the test binary. -args passes everything after
# it to the binary, so it must stay last on the go test command line.
COVER_GO_FLAGS = $(if $(COVER_DIR), -cover -covermode=atomic -coverpkg=$(COVER_PKGS))
COVER_GO_FLAGS_TESTENV = $(if $(COVER_DIR), -cover -covermode=atomic -coverpkg=$(COVER_TESTENV_PKGS))
COVER_GO_ARGS = $(if $(COVER_DIR), -args -test.gocoverdir=$(COVER_DIR)/$(1))

# coverreport's -i value: every COVER_INPUTS name, which may be a relative
# subpath such as coverage-test-part-1/unit, prefixed with COVER_DIR/ and the
# results joined by commas. Recursive, so a command-line override of
# COVER_INPUTS is honoured; the cover-report and cover-check guards reject an
# empty COVER_DIR before the value is used.
COVER_EMPTY :=
COVER_SPACE := $(COVER_EMPTY) $(COVER_EMPTY)
COVER_INPUT_DIRS = $(subst $(COVER_SPACE),$(COVER_COMMA),$(strip $(foreach name,$(COVER_INPUTS),$(COVER_DIR)/$(name))))

# Optional directory for golangci-lint's cache. The global run lock is disabled
# in .golangci.yml (allow-parallel-runners), so concurrent gates share the
# default cache safely and need no separate directory here. A caller may still
# point this at a private cache to keep one experiment out of the others; the
# linter then also gets a private TMPDIR under this directory. When empty, the
# linter's own defaults are used.
GOLANGCI_LINT_CACHE ?=

# golangci-lint with the caller's private cache and TMPDIR.
GOLANGCI_LINT = $(if $(GOLANGCI_LINT_CACHE),env GOLANGCI_LINT_CACHE="$(GOLANGCI_LINT_CACHE)" TMPDIR="$(GOLANGCI_LINT_CACHE)/tmp" )golangci-lint

GIT ?= git

# Total timeout of the end-to-end test binary, passed to go test -timeout.
E2E_TIMEOUT ?= 70m

# The end-to-end tier a run takes. full runs every test; gate adds -skip with
# the names listed in scripts/e2e-shards/e2e-full-tier.txt. make e2e and CI run
# the full tier by default. make check runs the gate tier unless the caller set
# E2E_TIER on the command line or in the environment; $(origin ...) is read here,
# before the default below assigns E2E_TIER, so an explicit value reaches both
# the guard and the e2e recipe it forwards.
CHECK_E2E_TIER := $(if $(filter command line environment,$(origin E2E_TIER)),$(E2E_TIER),gate)
E2E_TIER ?= full

# The e2e tier a scoped run takes. It is never the full tier unless the caller
# set E2E_TIER on the command line or in the environment; otherwise it takes the
# gate tier, as make check does, so a whole-package scope entry skips the
# full-tier tests.
SCOPE_E2E_TIER := $(if $(filter command line environment,$(origin E2E_TIER)),$(E2E_TIER),gate)

# Packages the e2e target runs and an optional -run regex selecting top-level
# tests. The defaults run every e2e package and every test. ci.yml sets both to
# run one shard; scripts/e2e-shards prints the values for that shard.
E2E_PKGS ?= ./test/e2e/...
E2E_RUN ?=

# A shard name from scripts/e2e-shards/e2e-shards.txt. When set, the e2e target
# asks scripts/e2e-shards for that shard's packages and -run regex at run time,
# so it cannot be combined with E2E_RUN or with a caller-set E2E_PKGS.
E2E_SHARD ?=

# Number of end-to-end shards to run at once. Empty, the default, runs the e2e
# suite as one job exactly as before; a positive integer runs every shard of
# scripts/e2e-shards/e2e-shards.txt as its own make e2e through e2e-sharded.
# A local run raises it, for example make check E2E_SHARD_JOBS=10.
E2E_SHARD_JOBS ?=

# Gate temporary directories. A target that builds or tests runs its work under
# a fresh directory below GATE_TMP_ROOT, made by scripts/tempdir-run, which
# removes it when the work ends, and exports it as TMPDIR; a caller's TMPDIR is
# not used. An outer gate run keeps its directory, so a nested make reuses it
# instead of nesting another. GATE_TMP_SUFFIX appends a relative subpath below
# every run's directory; CI uses it to keep a deep TMPDIR that exercises the
# socket paths a too-short temporary directory would hide.
GATE_TMP_ROOT ?= $(CURDIR)/.tmp
GATE_TMP_SUFFIX ?=

# The temporary directory the gate's caller used, or /tmp when it had none. A
# test that needs a directory outside any git repository makes it here, as the
# run's TMPDIR lies inside the checkout (CLAUDE.md, "Checks"). It is exported
# only when the gate starts, so a nested make keeps the value it inherited.
GATE_SYSTEM_TMPDIR := $(if $(strip $(TMPDIR)),$(TMPDIR),/tmp)

# A run directory lies inside the checkout's git work tree, so git would find
# the checkout above it and a test that needs a fresh directory outside any
# repository would see one. The ceiling makes the run directory a boundary of
# its own. It is exported for every make invocation, not only a gate run: when
# TMPDIR is unset the value is empty and sets no ceiling, and a TMPDIR the
# caller set outside a gate lies outside the checkout, so git in $(CURDIR) is
# never below it. Recipes that read the checkout run in $(CURDIR), above it, and
# scripts/site-versions/gitenv drops the variable for the site builds.
# GATE_TMP_RUNNING in the caller's environment makes a gate reuse the caller's
# TMPDIR instead of making a run directory, so a stale value left by an
# interrupted run is worth unsetting.
export GIT_CEILING_DIRECTORIES = $(TMPDIR)

# testing.TempDir creates its directory under GOTMPDIR when that is set, so
# GOTMPDIR must name the run's directory as well. GATE_TMP_ENTER builds the
# wrapper's own go run with GOTMPDIR at GATE_TMP_ROOT, and this line gives every
# nested make the run's TMPDIR as GOTMPDIR; without it a test's temporary
# directory would stay at GATE_TMP_ROOT, outside the run directory and outside
# the git ceiling above.
export GOTMPDIR = $(TMPDIR)

# Hugo version for the website. The site workflow reads this line, so the
# version is written once.
HUGO_VERSION := 0.170.1

SITE_DIR ?= docs/site

# Passed through to scripts/site-versions: build the working tree as this
# release, and take the version set from this GitHub releases JSON file.
SITE_AS_RELEASE ?=
SITE_RELEASES ?=

# Version whose released section in CHANGELOG.md the release notes check
# extracts.
RELEASE_NOTES_VERSION ?= v0.16.0

# Whether the Release workflow publishes the TypeScript SDK. It is on, so a
# release tag builds and publishes the TypeScript SDK together with the Python
# SDK; setting it to off makes a release tag build and publish only the Python
# SDK. The release-check job reads it from the tagged commit through the
# release-switches target, so a release's behaviour follows from that commit.
TS_SDK_RELEASE = on

# Print the release switches the Release workflow reads from the tagged commit.
release-switches:
	@printf '%s\n' '$(TS_SDK_RELEASE)'

# Packages that hold a reference-page test, found from the tree so a new
# reference page needs no edit here. A package is included when one of its test
# files defines a function whose name begins with TestReferencePage, whatever
# the file is called. scripts/release-check checks this list against every
# package that defines a TestReferencePage test.
REFERENCE_PAGE_PKGS = $(shell go list -f '{{.ImportPath}} {{.Dir}}' ./... | while read -r pkg dir; do if grep -l '^func TestReferencePage' "$$dir"/*_test.go >/dev/null 2>&1; then echo "$$pkg"; fi; done)

# govulncheck version for the vulncheck target, the latest release when the
# target was added.
GOVULNCHECK_VERSION := v1.10.0

.PHONY: gen gen-check lint e2e-shards-check release-notes-check release-switches archive-check third-party-check vulncheck proto-lint tmpdir-check test test-as-root test-realagent demo sdk-deps sdk-check sdk-vulncheck sdk-version sdk-prebuild test-conformance e2e e2e-sharded e2e-darwin e2e-darwin-system cover-report cover-check docs-check check test-scope e2e-scope check-scope site site-check release-check _gen _gen-check _lint _e2e-shards-check _release-notes-check _archive-check _third-party-check _vulncheck _proto-lint _test _test-as-root _test-realagent _demo _sdk-deps _sdk-check _sdk-vulncheck _sdk-version _sdk-prebuild _sdk-deps-python _sdk-check-python _sdk-vulncheck-python _sdk-deps-typescript _sdk-check-typescript _sdk-vulncheck-typescript _gen-python _test-conformance _e2e _e2e-sharded _cover-report _cover-check _e2e-darwin _e2e-darwin-system _docs-check _site-check _release-check _test-scope _e2e-scope _check-scope _check

# Regenerate the committed generated artifacts: the protobuf code with buf and
# the man pages from the cobra command tree. Generated Go code is committed next
# to its .proto file, and the man pages under man/. This target is expected to
# leave the tree unchanged when the protos and the command tree agree with the
# committed output.
gen:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-gen

_gen:
	+$(MAKE) --no-print-directory _sdk-deps
	buf generate
	bash scripts/gen-man.sh
	go run ./scripts/gen-sdk-unicode -python sdk/python/src/peers/_unicode_tables.py -typescript sdk/typescript/src/unicodeTables.ts
	+$(MAKE) --no-print-directory _gen-python
	buf generate --template buf.gen.sdk.yaml

# Regenerate the artifacts and fail when the working tree does not already
# contain exactly that output. scripts/gen-check.sh owns the comparison: it
# generates into the empty GEN_CHECK_DIR directory scripts/tempdir-run creates
# and diffs the result against the committed code, so uncommitted hand-written
# Go files do not affect it. The script deletes nothing.
gen-check:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-gen-check

_gen-check:
	+$(MAKE) --no-print-directory _sdk-deps
	go run ./scripts/tempdir-run -env GEN_CHECK_DIR -- bash scripts/gen-check.sh

# Format, static analysis, shell script lint, module tidiness and the module
# dependency-direction check.
lint:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-lint

_lint:
	@awk 'BEGIN { inrun = 0; found = 0 } \
		/^[^[:space:]#]/ { inrun = ($$0 ~ /^run:[[:space:]]*(#|$$)/) } \
		inrun && $$1 ~ /^allow-parallel-runners:/ { \
			v = $$0; \
			sub(/^[[:space:]]*allow-parallel-runners:[[:space:]]*/, "", v); \
			sub(/[[:space:]]+#.*$$/, "", v); \
			gsub(/"/, "", v); \
			sub(/[[:space:]]+$$/, "", v); \
			if (tolower(v) == "true") found = 1 \
		} \
		END { \
			if (!found) { \
				print "run.allow-parallel-runners must be true so concurrent make lint runs do not fail" > "/dev/stderr"; \
				exit 1 \
			} \
		}' .golangci.yml
	@if [ -n "$(GOLANGCI_LINT_CACHE)" ]; then mkdir -p "$(GOLANGCI_LINT_CACHE)/tmp"; fi
	@files="$$(find . -type f -name '*.go' \
		-not -path './third_party/*' \
		-not -path './.git/*' \
		-not -path './.claude/*' \
		-not -path './.workflow/*' \
		-not -path './.tmp/*' \
		-not -path './sdk/*')"; \
	if [ -n "$$files" ]; then \
		unformatted="$$(gofmt -l $$files)"; \
		if [ -n "$$unformatted" ]; then \
			printf '%s\n' "lint: gofmt found unformatted Go files:" "$$unformatted" >&2; \
			exit 1; \
		fi; \
	fi
	shellcheck scripts/install.sh scripts/remote-install.sh
	$(GOLANGCI_LINT) run ./...
	$(GOLANGCI_LINT) run --build-tags peers_testenv ./...
	$(GOLANGCI_LINT) run --build-tags realagent ./...
	$(GOLANGCI_LINT) run --build-tags e2e ./...
	$(GOLANGCI_LINT) run --build-tags conformance ./...
	GOOS=darwin $(GOLANGCI_LINT) run ./...
	GOOS=darwin $(GOLANGCI_LINT) run --build-tags e2e,e2e_darwin ./...
	GOOS=darwin $(GOLANGCI_LINT) run --build-tags conformance ./...
	go mod tidy -diff
	go run ./scripts/checksignals
	go run ./scripts/checkdials
	go run ./scripts/check-deps -goos linux
	go run ./scripts/check-deps -goos darwin
	go run ./scripts/check-deps -tags e2e
	go run ./scripts/check-workflows
	go run ./scripts/test-split -check
	go run ./scripts/check-test-privilege
	go run ./scripts/check-recursive-delete
	go run ./scripts/check-tmp-writes
	go run ./scripts/check-test-layout

# Check that the shard table covers every end-to-end package and top-level test
# exactly once, so a new test cannot silently drop out of the gate. It needs no
# container and no network.
e2e-shards-check:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-e2e-shards-check

_e2e-shards-check:
	go run ./scripts/e2e-shards -check

# Check that the release notes extracted from CHANGELOG.md become the body of
# the release goreleaser publishes. The command runs a real release against a
# fake GitHub API; scripts/check-release-notes explains why a snapshot run
# cannot catch this regression.
release-notes-check:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-release-notes-check

_release-notes-check:
	go run ./scripts/check-release-notes -version $(RELEASE_NOTES_VERSION)

# Build a snapshot and check that every archive holds exactly the release
# contents: the binary, install.sh, the archive README, the licenses and the
# third-party license inventory. The test hook string is covered by the
# goreleaser build hook, which fails the run before an archive is written.
archive-check:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-archive-check

_archive-check:
	go run ./scripts/check-archives

# Compare every vendored library below third_party/ with the upstream module
# version third_party/UPSTREAM records, plus exactly the local changes it
# lists. The modules come through the Go module proxy and checksum database,
# so this target needs the network and is not part of make check.
third-party-check:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-third-party-check

_third-party-check:
	go run ./scripts/check-third-party

# Scan the module graph for known vulnerabilities for both platforms the
# project supports. The vulnerability database is remote, so this target is
# not part of make check and runs in CI. govulncheck runs through
# go run, so the target creates no directory. The darwin scan runs the host
# binary through go run -exec, which sets GOOS for the go list govulncheck
# runs; setting it on the build would try to execute a darwin binary here.
vulncheck:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-vulncheck

_vulncheck:
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...
	go run -exec 'env GOOS=darwin' golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...

proto-lint:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-proto-lint

_proto-lint:
	buf lint

# Refuse a gate whose effective temporary directory lies inside the repository
# but outside the gate temporary root the gate owns: a run that writes its build
# and test scratch anywhere else under the checkout leaves files the next one
# trips over, and such a run made #473's gate repeat four times.
# scripts/check-tmpdir resolves TMPDIR the way os.TempDir does and accepts it at
# or below GATE_TMP_ROOT, which is where the gate wrapper puts it. The caller's
# environment is passed through unchanged, so the refusal names the directory
# that is in force. The recipe creates GATE_TMP_ROOT first and builds the guard
# with GOTMPDIR there, so compiling the guard writes no scratch outside the gate
# root. A TMPDIR that does not exist yet still fails in the guard's own setup
# before it checks; the gate then stops before any work, with go naming the
# directory.
tmpdir-check:
	@mkdir -p '$(GATE_TMP_ROOT)'
	GOTMPDIR='$(GATE_TMP_ROOT)' go run ./scripts/check-tmpdir '$(CURDIR)' '$(GATE_TMP_ROOT)'

# gate-% runs the body of the target it names, _TARGET, under a fresh directory
# below GATE_TMP_ROOT. scripts/tempdir-run creates the directory, exports it as
# TMPDIR and removes it when the body ends, so a killed run leaves it under the
# checkout where it is visible and goes with the worktree. A run already inside
# a gate (GATE_TMP_RUNNING in the environment) keeps that directory, so nested
# makes reuse it. GATE_TMP_ROOT is a dot directory, so Go's ./... patterns and
# the tree scanners skip it. The recipe creates it before the wrapper runs, and
# the wrapper's own go run builds with GOTMPDIR there, so no step of the gate
# writes scratch outside the checkout.
GATE_TMP_ENTER = $(if $(GATE_TMP_RUNNING),,env GATE_TMP_RUNNING=1 PEERS_TEST_SYSTEM_TMPDIR='$(GATE_SYSTEM_TMPDIR)' GOTMPDIR='$(GATE_TMP_ROOT)' go run ./scripts/tempdir-run -root '$(GATE_TMP_ROOT)' -suffix '$(GATE_TMP_SUFFIX)' -env TMPDIR -- )

# FORCE keeps gate-% out of date without listing every gate-NAME in .PHONY,
# which would stop the pattern rule from matching a listed name.
FORCE:

gate-%: FORCE
	+@mkdir -p '$(GATE_TMP_ROOT)'
	+@printf '%s\n' "gate: $* $(if $(GATE_TMP_RUNNING),reuses this run's temporary directory,starts a temporary directory below $(GATE_TMP_ROOT))"
	+$(GATE_TMP_ENTER)$(MAKE) --no-print-directory _$*

# The peers_testenv round discovers what to run instead of naming it. A
# package is included when its .GoFiles or .TestGoFiles differ under the tag
# among the packages TEST_PKGS names, and a test function is included when it
# is declared in a file whose //go:build line requires peers_testenv without
# negating it. A new hook test is therefore executed without an edit here, and
# each job runs the hook packages of its part.
#
# go vet runs concurrently with the race-enabled tests, writing to its own
# temporary file so the two outputs do not interleave; vet's output is printed
# after the tests finish. A failure in either one fails the target. The unit
# round removes its vet log and report binary by name; the testenv round runs
# go test under scripts/tempdir-run, which owns the runtime root and home the
# tests write, and removes its scratch files by name.
test:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-test

_test:
	@if [ -z '$(TEST_PKGS)' ]; then echo "test: TEST_PKGS is empty" >&2; exit 2; fi
	go build ./...
	@$(call COVER_ROUND_PREP,unit)tmp="$$(mktemp -d)"; \
	cleanup() { rm -f "$${tmp:?}/vet.log" "$${tmp:?}/testreport"; rmdir "$$tmp" || true; }; \
	trap cleanup EXIT HUP INT TERM; \
	go vet ./... > "$$tmp/vet.log" 2>&1 & \
	vetpid=$$!; \
	status=0; \
	if ! go build -o "$$tmp/testreport" ./scripts/testreport; then status=1; fi; \
	if [ $$status -eq 0 ]; then \
		bash -o pipefail -c 'go test -race -count=1 -json -p $(TEST_JOBS) -parallel $(TEST_JOBS)$(COVER_GO_FLAGS) $(TEST_PKGS)$(call COVER_GO_ARGS,unit) | '"$$tmp"'/testreport -label test -' || status=$$?; \
	fi; \
	wait "$$vetpid"; vetstatus=$$?; \
	cat "$$tmp/vet.log"; \
	if [ $$vetstatus -ne 0 ]; then echo "test: go vet failed" >&2; status=1; fi; \
	exit $$status
	@$(call COVER_ROUND_PREP,testenv)scratch="$$(mktemp -d)"; \
	cleanup() { status=$$1; rm -f "$${scratch:?}/plain" "$${scratch:?}/tagged" "$${scratch:?}/files" "$${scratch:?}/testenv.json"; rmdir "$$scratch" || true; exit $$status; }; \
	go list -e -f '{{.ImportPath}}|{{join .GoFiles " "}}|{{join .TestGoFiles " "}}' $(TEST_PKGS) > "$$scratch/plain" || cleanup $$?; \
	go list -e -tags peers_testenv -f '{{.ImportPath}}|{{join .GoFiles " "}}|{{join .TestGoFiles " "}}' $(TEST_PKGS) > "$$scratch/tagged" || cleanup $$?; \
	pkgs="$$(diff "$$scratch/plain" "$$scratch/tagged" | sed -n 's/^[<>] \([^|]*\)|.*/\1/p' | sort -u)"; \
	$(GIT) ls-files '*.go' > "$$scratch/files" || cleanup $$?; \
	tests=""; \
	for file in $$(grep -v '^third_party/' "$$scratch/files"); do \
		if awk '/^package / { exit 1 } /^\/\/go:build / { if ($$0 ~ /peers_testenv/ && $$0 !~ /!peers_testenv/) exit 0; exit 1 }' "$$file"; then \
			for name in $$(sed -n 's/^func \(Test[A-Za-z0-9_]*\)(.*/\1/p' "$$file"); do \
				if [ -z "$$tests" ]; then tests="$$name"; else tests="$$tests|$$name"; fi; \
			done; \
		fi; \
	done; \
	if [ -z "$$pkgs" ] || [ -z "$$tests" ]; then \
		echo "test: no peers_testenv hook tests found"; \
		cleanup 0; \
	fi; \
	echo "test: peers_testenv packages:$$pkgs"; \
	echo "test: peers_testenv tests:^($$tests)$$"; \
	go run ./scripts/tempdir-run -env PEERS_TEST_RUNTIME_ROOT -env PEERS_TEST_HOME -- \
		go test -race -count=1 -json -tags peers_testenv -p $(TEST_JOBS) -parallel $(TEST_JOBS)$(COVER_GO_FLAGS_TESTENV) \
			-run "^($$tests)$$" $$pkgs$(call COVER_GO_ARGS,testenv) > "$$scratch/testenv.json"; \
	status=$$?; \
	go run ./scripts/testreport -label test-env "$$scratch/testenv.json" || cleanup $$?; \
	cleanup $$status
	@if [ '$(TEST_KQUEUE)' != 1 ]; then \
		echo "skipping the kqueue backend tests: TEST_KQUEUE is '$(TEST_KQUEUE)'"; \
	elif [ "$$(go env GOOS)" = darwin ]; then \
		go -C $(CURDIR)/third_party/fsnotify test -race -count=1 -p $(TEST_JOBS) -parallel $(TEST_JOBS) -run '^Test(KqueueCloseDoesNotCloseAReusedDescriptor|AddWatchKeepsAnExistingDescriptorWhenReregisterFails|WriteAfterCreateIsReported|KqueueInternalReregisterKeepsUserFlags|KqueueInternalReregisterAfterUserAddKeepsFlags|KqueueUserAddSerializedAgainstInternalRegister|KqueueRemoveDuringCommitDoesNotRecordStaleDescriptor|KqueueUserAddFailsWhenRetriesAreExhausted|KqueueRetryAfterCloseReturnsErrClosed)$$' ./; \
	else \
		echo "skipping the kqueue backend tests: GOOS is not darwin"; \
	fi

# Runs the unit and testenv rounds of make test as root inside a container, to
# show that a test needing no privilege passes whichever account runs it
# (CLAUDE.md, "Tests"). It collects no coverage and needs a working Docker
# daemon, and it is not part of make check. The container holds no added
# capability, drops NET_RAW, has no network and mounts the source, the git
# common directory and the module cache read-only, so it writes nothing on the
# host. The image is golang:1.27.5-bookworm, pinned by digest.
TEST_AS_ROOT_IMAGE ?= golang:1.27.5-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f
TEST_AS_ROOT_GIT_COMMON = $(abspath $(shell $(GIT) rev-parse --git-common-dir))
TEST_AS_ROOT_MODCACHE = $(shell go env GOMODCACHE)

test-as-root:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-test-as-root

_test-as-root:
	@if [ -n "$(COVER_DIR)" ]; then echo "test-as-root: collects no coverage; unset COVER_DIR (got '$(COVER_DIR)')" >&2; exit 2; fi
	go mod download
	docker run --rm --init --user root --cap-drop NET_RAW --network none \
		-e GOPROXY=off -e GOTOOLCHAIN=local -e GOFLAGS=-mod=readonly \
		-e GOMODCACHE=$(TEST_AS_ROOT_MODCACHE) \
		-e GATE_TMP_ROOT=/tmp/peers-gate-tmp \
		-e GIT_CONFIG_COUNT=2 \
		-e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0=$(CURDIR) \
		-e GIT_CONFIG_KEY_1=safe.directory -e GIT_CONFIG_VALUE_1=$(TEST_AS_ROOT_GIT_COMMON) \
		-v $(CURDIR):$(CURDIR):ro \
		-v $(TEST_AS_ROOT_GIT_COMMON):$(TEST_AS_ROOT_GIT_COMMON):ro \
		-v $(TEST_AS_ROOT_MODCACHE):$(TEST_AS_ROOT_MODCACHE):ro \
		$(TEST_AS_ROOT_IMAGE) \
		make -C $(CURDIR) test JOBS=$(JOBS) COVER_DIR= TEST_PKGS='$(TEST_PKGS)'

# The real-agent suite runs real agent programs, Claude Code, Codex and opencode,
# in containers the tests start, against the suite's stub model, so it proves
# only what the programs themselves show. It builds one image per program, so it
# needs a Docker daemon and a network for the first build; its tests run no real
# model and need no credential. It is not part of make check, make test or
# make e2e: those never start an agent program, and CI runs this target on
# pushes to main that change more than documentation, and on manual dispatch.
# The scenario tests carry the realagent build tag; the stub model's own unit
# tests run in make test.
test-realagent:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-test-realagent

_test-realagent:
	go test -tags realagent -timeout 40m -count=1 -v ./test/realagent/

# The SDK languages whose recipes exist, in run order. override keeps a
# command-line value from shortening the list.
override SDK_LANGUAGES = python typescript

# The Python interpreter sdk-deps builds sdk/python/.venv with. It must be
# Python 3.11 or later, the SDK's minimum.
PYTHON ?= python3

# Where the Python SDK's generated local interface code lands. gen-check points
# it at a scratch directory to compare.
PYTHON_GEN_DIR ?= sdk/python/src/peers/_localpb

# Install the development dependencies of each SDK language listed in
# SDK_LANGUAGES from its lock file. With no language listed it prints one line
# and succeeds.
sdk-deps:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-sdk-deps

_sdk-deps:
	@if [ -z '$(strip $(SDK_LANGUAGES))' ]; then echo "sdk-deps: no SDK language is listed in SDK_LANGUAGES"; else for lang in $(SDK_LANGUAGES); do $(MAKE) --no-print-directory _sdk-deps-$$lang || exit $$?; done; fi

# Run the static checks and unit tests of each SDK language listed in
# SDK_LANGUAGES, installing its dependencies first in the same run directory.
# With no language listed it prints one line and succeeds.
sdk-check:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-sdk-check

_sdk-check:
	@if [ -z '$(strip $(SDK_LANGUAGES))' ]; then echo "sdk-check: no SDK language is listed in SDK_LANGUAGES"; else $(MAKE) --no-print-directory _sdk-deps || exit $$?; for lang in $(SDK_LANGUAGES); do $(MAKE) --no-print-directory _sdk-check-$$lang || exit $$?; done; fi

# Scan the dependencies the SDKs' lock files pin for known vulnerabilities. It
# reaches the network, so, like vulncheck, it is not part of make check. With no
# language listed it prints one line and succeeds.
sdk-vulncheck:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-sdk-vulncheck

_sdk-vulncheck:
	@if [ -z '$(strip $(SDK_LANGUAGES))' ]; then echo "sdk-vulncheck: no SDK language is listed in SDK_LANGUAGES"; else for lang in $(SDK_LANGUAGES); do $(MAKE) --no-print-directory _sdk-vulncheck-$$lang || exit $$?; done; fi

# Write the release version into each SDK's version file. Only the Release
# workflow runs it, on a release tag, before it builds the packages.
sdk-version:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-sdk-version

_sdk-version:
	@if [ -z '$(VERSION)' ]; then echo "usage: make sdk-version VERSION=vX.Y.Z" >&2; exit 2; fi
	go run ./scripts/sdk-version -version '$(VERSION)'

# Build the TypeScript SDK's native addon with prebuildify for the host's
# platform and architecture into sdk/typescript/prebuilds/. It is not part of
# make check.
sdk-prebuild:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-sdk-prebuild

_sdk-prebuild:
	+$(MAKE) --no-print-directory _sdk-deps
	@set -e; cd sdk/typescript; \
	nodedir="$${npm_config_nodedir:-$$(node -p "require('node:path').resolve(process.execPath,'../../')")}"; \
	npm_config_nodedir="$$nodedir" npm run build:addon

# Build sdk/python/.venv with $(PYTHON), install every version
# requirements-dev.txt pins by hash, and install the SDK editable. It does
# nothing when the venv matches both files and the interpreter's version, and
# recreates the venv with --clear when either changes (never by removing it).
# A stamp in the venv holds the two file hashes and the interpreter's version.
_sdk-deps-python:
	@set -e; \
	py='$(PYTHON)'; \
	if ! version=$$("$$py" -c 'import platform; print(platform.python_version())' 2>/dev/null); then \
		echo "sdk-deps-python: $(PYTHON) is not a usable Python interpreter" >&2; exit 1; \
	fi; \
	if ! "$$py" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 11) else 1)'; then \
		echo "sdk-deps-python: $(PYTHON) is Python $$version, but Python 3.11 or later is required" >&2; exit 1; \
	fi; \
	req_hash=$$("$$py" -c 'import hashlib; print(hashlib.sha256(open("sdk/python/requirements-dev.txt", "rb").read()).hexdigest())'); \
	proj_hash=$$("$$py" -c 'import hashlib; print(hashlib.sha256(open("sdk/python/pyproject.toml", "rb").read()).hexdigest())'); \
	py_version=$$("$$py" -c 'import sys; print(sys.version)'); \
	want="$$req_hash $$proj_hash $$py_version"; \
	if [ -f sdk/python/.venv/.sdk-stamp ] && [ -x sdk/python/.venv/bin/python ] && [ "$$(cat sdk/python/.venv/.sdk-stamp)" = "$$want" ]; then \
		echo "sdk-deps-python: sdk/python/.venv matches the lock file and interpreter"; \
	else \
		"$$py" -m venv --clear sdk/python/.venv; \
		PIP_DISABLE_PIP_VERSION_CHECK=1 sdk/python/.venv/bin/python -m pip install --quiet --require-hashes -r sdk/python/requirements-dev.txt; \
		PIP_DISABLE_PIP_VERSION_CHECK=1 sdk/python/.venv/bin/python -m pip install --quiet --no-build-isolation --no-deps --editable sdk/python; \
		printf '%s\n' "$$want" > sdk/python/.venv/.sdk-stamp; \
	fi

# Run the Python SDK's static checks and unit tests with the venv's tools,
# then the conformance driver's own checks in the same environment. pytest
# turns every warning into an error and fails under 90% line coverage of the
# package, generated code excluded; the driver's run is a separate pytest run
# that does not count towards that floor. Nothing is written under
# test/conformance: the driver run disables bytecode and the pytest cache, and
# every tool cache and its temporary files live under sdk/python/.
_sdk-check-python:
	@set -e; cd sdk/python; \
	.venv/bin/ruff check src tests; \
	.venv/bin/ruff format --check src tests; \
	.venv/bin/mypy --strict src tests; \
	.venv/bin/mypy --strict --platform darwin --cache-dir .mypy_cache/darwin src tests; \
	.venv/bin/pytest --cov=peers --cov-report=term-missing --cov-fail-under=90; \
	cd "$(CURDIR)"; \
	RUFF_CACHE_DIR=sdk/python/.ruff_cache sdk/python/.venv/bin/ruff check --config sdk/python/pyproject.toml test/conformance/drivers/python; \
	RUFF_CACHE_DIR=sdk/python/.ruff_cache sdk/python/.venv/bin/ruff format --check --config sdk/python/pyproject.toml test/conformance/drivers/python; \
	sdk/python/.venv/bin/mypy --strict --config-file sdk/python/pyproject.toml --cache-dir sdk/python/.mypy_cache test/conformance/drivers/python; \
	sdk/python/.venv/bin/mypy --strict --platform darwin --config-file sdk/python/pyproject.toml --cache-dir sdk/python/.mypy_cache/darwin test/conformance/drivers/python; \
	mkdir -p sdk/python/.pytest_cache; \
	PYTHONDONTWRITEBYTECODE=1 sdk/python/.venv/bin/python -m pytest -c sdk/python/pyproject.toml -p no:cacheprovider --basetemp=sdk/python/.pytest_cache/driver test/conformance/drivers/python/

# Scan the pinned Python dependencies for known vulnerabilities.
_sdk-vulncheck-python: _sdk-deps-python
	@set -e; cd sdk/python; \
	.venv/bin/pip-audit --require-hashes --disable-pip -r requirements-dev.txt

# Install sdk/typescript's development dependencies from package-lock.json with
# npm ci, whose ignore-scripts keeps every dependency's install script from
# running. It does nothing when node_modules matches the lock file, the
# manifest and the running Node.js, which a stamp inside node_modules records.
_sdk-deps-typescript:
	@set -e; cd sdk/typescript; \
	if ! command -v node >/dev/null 2>&1; then \
		echo "sdk-deps-typescript: node is required" >&2; exit 1; \
	fi; \
	want=$$(node -e 'const c = require("node:crypto"), f = require("node:fs"); const h = (p) => c.createHash("sha256").update(f.readFileSync(p)).digest("hex"); process.stdout.write(h("package-lock.json") + " " + h("package.json") + " v" + process.versions.node)'); \
	if [ -f node_modules/.sdk-stamp ] && [ "$$(cat node_modules/.sdk-stamp)" = "$$want" ]; then \
		echo "sdk-deps-typescript: sdk/typescript/node_modules matches the lock file and Node.js $$(node --version)"; \
	else \
		npm ci --ignore-scripts; \
		printf '%s\n' "$$want" > node_modules/.sdk-stamp; \
	fi

# Run the TypeScript SDK's static checks and unit tests, building the native
# addon into build/ from the package root first. It then builds the package and
# runs the conformance TypeScript driver's Docker-free tests against it, as the
# Python checks run the Python driver's tests; that run writes no coverage, its
# Vitest cache lives under sdk/typescript, and its temporary program directories
# go under the run's temporary directory.
_sdk-check-typescript:
	@set -e; cd sdk/typescript; \
	node --version; \
	if [ "$$(node -p 'process.versions.node.split(".")[0]')" -lt 22 ]; then \
		echo "sdk-check-typescript: Node.js 22 or later is required, found $$(node --version)" >&2; exit 1; \
	fi; \
	node_modules/.bin/tsc --noEmit; \
	node_modules/.bin/tsc --noEmit -p tsconfig.test.json; \
	node_modules/.bin/eslint .; \
	nodedir="$${npm_config_nodedir:-$$(node -p "require('node:path').resolve(process.execPath,'../../')")}"; \
	npm_config_nodedir="$$nodedir" node_modules/.bin/node-gyp rebuild --nodedir="$$nodedir"; \
	node_modules/.bin/vitest run --coverage --reporter=verbose; \
	node_modules/.bin/tsc; \
	node_modules/.bin/vitest run --config ../../test/conformance/drivers/typescript/vitest.config.mts --reporter=verbose

# Scan the pinned TypeScript runtime dependencies for known vulnerabilities.
_sdk-vulncheck-typescript: _sdk-deps-typescript
	@set -e; cd sdk/typescript; npm audit --omit=dev

# Generate the Python SDK's local interface code from
# pkg/peers/localpb/local.proto into PYTHON_GEN_DIR with the venv's protoc, and
# rewrite the generated client's import of its messages to a package-relative
# one. The whole directory is generated, __init__.py included.
_gen-python:
	mkdir -p $(PYTHON_GEN_DIR)
	sdk/python/.venv/bin/python -m grpc_tools.protoc \
		-I pkg/peers/localpb \
		-I "$$(sdk/python/.venv/bin/python -c 'import grpc_tools, os; print(os.path.join(os.path.dirname(grpc_tools.__file__), "_proto"))')" \
		--python_out=$(PYTHON_GEN_DIR) \
		--pyi_out=$(PYTHON_GEN_DIR) \
		--grpclib_python_out=$(PYTHON_GEN_DIR) \
		--plugin=protoc-gen-grpclib_python=sdk/python/.venv/bin/protoc-gen-grpclib_python \
		pkg/peers/localpb/local.proto
	sdk/python/.venv/bin/python -c 'import pathlib, sys; p = pathlib.Path(sys.argv[1]); p.write_text(p.read_text().replace("import local_pb2\n", "from . import local_pb2\n", 1))' $(PYTHON_GEN_DIR)/local_grpc.py
	printf '%s\n' '# Generated by make gen from pkg/peers/localpb/local.proto. Do not edit.' '"""Generated messages and the grpclib client of the local interface."""' > $(PYTHON_GEN_DIR)/__init__.py

# Run the cross-language conformance suite. CONFORMANCE_MODE,
# CONFORMANCE_LANGUAGES, CONFORMANCE_PYTHON_WHEEL and
# CONFORMANCE_TYPESCRIPT_TARBALL pass through unchanged
# from the caller's environment or command line. A local container-mode run of
# 2026-12-20 with the session scenarios took 476.5 s with the Go, Python and
# TypeScript drivers, the TypeScript ones on both Node.js lines, leaving 424 s
# of the 15-minute timeout free, more than a third; -count=1 forces a full run,
# and -v writes every scenario to the test log.
test-conformance:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-test-conformance

_test-conformance:
	CONFORMANCE_PYTHON_WHEEL='$(CONFORMANCE_PYTHON_WHEEL)' CONFORMANCE_TYPESCRIPT_TARBALL='$(CONFORMANCE_TYPESCRIPT_TARBALL)' go test -tags conformance -timeout 15m -count=1 -v ./test/conformance/

# The demo records two real Claude Code sessions from scripts/demo/storyboard.yaml
# and renders each language. It needs Docker and is not part of make check. The
# files land in DEMO_OUT; the containers, images and run directory are removed
# unless DEMO_KEEP=1.
DEMO_OUT ?= $(CURDIR)/.tmp/demo
DEMO_LANGS ?= en,zh
DEMO_KEEP ?=
# The narration files the renderer mixes. The committed audio lives in
# scripts/demo/narration; a preview run points this at a directory below .tmp so
# nothing is committed before its approval.
DEMO_NARRATION_DIR ?= $(CURDIR)/scripts/demo/narration
DEMO_NARRATION_OUT ?= $(DEMO_NARRATION_DIR)
DEMO_NARRATION_PROVIDER ?= edge
DEMO_NARRATION_SCENES ?=

demo:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-demo

_demo:
	go run ./scripts/demo/recorder -repo '$(CURDIR)' -out '$(DEMO_OUT)' -langs '$(DEMO_LANGS)' -narration '$(DEMO_NARRATION_DIR)' $(if $(DEMO_KEEP),-keep,)

# demo-narration is the only demo target that uses the network: it synthesises
# each scene's line once with the chosen provider and writes the files the
# renderer mixes. The edge provider needs no key; the azure provider reads
# AZURE_SPEECH_KEY and AZURE_SPEECH_REGION from the environment and never
# writes them anywhere. The container runs as the calling account so the files
# it writes into DEMO_NARRATION_OUT stay that account's, not root's.
DEMO_NARRATOR_IMAGE ?= peers-demo-narrator:7.4.2

demo-narrator-image:
	docker build -t '$(DEMO_NARRATOR_IMAGE)' '$(CURDIR)/scripts/demo/narrator'

demo-narration: demo-narrator-image
	mkdir -p '$(DEMO_NARRATION_OUT)'
	docker run --rm --network bridge \
		--user "$$(id -u):$$(id -g)" -e HOME=/tmp \
		-e AZURE_SPEECH_KEY -e AZURE_SPEECH_REGION \
		-v '$(CURDIR)':/repo:ro \
		-v '$(DEMO_NARRATION_OUT)':/out \
		'$(DEMO_NARRATOR_IMAGE)' \
		--storyboard /repo/scripts/demo/storyboard.yaml \
		--out /out \
		--provider '$(DEMO_NARRATION_PROVIDER)' \
		$(if $(DEMO_NARRATION_SCENES),--scenes '$(DEMO_NARRATION_SCENES)',)

# The e2e run cleans up after itself even when go test is killed or times out.
# The cleanup is TestMain's: a no-test run removes the projects, networks,
# processes, images and runtime roots whose owner process is gone, and leaves a
# live suite's resources alone. Image tags carry the owner marker, so this does
# not remove an image a parallel suite still uses.
#
# A systemd container that did not boot is rebuilt at most once; the rebuild
# appends a line to SYSTEMD_REBUILD_LEDGER (see
# test/e2e/syscontainer/syscontainer.go), which this target prints and then
# empties so a gate without -v still shows how often and why it happened.
SYSTEMD_REBUILD_LEDGER ?= /tmp/ape2e-systemd-rebuilds.log

# With COVER_DIR set to an absolute path, the run collects e2e coverage into
# $(COVER_DIR)/e2e and exports E2E_COVER_DIR for the harness. The directory is
# world-writable and carries a default ACL for the invoking uid, because the
# instrumented processes run in containers and write under UMask=0077; their
# counter files then stay readable without sudo. That needs setfacl from the
# acl package. A standalone make e2e with COVER_DIR= collects no coverage,
# and E2E_COVER_DIR is cleared so a value inherited from the environment cannot
# turn it back on; make check rejects COVER_DIR= at its own guard instead.
# The directory starts at 0700 and is widened to 0777 only after setfacl
# succeeds, and a failed preparation removes the still empty round with rmdir,
# so a failure leaves no world-writable directory behind. A previous round is
# moved aside into a fresh e2e.old.XXXXXX directory under COVER_DIR, never
# deleted. When the round ends, success or failure, the round directory, every
# directory beneath it and every file this user owns there lose group and other
# write before cover-check reads it, and the exit trap does the same if the run
# is interrupted. A counter file written by a container account is owned by
# that account, so this user cannot chmod it and leaves it alone; the group bits
# it shows are the inherited access ACL's mask, not a group permission. The
# report binary comes from go run ./scripts/testreport in the pipeline, so the
# recipe creates no temporary directory.
#
# The first step rejects an E2E_TIER other than full or gate before any work. In
# the gate tier the recipe prints the full-tier list it skips and passes -skip
# with the regex scripts/e2e-shards prints; in the full tier it runs every test.
#
# With E2E_SHARD set, the recipe first asks scripts/e2e-shards for that shard's
# packages and -run regex; a failure there or an empty package list ends the
# run before any coverage directory is prepared or any test starts. The guard
# on the recipe's first line refuses E2E_SHARD together with E2E_RUN or with an
# E2E_PKGS the caller set.
e2e:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-e2e

_e2e:
	@if [ -n '$(E2E_SHARD)' ] && [ -n '$(E2E_RUN)' ]; then echo "e2e: E2E_SHARD='$(E2E_SHARD)' and E2E_RUN='$(E2E_RUN)' cannot be combined" >&2; exit 2; fi; \
	if [ -n '$(E2E_SHARD)' ] && [ '$(origin E2E_PKGS)' != file ]; then echo "e2e: E2E_SHARD='$(E2E_SHARD)' and E2E_PKGS='$(E2E_PKGS)' cannot be combined" >&2; exit 2; fi
	@status=0; \
	tier='$(E2E_TIER)'; \
	case "$$tier" in full|gate) ;; *) echo "e2e: E2E_TIER must be full or gate, not '$$tier'" >&2; exit 2 ;; esac; \
	coverdir='$(COVER_DIR)'; \
	cleanup() { case "$$coverdir" in /*) if [ -d "$$coverdir/e2e" ]; then find "$$coverdir/e2e" \( -type d -o -user "$$(id -u)" \) -exec chmod go-w {} + 2>/dev/null || true; fi ;; esac; }; \
	trap cleanup EXIT HUP INT TERM; \
	if [ -n '$(E2E_SHARD)' ]; then \
		shardpkgs="$$(go run ./scripts/e2e-shards -shard '$(E2E_SHARD)' -print packages)" || exit $$?; \
		if [ -z "$$shardpkgs" ]; then echo "e2e: shard '$(E2E_SHARD)' selected no packages" >&2; exit 1; fi; \
		shardrun="$$(go run ./scripts/e2e-shards -shard '$(E2E_SHARD)' -print run)" || exit $$?; \
	fi; \
	if [ -n '$(COVER_DIR)' ]; then \
		case '$(COVER_DIR)' in /*) ;; *) echo "e2e: COVER_DIR must name an absolute path (got '$(COVER_DIR)')" >&2; exit 2 ;; esac; \
		if ! command -v setfacl >/dev/null 2>&1; then \
			echo "e2e: COVER_DIR is set but setfacl is missing; install the acl package (for example sudo apt-get install -y acl). make check collects coverage and needs setfacl; to run the e2e suite alone without coverage, run make e2e with COVER_DIR unset." >&2; \
			exit 1; \
		fi; \
		mkdir -p '$(COVER_DIR)'; \
		if [ -e '$(COVER_DIR)/e2e' ]; then old="$$(mktemp -d '$(COVER_DIR)/e2e.old.XXXXXX')" || exit 1; mv '$(COVER_DIR)/e2e' "$$old" || exit 1; fi; \
		mkdir '$(COVER_DIR)/e2e' && chmod 0700 '$(COVER_DIR)/e2e' && setfacl -d -m u:$$(id -u):rwX '$(COVER_DIR)/e2e' && chmod 0777 '$(COVER_DIR)/e2e' \
			|| { rmdir '$(COVER_DIR)/e2e' 2>/dev/null || true; echo "e2e: preparing '$(COVER_DIR)/e2e' failed" >&2; exit 1; }; \
		export E2E_COVER_DIR='$(COVER_DIR)/e2e'; \
	else \
		unset E2E_COVER_DIR; \
	fi; \
	skiparg=""; \
	if [ "$$tier" = gate ]; then \
		skipregex="$$(go run ./scripts/e2e-shards -print skip)" || { echo "e2e: computing the gate tier's -skip regex failed" >&2; exit 1; }; \
		echo "e2e: gate tier: skipping the tests listed in scripts/e2e-shards/e2e-full-tier.txt"; \
		if [ -n "$$skipregex" ]; then skiparg="-skip '$$skipregex'"; fi; \
	fi; \
	runarg=""; \
	if [ -n '$(E2E_RUN)' ]; then runarg="-run '$(E2E_RUN)'"; fi; \
	if [ -n '$(E2E_SHARD)' ] && [ -n "$$shardrun" ]; then runarg="-run '$$shardrun'"; fi; \
	bash -o pipefail -c 'go test -tags e2e -count=1 -timeout $(E2E_TIMEOUT) -json -p $(E2E_JOBS) -parallel $(E2E_JOBS) '"$$runarg"' '"$$skiparg"' $(if $(E2E_SHARD),'"$$shardpkgs"',$(E2E_PKGS)) | go run ./scripts/testreport -label e2e -progress -' || status=$$?; \
	if [ -s $(SYSTEMD_REBUILD_LEDGER) ]; then \
		echo "e2e: systemd container rebuilds:"; \
		cat $(SYSTEMD_REBUILD_LEDGER); \
		: > $(SYSTEMD_REBUILD_LEDGER); \
	fi; \
	go test -tags e2e -count=1 -run '^$$' ./test/e2e/ >/dev/null 2>&1 || true; \
	if [ -n '$(COVER_DIR)' ] && [ -d '$(COVER_DIR)/e2e' ]; then \
		find '$(COVER_DIR)/e2e' \( -type d -o -user "$$(id -u)" \) -exec chmod go-w {} + || { echo "e2e: removing write access from group and other on '$(COVER_DIR)/e2e' failed" >&2; if [ $$status -eq 0 ]; then status=1; fi; }; \
	fi; \
	exit $$status

# Run every shard of scripts/e2e-shards/e2e-shards.txt as its own make e2e,
# E2E_SHARD_JOBS at a time. Each shard gets SYSTEMD_REBUILD_LEDGER=/dev/null so
# concurrent shards never append to one ledger. With COVER_DIR set, each shard
# writes into its own $(COVER_DIR)/e2e/<name>, which cover-check merges because
# coverreport recurses into the input directory. The guard rejects a caller-set
# E2E_RUN, E2E_PKGS or E2E_SHARD, which would select tests the shard table
# already selects, and an E2E_SHARD_JOBS that is not a positive integer. The
# coverage preparation line carries no $(MAKE), so make -n prints it without
# running it; the run line carries $(MAKE), so make -n still reaches the shard
# children as dry runs. make stops at a failing recipe line, so the run line
# records its exit status in a file named after the make process under TMPDIR,
# and the line after it, without $(MAKE), prints the ledger, removes the file
# and exits with the recorded status. make -n only prints that line and skips
# the record, so a dry run neither empties a ledger a gate on the host is
# writing nor leaves a file behind.
e2e-sharded:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-e2e-sharded

_e2e-sharded:
	@if [ -n '$(E2E_RUN)' ]; then echo "e2e-sharded: E2E_RUN cannot be set (got '$(E2E_RUN)'); the shard table selects the tests" >&2; exit 2; fi
	@if [ '$(origin E2E_PKGS)' != file ]; then echo "e2e-sharded: E2E_PKGS cannot be set (got '$(E2E_PKGS)'); the shard table selects the packages" >&2; exit 2; fi
	@if [ -n '$(E2E_SHARD)' ]; then echo "e2e-sharded: E2E_SHARD cannot be set (got '$(E2E_SHARD)'); it runs every shard" >&2; exit 2; fi
	@case '$(E2E_SHARD_JOBS)' in ''|*[!0-9]*) echo "e2e-sharded: E2E_SHARD_JOBS must be a positive integer (got '$(E2E_SHARD_JOBS)')" >&2; exit 2 ;; esac; \
	if [ '$(E2E_SHARD_JOBS)' -lt 1 ]; then echo "e2e-sharded: E2E_SHARD_JOBS must be a positive integer (got '$(E2E_SHARD_JOBS)')" >&2; exit 2; fi
	@if [ -n '$(COVER_DIR)' ]; then \
		case '$(COVER_DIR)' in /*) ;; *) echo "e2e-sharded: COVER_DIR must name an absolute path (got '$(COVER_DIR)')" >&2; exit 2 ;; esac; \
		if ! command -v setfacl >/dev/null 2>&1; then \
			echo "e2e-sharded: COVER_DIR is set but setfacl is missing; install the acl package (for example sudo apt-get install -y acl). make check collects coverage and needs setfacl; to run the shards alone without coverage, run make e2e-sharded with COVER_DIR unset." >&2; \
			exit 1; \
		fi; \
		mkdir -p '$(COVER_DIR)'; \
		if [ -e '$(COVER_DIR)/e2e' ]; then old="$$(mktemp -d '$(COVER_DIR)/e2e.old.XXXXXX')" || exit 1; mv '$(COVER_DIR)/e2e' "$$old" || exit 1; fi; \
		mkdir '$(COVER_DIR)/e2e' || exit 1; \
	fi
	@status=0; \
	statusfile="$${TMPDIR:-/tmp}/peers-e2e-sharded-status.$$PPID"; \
	go run ./scripts/e2e-shards -exec -jobs '$(E2E_SHARD_JOBS)' $(if $(COVER_DIR),-cover-dir '$(COVER_DIR)/e2e') -- $(MAKE) --no-print-directory e2e || status=$$?; \
	$(if $(findstring n,$(filter-out --%,$(MFLAGS))),:,echo $$status > "$$statusfile")
	@statusfile="$${TMPDIR:-/tmp}/peers-e2e-sharded-status.$$PPID"; \
	status=1; \
	if [ -f "$$statusfile" ]; then status=$$(cat "$$statusfile"); rm -f "$$statusfile"; fi; \
	if [ -s $(SYSTEMD_REBUILD_LEDGER) ]; then \
		echo "e2e-sharded: systemd container rebuilds:"; \
		cat $(SYSTEMD_REBUILD_LEDGER); \
		: > $(SYSTEMD_REBUILD_LEDGER); \
	fi; \
	exit $$status

# Merge the producer directories COVER_INPUTS names under COVER_DIR and print
# the coverage table. cover-check is the same report with the COVER_TOTAL and
# COVER_PACKAGE floors enforced, so a shortfall exits non-zero; it is the gate
# make check runs after e2e. Only the report reaches stdout, which lets CI
# append it to the step summary. Both need data the producers wrote first, and
# an empty COVER_DIR fails before coverreport runs. Both remove the previous
# profile first, so a run that fails leaves no stale coverage.txt behind.
cover-report:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-cover-report

_cover-report:
	@if [ -z '$(COVER_DIR)' ]; then echo "cover-report: COVER_DIR is empty; set it to the absolute directory the producers wrote, for example COVER_DIR=\$$PWD/.cover" >&2; exit 2; fi; \
	rm -f '$(COVER_DIR)/coverage.txt'; \
	go run ./scripts/coverreport -i '$(COVER_INPUT_DIRS)' -root '$(CURDIR)' -o '$(COVER_DIR)/coverage.txt' -format '$(COVER_FORMAT)'

cover-check:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-cover-check

_cover-check:
	@if [ -z '$(COVER_DIR)' ]; then echo "cover-check: COVER_DIR is empty; set it to the absolute directory the producers wrote, for example COVER_DIR=\$$PWD/.cover" >&2; exit 2; fi; \
	rm -f '$(COVER_DIR)/coverage.txt'; \
	go run ./scripts/coverreport -i '$(COVER_INPUT_DIRS)' -root '$(CURDIR)' -o '$(COVER_DIR)/coverage.txt' -format '$(COVER_FORMAT)' -total '$(COVER_TOTAL)' -package '$(COVER_PACKAGE)'

# The user-level macOS service end-to-end tests exercise launchd on the host, so
# they run on macOS only. They use no sudo; the system-level tests are the
# e2e-darwin-system target.
e2e-darwin:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-e2e-darwin

_e2e-darwin:
	@if [ "$$(go env GOOS)" != darwin ]; then \
		echo "e2e-darwin: requires macOS (go env GOOS is $$(go env GOOS))" >&2; \
		exit 1; \
	fi
	go test -v -tags e2e_darwin -count=1 -timeout $(E2E_TIMEOUT) -p 1 -parallel 1 ./test/e2e/darwinservice

# The system-level macOS service end-to-end tests install root-owned files and
# run the product as root, so they run on macOS only. The target builds the
# suite and its fixtures as the invoking account and then runs the suite as
# that account: the suite runs its tests only when started as root, and started
# as an ordinary account it prints the command that starts it. The tests run
# serially because they share the launchd label.
e2e-darwin-system:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-e2e-darwin-system

_e2e-darwin-system:
	@if [ "$$(go env GOOS)" != darwin ]; then \
		echo "e2e-darwin-system: requires macOS (go env GOOS is $$(go env GOOS))" >&2; \
		exit 1; \
	fi
	@dir='$(PEERS_E2E_DARWIN_BIN_DIR)'; \
	if [ -z "$$dir" ]; then \
		echo "e2e-darwin-system: PEERS_E2E_DARWIN_BIN_DIR is empty; set it to an absolute, existing, empty directory, for example one from mktemp -d" >&2; \
		exit 2; \
	fi; \
	case "$$dir" in \
		/*) ;; \
		*) echo "e2e-darwin-system: PEERS_E2E_DARWIN_BIN_DIR=$$dir is not absolute; set it to an absolute, existing, empty directory" >&2; exit 2 ;; \
	esac; \
	if [ ! -d "$$dir" ]; then \
		echo "e2e-darwin-system: PEERS_E2E_DARWIN_BIN_DIR=$$dir does not exist; create it with mktemp -d and pass its path" >&2; \
		exit 2; \
	fi; \
	if [ -n "$$(ls -A "$$dir")" ]; then \
		echo "e2e-darwin-system: PEERS_E2E_DARWIN_BIN_DIR=$$dir is not empty; create a fresh directory with mktemp -d and pass its path" >&2; \
		exit 2; \
	fi
	go test -c -tags e2e_darwin -o '$(PEERS_E2E_DARWIN_BIN_DIR)/system.test' ./test/e2e/darwinservice/system
	go run ./test/e2e/darwinservice/sysfixture/build -out '$(PEERS_E2E_DARWIN_BIN_DIR)'
	PEERS_E2E_DARWIN_BIN_DIR='$(PEERS_E2E_DARWIN_BIN_DIR)' '$(PEERS_E2E_DARWIN_BIN_DIR)/system.test' -test.v -test.count=1 -test.timeout=$(E2E_TIMEOUT) -test.parallel=1

# Document standards plus a render of every Mermaid diagram in the docs that
# differ from origin/main. scripts/docs-check.sh owns the details, including
# how the two halves behave when their tooling or the comparison base is
# missing.
docs-check:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-docs-check

_docs-check:
	bash scripts/docs-check.sh

# Preview the website locally.
site:
	@missing=""; \
	for tool in hugo git; do \
		command -v $$tool >/dev/null 2>&1 || missing="$$missing $$tool"; \
	done; \
	if [ -n "$$missing" ]; then \
		echo "site: missing tools:$$missing (Hugo $(HUGO_VERSION))" >&2; \
		exit 1; \
	fi
	@release="$$(git tag --list 'v*' --sort=-v:refname | grep -Ex 'v[0-9]+\.[0-9]+\.[0-9]+' | head -n 1)"; \
	if [ -z "$$release" ]; then \
		echo "site: no vX.Y.Z tag found; fetch the tags (git fetch --tags) so params.release can be set" >&2; \
		exit 1; \
	fi; \
	HUGO_PARAMS_RELEASE="$${release#v}" hugo server --source $(SITE_DIR)

# Check the website in every version it has. The en and zh trees of the
# working tree must match, and no page may write a bare release number that
# names a valid tag, or SITE_AS_RELEASE when it is set. scripts/site-versions
# then builds every vX.Y.Z tag from the oldest docs/site/versions.yaml names,
# each entirely from its own tag (its docs/site, docs/assets, go.mod/go.sum and
# Makefile HUGO_VERSION) with only the shared version data passed as overlay
# configuration, plus the working tree as /dev/, checks every version strictly
# (Markdown renditions and page metadata), checks the working tree's build for
# an internal page link that omits the page URL's trailing slash, assembles
# $(SITE_DIR)/public as the site is deployed and checks the internal links of
# the assembled tree. The checkouts go to the git-ignored .site-build and keep
# their full history, so the repository needs its history and tags.
# SITE_AS_RELEASE builds the working tree as that release, which must be higher
# than every other version; SITE_RELEASES takes the version set from a GitHub
# releases JSON file instead of the tags, keeping only the published releases.
site-check:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-site-check

_site-check:
	@missing=""; \
	for tool in hugo lychee go git; do \
		command -v $$tool >/dev/null 2>&1 || missing="$$missing $$tool"; \
	done; \
	if [ -n "$$missing" ]; then \
		echo "site-check: missing tools:$$missing (Hugo $(HUGO_VERSION))" >&2; \
		exit 1; \
	fi
	@have="$$(hugo version 2>/dev/null | sed -n 's/^hugo v\([^ ]*\).*/\1/p')"; \
	case "$$have" in \
		"$(HUGO_VERSION)"|"$(HUGO_VERSION)"-*) ;; \
		*) echo "site-check: Hugo $(HUGO_VERSION) required, found '$$have'" >&2; exit 1 ;; \
	esac
	go run -p $(JOBS) ./scripts/site-parity -en $(SITE_DIR)/content/en -zh $(SITE_DIR)/content/zh
	go run -p $(JOBS) ./scripts/site-release-number -content $(SITE_DIR)/content -repo $(CURDIR) \
		$(if $(SITE_AS_RELEASE),-as-release $(SITE_AS_RELEASE))
	go run -p $(JOBS) ./scripts/site-versions \
		-repo $(CURDIR) -site $(SITE_DIR) -work $(CURDIR)/.site-build \
		-public $(SITE_DIR)/public -jobs $(JOBS) \
		$(if $(SITE_AS_RELEASE),-as-release $(SITE_AS_RELEASE)) \
		$(if $(SITE_RELEASES),-releases $(SITE_RELEASES))

# Check that the commit at HEAD can be tagged as release VERSION, from the
# repository state through the changelog, the reference pages and the website.
# The first failing step stops the target and is named. Needs Hugo at
# HUGO_VERSION and lychee, so it is not part of make check.
release-check:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-release-check

_release-check:
	@if [ -z '$(VERSION)' ]; then echo "usage: make release-check VERSION=vX.Y.Z" >&2; exit 2; fi
	@go run -p $(JOBS) ./scripts/release-check -version '$(VERSION)' || { status=$$?; echo "release-check: repository state check failed" >&2; exit $$status; }
	@go run -p $(JOBS) ./scripts/release-notes -version '$(VERSION)' >/dev/null || { status=$$?; echo "release-check: release notes check failed" >&2; exit $$status; }
	@if [ -z '$(REFERENCE_PAGE_PKGS)' ]; then echo "release-check: found no package with a reference-page test" >&2; exit 1; fi
	@go test -p $(JOBS) -run '^TestReferencePage' $(REFERENCE_PAGE_PKGS) || { status=$$?; echo "release-check: reference-page tests failed" >&2; exit $$status; }
	@$(MAKE) --no-print-directory site-check SITE_AS_RELEASE='$(VERSION)' JOBS='$(JOBS)' || { status=$$?; echo "release-check: site-check failed" >&2; exit $$status; }

# scope_guard is the shared refusal of the scope targets. It names the target,
# refuses an empty or relative SCOPE, a missing file and a non-empty COVER_DIR,
# then runs the reader's -check mode, which refuses an I1 error or a full line.
# go run reports a failed check as 1, so || exit 2 keeps the refusal's status.
define scope_guard
@mkdir -p '$(GATE_TMP_ROOT)'; \
	if [ -z '$(SCOPE)' ]; then echo "$(1): SCOPE is empty; pass an absolute path to a scope file" >&2; exit 2; fi; \
	case '$(SCOPE)' in /*) ;; *) echo "$(1): SCOPE must name an absolute path (got '$(SCOPE)')" >&2; exit 2 ;; esac; \
	if [ ! -f '$(SCOPE)' ]; then echo "$(1): SCOPE '$(SCOPE)' does not exist" >&2; exit 2; fi; \
	if [ -n '$(COVER_DIR)' ]; then echo "$(1): collects no coverage; unset COVER_DIR (got '$(COVER_DIR)')" >&2; exit 2; fi; \
	GOTMPDIR='$(GATE_TMP_ROOT)' go run ./scripts/test-scope -check '$(SCOPE)' || exit 2
endef

# The unit and testenv rounds of make test, restricted to a scope file. go vet
# runs concurrently with the rounds and its log prints after them, as in test.
test-scope:
	$(call scope_guard,test-scope)
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-test-scope

_test-scope:
	go build ./...
	@tmp="$$(mktemp -d)"; \
	cleanup() { rm -f "$${tmp:?}/vet.log"; rmdir "$$tmp" || true; }; \
	trap cleanup EXIT HUP INT TERM; \
	go vet ./... > "$$tmp/vet.log" 2>&1 & \
	vetpid=$$!; \
	status=0; \
	go run ./scripts/test-scope -mode test -scope '$(SCOPE)' -jobs '$(TEST_JOBS)' || status=$$?; \
	wait "$$vetpid"; vetstatus=$$?; \
	cat "$$tmp/vet.log"; \
	if [ $$vetstatus -ne 0 ]; then echo "test-scope: go vet failed" >&2; status=1; fi; \
	exit $$status

# The e2e round of a scope. It runs the gate tier by default, so a whole-package
# entry skips the full-tier tests unless E2E_TIER=full is set; a scope with no
# e2e entry prints one line and skips the images and the cleanup. Afterwards,
# whatever the status, the systemd rebuild ledger is printed and emptied and the
# e2e TestMain cleanup runs, as in e2e.
e2e-scope:
	$(call scope_guard,e2e-scope)
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-e2e-scope

_e2e-scope:
	@status=0; \
	has_e2e=1; grep -qE '^[[:space:]]*e2e[[:space:]]' '$(SCOPE)' || has_e2e=0; \
	unset E2E_COVER_DIR; \
	go run ./scripts/test-scope -mode e2e -scope '$(SCOPE)' -e2e-jobs '$(E2E_JOBS)' -timeout '$(E2E_TIMEOUT)' -tier '$(SCOPE_E2E_TIER)' || status=$$?; \
	if [ $$has_e2e -eq 1 ]; then \
		if [ -s $(SYSTEMD_REBUILD_LEDGER) ]; then \
			echo "e2e-scope: systemd container rebuilds:"; \
			cat $(SYSTEMD_REBUILD_LEDGER); \
			: > $(SYSTEMD_REBUILD_LEDGER); \
		fi; \
		go test -tags e2e -count=1 -run '^$$' ./test/e2e/ >/dev/null 2>&1 || true; \
	fi; \
	exit $$status

# Run the static gates and the scope's tests in make check's order, without
# cover-check: a scoped run collects no coverage. Each gate is a separate
# recursive make so the order holds under -j, and the sub-makes inherit SCOPE.
check-scope:
	$(call scope_guard,check-scope)
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-check-scope

_check-scope:
	$(MAKE) --no-print-directory lint
	$(MAKE) --no-print-directory e2e-shards-check
	$(MAKE) --no-print-directory proto-lint
	$(MAKE) --no-print-directory gen-check
	$(MAKE) --no-print-directory test-scope
	$(MAKE) --no-print-directory e2e-scope
	$(MAKE) --no-print-directory docs-check

# Run every gate in a fixed order. Each gate is a separate recursive make so
# the order also holds when the caller passes -j. The temporary-directory guard
# runs first, then gate-check makes the run's directory under GATE_TMP_ROOT and
# runs the body. The COVER_DIR guard runs next: an empty CHECK_COVER_DIR means
# the caller passed COVER_DIR=, and a relative one would otherwise fail in the
# test round only after lint, proto-lint and gen-check; both are rejected here,
# and so is an E2E_TIER other than full or gate, as is an E2E_SHARD_JOBS that is
# set but not a positive integer. The test and e2e runs collect coverage into
# CHECK_COVER_DIR, which cover-check then enforces with the locked defaults;
# that collection makes them need setfacl from the acl package. The e2e step is
# e2e-sharded only when E2E_SHARD_JOBS is set, so the printed command with it
# unset is today's. sdk-check runs after test and test-conformance after the
# e2e run. The guard lines carry '+' so make -n executes them too.
check:
	+$(MAKE) --no-print-directory tmpdir-check
	+$(MAKE) --no-print-directory gate-check

_check:
	+@if [ -z '$(CHECK_COVER_DIR)' ]; then echo "check: COVER_DIR is empty; make check collects coverage and needs a directory, so pass an absolute COVER_DIR or leave COVER_DIR unset to use $(CURDIR)/.cover" >&2; exit 2; fi; \
	case '$(CHECK_COVER_DIR)' in /*) ;; *) echo "check: COVER_DIR must name an absolute path (got '$(CHECK_COVER_DIR)')" >&2; exit 2 ;; esac; \
	case '$(CHECK_E2E_TIER)' in full|gate) ;; *) echo "check: E2E_TIER must be full or gate, not '$(CHECK_E2E_TIER)'" >&2; exit 2 ;; esac; \
	if [ -n '$(E2E_SHARD_JOBS)' ]; then \
		case '$(E2E_SHARD_JOBS)' in ''|*[!0-9]*) echo "check: E2E_SHARD_JOBS must be a positive integer (got '$(E2E_SHARD_JOBS)')" >&2; exit 2 ;; esac; \
		if [ '$(E2E_SHARD_JOBS)' -lt 1 ]; then echo "check: E2E_SHARD_JOBS must be a positive integer (got '$(E2E_SHARD_JOBS)')" >&2; exit 2; fi; \
	fi
	$(MAKE) --no-print-directory lint
	$(MAKE) --no-print-directory e2e-shards-check
	$(MAKE) --no-print-directory proto-lint
	$(MAKE) --no-print-directory gen-check
	$(MAKE) --no-print-directory test COVER_DIR='$(CHECK_COVER_DIR)'
	$(MAKE) --no-print-directory sdk-check
	$(MAKE) --no-print-directory $(if $(E2E_SHARD_JOBS),e2e-sharded,e2e) COVER_DIR='$(CHECK_COVER_DIR)' E2E_TIER='$(CHECK_E2E_TIER)'
	$(MAKE) --no-print-directory test-conformance
	$(MAKE) --no-print-directory cover-check COVER_DIR='$(CHECK_COVER_DIR)' COVER_TOTAL='$(CHECK_COVER_TOTAL)' COVER_PACKAGE='$(CHECK_COVER_PACKAGE)' COVER_INPUTS='$(CHECK_COVER_INPUTS)'
	$(MAKE) --no-print-directory docs-check
