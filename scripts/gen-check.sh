#!/usr/bin/env bash
# Verify that the generated protobuf code committed under internal/ and pkg/ is
# exactly what `buf generate` produces from the .proto files.
#
# Generation goes to the empty directory GEN_CHECK_DIR names, which
# `make gen-check` creates under scripts/tempdir-run, so the working tree is
# never modified and uncommitted handwritten Go changes cannot affect the
# result. This script deletes nothing and must run with that directory set.
# The plugins named in buf.gen.yaml are built from the tool directives in
# go.mod, and the template handed to buf is derived from buf.gen.yaml itself,
# so that file stays the only list of generation plugins.
# The comparison covers the generated set as a whole: every file `buf generate`
# produces must exist unchanged in the worktree, and every *.pb.go or
# *_grpc.pb.go file in the worktree must be one this run produced. Comparing
# against the whole set is what catches a stale *_grpc.pb.go left behind after
# its service is removed: its .proto still exists, so checking only for a
# neighbouring .proto would accept it.

set -euo pipefail

script_dir="$(CDPATH='' cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(dirname "$script_dir")"

: "${GEN_CHECK_DIR:?gen-check needs GEN_CHECK_DIR; run it through 'make gen-check'}"
if [ ! -d "$GEN_CHECK_DIR" ]; then
	printf '%s\n' "gen-check: GEN_CHECK_DIR ($GEN_CHECK_DIR) is not an existing directory; run it through 'make gen-check'" >&2
	exit 2
fi
if [ -n "$(ls -A "$GEN_CHECK_DIR")" ]; then
	printf '%s\n' "gen-check: GEN_CHECK_DIR ($GEN_CHECK_DIR) is not empty; run it through 'make gen-check'" >&2
	exit 2
fi
tmp="$GEN_CHECK_DIR"

# buf.gen.yaml is the only list of generation plugins. Build each "go tool"
# plugin it names, once, into a private directory, then hand buf a copy of the
# file whose plugin command points at that binary. buf would otherwise run
# "go tool protoc-gen-go" once per proto directory in parallel; concurrent go
# commands share the build cache, which writes the tool binary while another
# copy executes it, and that fails with "text file busy"
# (golang.org/issue/22315). A binary built here is closed before buf starts it
# and is never rewritten, so parallel gen-check runs do not race either.
plugin_dir="$tmp/plugins"
plugin_template="$tmp/buf.gen.yaml"
mkdir -p "$plugin_dir"

# A tool directive gives the module path that go build needs; buf.gen.yaml
# names the tool by the last path component.
tool_module() {
	awk -v name="$1" '
		/^tool \(/ { in_tool = 1; next }
		in_tool && /^\)/ { in_tool = 0 }
		in_tool {
			path = $1
			base = path
			sub(/.*\//, "", base)
			if (base == name) { print path; exit }
		}
	' "$repo_root/go.mod"
}

plugin_names="$(sed -n 's/.*local: \[[^]]*"go", *"tool", *"\([^"]*\)".*/\1/p' "$repo_root/buf.gen.yaml")"
if [ -z "$plugin_names" ]; then
	printf '%s\n' "gen-check: buf.gen.yaml names no 'go tool' plugin" >&2
	exit 1
fi
for name in $plugin_names; do
	module="$(tool_module "$name")"
	if [ -z "$module" ]; then
		printf '%s\n' "gen-check: go.mod has no tool directive for $name" >&2
		exit 1
	fi
	if ! ( cd "$repo_root" && go build -o "$plugin_dir/$name" "$module" ); then
		printf '%s\n' "gen-check: 'go build $module' failed" >&2
		exit 1
	fi
done

# Replace only the command of each local plugin. Every other line, including
# strategy: all and the output options, stays exactly as committed.
sed -E "s|local: \[[^]]*\"go\", *\"tool\", *\"([^\"]*)\"[^]]*\]|local: [\"$plugin_dir/\1\"]|" \
	"$repo_root/buf.gen.yaml" > "$plugin_template"
if grep -q '"tool"' "$plugin_template"; then
	printf '%s\n' "gen-check: could not rewrite every 'go tool' plugin in buf.gen.yaml" >&2
	exit 1
fi

# Generate from the repository root without writing into the worktree.
if ! ( cd "$repo_root" && buf generate --template "$plugin_template" --output "$tmp" ); then
	printf '%s\n' "gen-check: 'buf generate' failed" >&2
	exit 1
fi

status=0
fail() {
	printf 'gen-check: %s\n' "$*" >&2
	status=1
}

# Generated code lives under two roots: internal/ and pkg/ (the local
# interface's protos are reusable and sit at pkg/peers/localpb). Both are
# compared in both directions below.
generated_list="$tmp/generated.paths"
worktree_list="$tmp/worktree.paths"
: > "$generated_list"
: > "$worktree_list"
generated_count=0

# Every file the generation produced must exist unchanged in the worktree, and
# its path is recorded for the reverse comparison below.
for root in internal pkg; do
	generated_root="$tmp/$root"
	if [ ! -d "$generated_root" ]; then
		continue
	fi
	while IFS= read -r -d '' generated; do
		generated_count=$((generated_count + 1))
		rel="${generated#"$tmp"/}"
		printf '%s\n' "$rel" >> "$generated_list"
		target="$repo_root/$rel"
		if [ ! -f "$target" ]; then
			fail "missing generated file: $rel (produced by 'buf generate' but absent from the worktree)"
		elif ! cmp -s "$generated" "$target"; then
			fail "out-of-date generated file: $rel (differs from what 'buf generate' produces)"
		fi
	done < <(find "$generated_root" -type f -print0)
done
if [ "$generated_count" -eq 0 ]; then
	fail "'buf generate' produced no output under internal/ or pkg/"
fi

# Every generated Go file in the worktree must be one this run produced. A
# handwritten .go file has neither suffix and is ignored.
for root in internal pkg; do
	worktree_root="$repo_root/$root"
	if [ ! -d "$worktree_root" ]; then
		continue
	fi
	while IFS= read -r -d '' found; do
		printf '%s\n' "${found#"$repo_root"/}" >> "$worktree_list"
	done < <(find "$worktree_root" -type f \( -name '*.pb.go' -o -name '*_grpc.pb.go' \) -print0)
done

# comm needs both inputs sorted under the same collation.
LC_ALL=C sort -o "$generated_list" "$generated_list"
LC_ALL=C sort -o "$worktree_list" "$worktree_list"
stale_list="$tmp/stale.paths"
LC_ALL=C comm -13 "$generated_list" "$worktree_list" > "$stale_list"
while IFS= read -r stale; do
	fail "stale generated file: $stale (present in the worktree but not produced by 'buf generate')"
done < "$stale_list"

# The Python SDK's messages and client are generated by protoc from the same
# local.proto and committed under sdk/python/src/peers/_localpb. The comparison
# covers that directory as a whole, like the Go one: every file a fresh
# generation produces must exist unchanged, and every file in the worktree must
# be one it produced. The venv's protoc is the generator, so _gen-check runs
# _sdk-deps first.
python_gen="$tmp/python-localpb"
if ! ( cd "$repo_root" && make --no-print-directory _gen-python PYTHON_GEN_DIR="$python_gen" ); then
	fail "'make _gen-python' failed"
else
	python_generated_list="$tmp/python-generated.paths"
	python_worktree_list="$tmp/python-worktree.paths"
	python_stale_list="$tmp/python-stale.paths"
	: > "$python_generated_list"
	: > "$python_worktree_list"
	python_generated_count=0
	while IFS= read -r -d '' generated; do
		python_generated_count=$((python_generated_count + 1))
		rel="${generated#"$python_gen"/}"
		printf '%s\n' "$rel" >> "$python_generated_list"
		target="$repo_root/sdk/python/src/peers/_localpb/$rel"
		if [ ! -f "$target" ]; then
			fail "missing generated file: sdk/python/src/peers/_localpb/$rel (produced by 'make _gen-python' but absent from the worktree)"
		elif ! cmp -s "$generated" "$target"; then
			fail "out-of-date generated file: sdk/python/src/peers/_localpb/$rel (differs from what 'make _gen-python' produces)"
		fi
	done < <(find "$python_gen" -type f ! -path '*/__pycache__/*' -print0)
	if [ "$python_generated_count" -eq 0 ]; then
		fail "'make _gen-python' produced no output"
	fi
	committed_python="$repo_root/sdk/python/src/peers/_localpb"
	if [ -d "$committed_python" ]; then
		while IFS= read -r -d '' found; do
			printf '%s\n' "${found#"$committed_python"/}" >> "$python_worktree_list"
		done < <(find "$committed_python" -type f ! -path '*/__pycache__/*' -print0)
	fi
	LC_ALL=C sort -o "$python_generated_list" "$python_generated_list"
	LC_ALL=C sort -o "$python_worktree_list" "$python_worktree_list"
	LC_ALL=C comm -13 "$python_generated_list" "$python_worktree_list" > "$python_stale_list"
	while IFS= read -r stale; do
		fail "stale generated file: sdk/python/src/peers/_localpb/$stale (present in the worktree but not produced by 'make _gen-python')"
	done < "$python_stale_list"
fi

# Compare the TypeScript SDK's generated code under sdk/typescript/src/gen as a
# whole set, so a missing, changed or stray file fails.
ts_gen="$tmp/typescript-gen"
ts_committed="$repo_root/sdk/typescript/src/gen"
# buf's --output is the base directory; the template's plugin out
# (sdk/typescript/src/gen) is appended below it, so the fresh output lands at
# this path and the committed directory is compared file by file against it.
ts_root="$ts_gen/sdk/typescript/src/gen"
if ! ( cd "$repo_root" && buf generate --template buf.gen.sdk.yaml --output "$ts_gen" ); then
	fail "'buf generate --template buf.gen.sdk.yaml' failed"
else
	ts_generated_list="$tmp/typescript-generated.paths"
	ts_worktree_list="$tmp/typescript-worktree.paths"
	ts_stale_list="$tmp/typescript-stale.paths"
	: > "$ts_generated_list"
	: > "$ts_worktree_list"
	ts_generated_count=0
	if [ -d "$ts_root" ]; then
		while IFS= read -r -d '' generated; do
			ts_generated_count=$((ts_generated_count + 1))
			rel="${generated#"$ts_root"/}"
			printf '%s\n' "$rel" >> "$ts_generated_list"
			target="$ts_committed/$rel"
			if [ ! -f "$target" ]; then
				fail "missing generated file: sdk/typescript/src/gen/$rel (produced by 'buf generate --template buf.gen.sdk.yaml' but absent from the worktree)"
			elif ! cmp -s "$generated" "$target"; then
				fail "out-of-date generated file: sdk/typescript/src/gen/$rel (differs from what 'buf generate --template buf.gen.sdk.yaml' produces)"
			fi
		done < <(find "$ts_root" -type f -print0)
	fi
	if [ "$ts_generated_count" -eq 0 ]; then
		fail "'buf generate --template buf.gen.sdk.yaml' produced no output"
	fi
	if [ -d "$ts_committed" ]; then
		while IFS= read -r -d '' found; do
			printf '%s\n' "${found#"$ts_committed"/}" >> "$ts_worktree_list"
		done < <(find "$ts_committed" -type f -print0)
	fi
	LC_ALL=C sort -o "$ts_generated_list" "$ts_generated_list"
	LC_ALL=C sort -o "$ts_worktree_list" "$ts_worktree_list"
	LC_ALL=C comm -13 "$ts_generated_list" "$ts_worktree_list" > "$ts_stale_list"
	while IFS= read -r stale; do
		fail "stale generated file: sdk/typescript/src/gen/$stale (present in the worktree but not produced by 'buf generate --template buf.gen.sdk.yaml')"
	done < "$ts_stale_list"
fi

if [ "$status" -ne 0 ]; then
	exit "$status"
fi

# The man pages are the other committed generated artifact. scripts/gen-man.sh
# --check regenerates them into a temporary directory and diffs them against
# man/, so a command or flag change that was not followed by 'make gen' fails
# here as well.
if ! bash "$script_dir/gen-man.sh" --check; then
	printf '%s\n' "gen-check: generated man pages do not match the command tree" >&2
	exit 1
fi

# The SDKs' name-rule tables are generated from the Go toolchain's own unicode
# and strconv tables, so a toolchain with a different Unicode version makes the
# committed files stale. One invocation writes both, as make gen does.
unicode_python="$tmp/_unicode_tables.py"
unicode_typescript="$tmp/unicodeTables.ts"
if ! ( cd "$repo_root" && go run ./scripts/gen-sdk-unicode -python "$unicode_python" -typescript "$unicode_typescript" ); then
	fail "'go run ./scripts/gen-sdk-unicode' failed"
else
	for pair in \
		"sdk/python/src/peers/_unicode_tables.py:$unicode_python" \
		"sdk/typescript/src/unicodeTables.ts:$unicode_typescript"; do
		committed="${pair%%:*}"
		generated="${pair#*:}"
		if [ ! -f "$repo_root/$committed" ]; then
			fail "missing generated file: $committed"
		elif ! cmp -s "$generated" "$repo_root/$committed"; then
			fail "out-of-date generated file: $committed (differs from what 'gen-sdk-unicode' produces)"
		fi
	done
fi
if [ "$status" -ne 0 ]; then
	exit "$status"
fi

printf '%s\n' "gen-check: generated code matches the protos under internal/ and pkg/, and the SDKs' generated code and name-rule tables"
