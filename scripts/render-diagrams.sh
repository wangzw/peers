#!/usr/bin/env bash
# Render every Mermaid diagram in the documentation files that differ from
# origin/main. A diagram that fails to parse or to render fails the check: an
# unrenderable diagram is invisible to the reader and does not show up in a
# text diff.
#
# DOCS_CHECK_ALL=1 renders every tracked documentation file instead of the
# ones that differ from origin/main. CI uses it because a push to main leaves
# origin/main at the pushed commit, which would make the changed set empty.
#
# A missing renderer or comparison base is an error, never a silent skip.
set -euo pipefail

# Portable root resolution: no readlink -f, which macOS lacks.
root="$(dirname "${BASH_SOURCE[0]}")/.."

if ! command -v mmdc >/dev/null 2>&1; then
  echo "docs-check: mmdc not found; install the pinned renderer with 'npm ci --prefix scripts/docs-tools' or put mmdc on PATH" >&2
  exit 1
fi

if [ "${DOCS_CHECK_ALL:-}" = "1" ]; then
  changed="$(git -C "$root" ls-files -- docs | grep -E '\.md$' || true)"
  scope="the tracked documentation"
  if [ -z "$changed" ]; then
    echo "docs-check: no documentation found; nothing to render"
    exit 0
  fi
else
  base="origin/main"
  if ! git -C "$root" rev-parse --verify --quiet "$base" >/dev/null; then
    {
      echo "docs-check: $base not found; the Mermaid check compares changed documentation against origin/main."
      echo "docs-check: fetch it with 'git fetch origin main' (HEAD is not used as a fallback)."
    } >&2
    exit 1
  fi

  changed="$(
    {
      git -C "$root" diff --name-only "$base" -- docs
      git -C "$root" ls-files --others --exclude-standard -- docs
    } | sort -u | grep -E '\.md$' || true
  )"
  scope="the changed documentation"

  if [ -z "$changed" ]; then
    echo "docs-check: no documentation changed against $base; nothing to render"
    exit 0
  fi
fi

# DOCS_CHECK_PUPPETEER_CONFIG names a puppeteer configuration passed to mmdc.
# CI uses it to add --no-sandbox: Ubuntu 23.10 and later restrict unprivileged
# user namespaces, so the browser's own sandbox cannot start on a hosted
# runner.
# render_block pipes one diagram's text through mmdc on stdin and discards the
# SVG. The renderer's messages are printed to stdout and shown only on failure.
# Rendering from the stream avoids a temporary directory, and an empty body
# still reaches mmdc and fails there.
render_block() {
  local text="$1" messages status=0
  if [ -n "${DOCS_CHECK_PUPPETEER_CONFIG:-}" ]; then
    messages="$(printf '%s\n' "$text" | mmdc -q -p "$DOCS_CHECK_PUPPETEER_CONFIG" -i - -o - -e svg 2>&1 >/dev/null)" || status=$?
  else
    messages="$(printf '%s\n' "$text" | mmdc -q -i - -o - -e svg 2>&1 >/dev/null)" || status=$?
  fi
  if [ "$status" -ne 0 ]; then
    printf '%s\n' "$messages"
  fi
  return "$status"
}

rendered=0
failed=0
failed_files=""

while IFS= read -r file; do
  [ -f "$root/$file" ] || continue

  # Each block is located by the lines between its fences, so it can be
  # rendered from a stream. An unclosed block at end of file is rendered too.
  while IFS=' ' read -r block start end; do
    [ -n "$block" ] || continue
    rendered=$((rendered + 1))
    text=""
    if [ "$end" -ge "$start" ]; then
      text="$(sed -n "${start},${end}p" "$root/$file")"
    fi
    if ! messages="$(render_block "$text")"; then
      failed=$((failed + 1))
      failed_files="$failed_files
  $file (block $block)"
      echo "docs-check: failed to render a diagram from $file" >&2
      printf '%s\n' "$messages" | sed 's/^/    /' >&2
    fi
  done < <(awk '
    /^```mermaid[[:space:]]*$/ { inblock = 1; n++; start = NR + 1; next }
    inblock && /^```[[:space:]]*$/ { printf "%d %d %d\n", n, start, NR - 1; inblock = 0; next }
    END { if (inblock) printf "%d %d %d\n", n, start, NR }
  ' "$root/$file")
done <<< "$changed"

if [ "$rendered" -eq 0 ]; then
  echo "docs-check: no Mermaid diagrams in $scope"
  exit 0
fi

if [ "$failed" -gt 0 ]; then
  printf 'docs-check: %d of %d Mermaid diagram(s) failed to render:%s\n' \
    "$failed" "$rendered" "$failed_files" >&2
  exit 1
fi

echo "docs-check: rendered $rendered Mermaid diagram(s) from $scope"
