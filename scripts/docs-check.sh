#!/usr/bin/env bash
# Documentation gate: run the document standards checker, then render every
# Mermaid diagram in the documentation that differs from origin/main.
#
# A missing checker is tolerated only when CI is exactly "true"; a missing
# renderer dependency is always an error. Both halves run even when the first
# one fails, so the caller sees every problem in one pass.
#
# The renderer is mermaid-cli, pinned in scripts/docs-tools/package.json.
# Install it with `npm ci --prefix scripts/docs-tools`; the check uses that
# directory's node_modules/.bin/mmdc when present and otherwise falls back to
# an mmdc on PATH.
set -uo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
checker="${HOME:-}/.claude/skills/document-standards/scripts/check_documents.py"
status=0

local_bin="$root/scripts/docs-tools/node_modules/.bin"
if [ -x "$local_bin/mmdc" ]; then
  PATH="$local_bin:$PATH"
  export PATH
fi

if [ -f "$checker" ]; then
  if ! python3 "$checker" --root "$root"; then
    echo "docs-check: the document standards check failed" >&2
    status=1
  fi
elif [ "${CI:-}" = "true" ]; then
  echo "docs-check: $checker not found; skipping the document standards check because CI=true"
else
  {
    echo "docs-check: $checker not found."
    echo "docs-check: install the document-standards skill, or set CI=true to skip the document standards check."
  } >&2
  status=1
fi

# The browser's socket needs 45 bytes below TMPDIR; scripts/render-tmpdir
# prints a short system directory when the 103-byte limit leaves no room, and
# PUPPETEER_TMP_DIR keeps the browser profile in this gate's TMPDIR.
render_root=""
if ! render_root="$(go -C "$root" run ./scripts/render-tmpdir)"; then
  status=1
elif [ -n "$render_root" ]; then
  if ! PUPPETEER_TMP_DIR="${TMPDIR:-/tmp}" \
    go -C "$root" run ./scripts/tempdir-run -root "$render_root" -env TMPDIR -- \
    bash "$root/scripts/render-diagrams.sh"; then
    status=1
  fi
elif ! bash "$root/scripts/render-diagrams.sh"; then
  status=1
fi

exit "$status"
