# A recursive deletion names only fixed literal absolute paths

## Context

The project runs shell in many places: the Makefile's gate recipes, the gate scripts under `scripts/`, the real-session probes, the CI workflows, the Dockerfiles and compose files of the end-to-end tests, and the argument lists that Go tests hand to `rm`; it also ships one shell script, the online install script. These remove directories recursively, and most of the paths are composed: a temporary directory held in a variable, a coverage round under `COVER_DIR`, a probe's evidence directory, a path parameter of a test helper.

A composed path is only as safe as the variable behind it. An empty variable turns `rm -rf "$M/$d"` into `rm -rf /`; a wrong but non-empty one deletes a shared directory. A `${var:?}` guard catches only the empty case. Whether a variable still holds what `mktemp -d` printed is a property of the whole script, which neither a reviewer of one line nor a person watching the gate's processes can see; such a person cannot tell a guarded command from an unguarded one, so a gate process whose command line shows a recursive deletion of a variable gets stopped, and the merge train with it. Claude Code's dangerous-command check flags these commands too.

Some of these directories receive files whose names the script cannot list in advance: the tree `buf generate` writes, whatever the `peers_testenv` tests write under their runtime root and home, one strace output per traced process. The online install script must leave no temporary file behind on any exit (`REQ-broker-config-042`).

## Options Considered

### Guard every variable with `${var:?}`

Every composed path in a recursive deletion is written as `"${dir:?}/…"`.

**Rejected**: the guard stops an empty variable and nothing else; a wrong value still deletes a tree, and the command line still shows a recursive deletion of a variable, which nobody watching it can tell from an unguarded one.

### Delete recursively only a directory the script created with `mktemp -d`

A script may run `rm -rf "$tmp"` when `$tmp` was printed by `mktemp -d` in the same script.

**Rejected**: the deletion still names a variable. Whether that variable still holds the directory `mktemp -d` created when the deletion runs depends on every line between the two, sourced libraries and traps included, which neither a reviewer nor `make lint` can establish without following data through shell.

### A validating removal helper

A script or program takes a path, checks that it lies under the system temporary directory or under `COVER_DIR`, and deletes it recursively.

**Rejected**: the helper is itself a recursive deletion of a path its caller composed, and its checks must be right for every caller: symbolic links, `..` components, a `COVER_DIR` that contains the repository. The command line still names a composed path.

### Name only fixed literal absolute paths, and give temporary work a form that needs no composed recursive deletion

**Adopted**; see Decision.

## Decision

Adopt the following rule for every file the project runs or ships as shell or CI (the Makefile, `scripts/`, `test/`, `.github/workflows/` and `.github/actions/`, compose files and Dockerfiles) and for Go code that runs `rm` as an argument list.

- A recursive deletion, `rm` with `-r`, `-R` or `--recursive` in any spelling or `find … -delete`, names only fixed literal absolute paths: no variable, command substitution, tilde or glob, and no relative path.
- A directory that must start empty is a fresh `mktemp -d`, never removed and created again.
- A temporary directory is handled in this order of preference: not created, where a stream or `go run` does the work; its files removed by name with a non-recursive `rm -f` under a `${dir:?}` guard and the directory removed with `rmdir`, where each name is written out or matches a fixed suffix in that one directory; the work that writes names the script cannot list run under Go code that removes the directory its own `os.MkdirTemp` call returned; left in the system temporary directory only when its measured size is stated with the change that leaves it.
- A caller-owned directory rebuilt on every run, a coverage round under `COVER_DIR`, is moved aside into a fresh `mktemp -d` under the same parent and never deleted.
- Go's `os.RemoveAll` on a path `os.MkdirTemp` or `t.TempDir` returned is outside the rule, and so are documents under `docs/` and vendored source under `third_party/`.
- `make lint` enforces the rule, with no exemption marker.

## Consequences

No command that a gate, CI job, probe or the install script runs can delete more than the fixed paths written in it, and a person watching those processes sees no recursive deletion of a variable.

**Costs accepted:**

- Earlier coverage rounds accumulate under `COVER_DIR`, and nothing removes them but the owner of that directory.
- Work whose file names cannot be listed runs under a Go program the project maintains, `scripts/tempdir-run`, instead of in a shell temporary directory.
- Evidence a real-session probe finds to contain a child token is moved out of the upload path and removed later by `rsprobe env clean`, not at once.
- CI no longer removes the test directories of the macOS service job, which relies on the hosted runner being discarded after the job.
- The check recognises `rm` and `find` by name; a deletion through another program, through a command name held in a variable, or through a Go helper whose first argument is not the string literal `rm` (such as `h.run(t, "rm", "-rf", dir)`) is left to review.

## Invalidation Conditions

A deletion the project needs that neither a fixed path, `rm -f` with `rmdir`, nor a directory owned by Go's `os.MkdirTemp` can express.
