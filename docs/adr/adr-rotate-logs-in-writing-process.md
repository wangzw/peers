# Bound the audit log and the macOS run logs by rotating them in the process that writes them

## Context

A system or user Broker appends every audit record to `audit.log` and holds the file open with `O_APPEND`, writing one complete line per call; an embedded Broker with a persistence directory writes `P/state/audit.log` the same way. On macOS the run log of an installed service is the file launchd gives the process as its standard error and output, and launchd keeps the process writing into the file it opened at start.

Both files grow without bound. The audit log's records are evidence and must not be rewritten, while an operator needs a bounded file with a chosen retention; the run log is diagnostic and needs only a recent window. On Linux the run log is the journal's and is bounded elsewhere.

An outside rotation does not work for either file. newsyslog ([REF-newsyslog](../references.md)) has no user level, so a user-level service has nothing to drive it. launchd ([REF-launchd](../references.md)) does not reopen a service's standard-error file after an outside rename, so the process keeps writing into the renamed inode and the new file stays empty. The audit file is held open with `O_APPEND`, so an outside rename leaves the writer appending to the stale inode and every record after the rename goes to the wrong file.

## Options Considered

### Rotate in the process that writes each file

The audit writer rotates `audit.log` before a record would pass the size limit, under the lock it already takes on every write, and the macOS run-log writer rotates the installed run-log file it holds as standard error.

**Adopted**; see Decision.

### Rotate the files from outside the process, with newsyslog or logrotate

A system log-rotation program such as logrotate ([REF-logrotate](../references.md)) renames the file on a schedule and asks the writer to reopen it.

**Rejected**: newsyslog has no user level, so it cannot serve a user-level service; launchd does not reopen the standard-error file, so the macOS run log keeps writing into the renamed inode; and the Broker holds the audit file open with `O_APPEND`, so a rename by an outside program leaves it appending to the stale inode.

### Have the macOS service write its own log file instead of standard error

The process opens the run-log path itself and writes there, as it does the Audit file, so rotation is the same mechanism for both.

**Not adopted**: it is compatible with the adopted option, but it touches the run-log path, the readiness check, the post-update step and the purge lists, and output written before the sink exists would be lost; nothing in the context requires it while the process can rotate the standard-error file it already owns.

## Decision

Adopt rotation in the process that writes each file. The audit writer rotates the audit file by size before a record would pass `log.audit_max_mib`, keeping `log.audit_keep` generations, under the lock every audit write takes. On macOS the run-log writer rotates the installed run-log file it holds as standard error before a write would pass 10 MiB, keeping three generations, when the environment names that file. It takes no lock of its own, checks the environment against descriptor 2 once at start, renames the generations from the highest down so each shift overwrites the oldest, and replaces descriptor 2 and, when descriptor 1 was the same file at start, descriptor 1. A failed rotation step keeps the process writing its current descriptor and reporting at most once a minute, and the writer retries the remaining step at most once a minute without shifting the generations twice.

## Consequences

An audit file stays within its configured size and a macOS run log within 10 MiB, with the records that the kept generations hold, and the service is not restarted to do it.

**Costs accepted:**

- Output a macOS service writes before the program starts is not bounded by rotation.
- Rotation deletes audit generations beyond `log.audit_keep`, so the system removes audit records by dropping the oldest generation or by an uninstallation that removes the data.
- An outside rotation of the audit file, by an administrator or a log-rotation program, writes a stale inode and would need the Broker restarted to follow the rename.
- On macOS the rotating writer must give the new file the old file's mode and owner and move it onto descriptor 2 and, when they were the same file at start, descriptor 1, so the run log's implementation is more than a writer over a file.

## Invalidation Conditions

The decision rests on newsyslog having no user level, on launchd not reopening a standard-error file after an outside rename, and on the audit file being held open with `O_APPEND`. If macOS provides a user-level rotation that the service manager applies without restarting the process, or launchd reopens the file after an outside rename, outside rotation becomes viable and this record is revised. The not-adopted option of the service writing its own run-log file is taken up when bounding output written before the program starts becomes a requirement, which no rotation from inside the process can cover.
