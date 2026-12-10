# Load a rewritten launchd definition only by restarting the service

## Context

An update rewrites the service definitions of a level ([ADR-post-update-contract](adr-post-update-contract.md)), and on macOS launchd keeps running a job with the plist it loaded until the job is unloaded and loaded again. The definitions of a level may belong to a running service, which the update restarts onto the new version, or to a stopped one, which an update must not start (`REQ-update-030`) and which must run the new definition when next started (`REQ-update-009`).

Every peers plist sets `RunAtLoad` and `KeepAlive`, so loading a plist into launchd starts its job. On macOS `peers-broker stop` or `peers-relay stop` unloads the job (`launchctl bootout`), so a stopped service has no loaded definition at all. `peers update` runs in a terminal, outside every launchd job of peers, and is still running after the restarted services come up.

## Options Considered

### Restart with `launchctl kickstart -k`

Restart the loaded job in place after the plist is rewritten.

**Rejected**: `kickstart -k` restarts the job with the definition already loaded, so the rewritten `ProgramArguments` do not take effect while the update reports success.

### Run `launchctl bootstrap` without unloading the job

Load the rewritten plist over the loaded one.

**Rejected**: while the label is loaded, `bootstrap` does not replace it, and the old definition stays in force.

### Load every rewritten plist, also those of stopped services

After the rewrite, bootstrap each plist so that launchd holds the new definition of every installed service.

**Rejected**: with `RunAtLoad`, loading a stopped service's plist starts it, which an update must not do.

### Reload from a process detached from the job, after the service exits

The step that rewrites the plist starts a helper outside the job, which waits for the service to exit and then runs `bootout` and `bootstrap`.

**Rejected**: the reload happens after the command has stopped watching, so a failed `bootstrap` can be neither rolled back nor reported, and a process the service manager does not manage outlives the update. It serves only a caller that runs inside the job it reloads, which `peers update` does not.

### The updating process restarts running services by `bootout` and `bootstrap`; stopped services load at their next start

The post-update step only writes the plists. `peers update` restarts each service that was running by `launchctl bootout`, waiting until launchd reports the job unloaded, `launchctl enable` and `launchctl bootstrap`, which loads the rewritten plist. A stopped service's plist stays on disk unloaded and is loaded by its next `peers-broker start` or `peers-relay start`.

**Adopted**; see Decision.

## Decision

Adopt loading a rewritten plist only by restarting its service, from the process that runs `peers update`. A running service is restarted by `bootout` and `bootstrap`; a stopped service is not loaded and runs the new definition when `peers-broker start` or `peers-relay start` bootstraps it. A failed `bootstrap` during the update is a failure of the update and is rolled back, and the rollback loads the restored plist the same way.

## Consequences

On macOS the definition the service manager runs is always the one on disk for a running service, and an update never starts a stopped service.

**Costs accepted:**

- Between `bootout` and `bootstrap` the service is unloaded; when `bootstrap` fails and the rollback's `bootstrap` fails as well, the service stays unloaded, and the update reports it as not running.
- A stopped service's new definition is checked only when it is next started, not during the update; a definition launchd refuses shows up then, as a start failure.
- The update's success means "the rewritten plist is loaded" only for the services it restarted, unlike Linux, where systemd rereads every unit at once.

## Invalidation Conditions

launchd gains a way to reload a job's definition without stopping it, or to load a definition without starting a job marked `RunAtLoad`; or peers stops using launchd.
