# Keep slow, covered end-to-end tests out of the gate in a full tier

## Context

`make check` runs three end-to-end packages locally: `test/e2e` on the critical path at 46–54 minutes, and `test/e2e/relayreg` and `test/e2e/system` at 20–27 minutes each in parallel with it. CI runs them per shard with `make e2e` and never runs `make check`. A necessity analysis found 75 of the 432 top-level tests slow and weak in the gate: 23 `TestInfra*` fixture self-checks that no requirement cites, 42 `system` tests most of which have a unit or in-gate counterpart, 5 `relayreg` tests and 5 other `e2e` tests. None of the 75 caught a product defect in the project's history; the tests that did are all kept or sped up. Removing the 75 from the gate cuts its critical path by their share while CI keeps running them.

CI runs `make e2e` per shard for the newest push to main and to every pull request, a run of an older push being cancelled when a newer one starts, so a test removed from `make check` still runs on every tree that main reaches last. `make check` runs the gate tier by default and runs every test when `E2E_TIER` is `full`, as does a plain `make e2e`. A full-tier test keeps its shard assignment, so CI's shard runs and `ci.yml` are unchanged.

The full tier is a separate list beside the shard table. A check of the list against the packages and the shard table rejects a malformed or duplicate line, a package outside `./test/e2e/...`, a test name that is not a top-level test of its package, a name another package under `./test/e2e/...` also declares, and a shard whose selected tests are all full-tier. Only the architect moves a test into or out of the full tier, from the necessity analysis, and nobody moves a full-tier test back into the gate or skips it to make main green without the architect. When a full-tier test fails on main, the main-CI watch files a Bug issue and dispatches a top-priority fix.

## Options Considered

### Move the gate to CI

Let CI run the whole gate and have the merge train and developers rely on the CI result.

**Rejected**: this record rejects removing the three packages from the local gate, because a developer still runs that local gate before sending a change for review. Where the merge train's own gate runs is a separate decision, recorded in [ADR-merge-train-gate-on-pull-request-ci](adr-merge-train-gate-on-pull-request-ci.md): as CI on a pull request per segment.

### Delete the 75 tests

Remove the slow tests and keep the faster ones.

**Rejected**: the tests still prove behaviour that unit tests do not, on real containers and service managers. Deleting them removes the only end-to-end evidence for several requirements rather than moving it off the critical path.

### Keep every test in the gate

Run the full set on every segment as before.

**Rejected**: the gate stays 46–54 minutes on its critical path, most of it in tests that caught no defect and that CI already runs.

### List a full tier beside the shard table that the gate skips

Keep every test, leave each assigned to its shard, and list the slow, low-yield ones in a separate full-tier list that `make check` skips and CI runs.

**Adopted** — see Decision.

## Decision

Adopt a full tier of end-to-end tests beside the shard table: `make check` skips the tests in the full tier, and CI on main runs them.

A full-tier failure on main is a broken main.

## Consequences

The gate's critical path drops by the full-tier share. The measured full-tier tests sum to 17.5 minutes, 9.3 minutes of them measured across ten or more gate logs; the per-package estimates bound the cut at about 4 minutes of serial `e2e` and 6 minutes of parallel `e2e` (both upper bounds from the truncation values) and about 3.6 minutes of `system`. CI still runs every test, so a regression the full tier would catch is still caught before a release.

**Costs accepted:**

- Seven requirements lose all of their in-gate end-to-end evidence and are proved on CI only: REQ-broker-config-046, -047, -048, -070, REQ-relay-050, -081 and REQ-update-003. Each keeps a unit or in-gate test where the analysis found one, but that test proves less than the end-to-end test it replaces.
- A defect that only a full-tier test catches passes a developer's local `make check`, which skips the full tier, but the segment's pull request CI runs the full tier before the segment lands, so the defect stops the segment there rather than reaching main.
- A new end-to-end test is weighed twice, for its shard and for the full tier; until the architect moves it to the full tier, it runs in the gate.
- The gate stops being the complete end-to-end suite: a change that breaks only a full-tier test passes the gate and is caught on main instead.

## Invalidation Conditions

If CI stops running `make e2e` per shard on pushes to main, a full-tier failure no longer surfaces after landing. If a full-tier test on main catches a defect the gate should have stopped, keeping that test out of the gate no longer holds.
