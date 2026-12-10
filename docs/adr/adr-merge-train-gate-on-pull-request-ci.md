# Run the merge train's gate as CI on a pull request per segment

## Context

The merge train ran `make check` on the host that runs the train, with the job counts raised on its own command line to what that host fits, because GitHub-hosted runners could not carry a CI run for every segment. Several local gates ran in parallel on one host and contended with each other and with other work there: the host's load reached levels that disturbed every process on it, and a full root filesystem stopped a round. A local run also uses the developer's environment, which differs from CI's, and its macOS checks need a separate draft pull request.

Self-hosted runners now exist beside the GitHub-hosted ones, Linux pods and macOS virtual machines, selected by repository variables.

## Options Considered

### Keep the local `make check` gate

The train keeps running `make check` on its host, with the job counts raised to what the host fits.

**Rejected**: parallel gates contend on one host, as Context describes, and the gate runs in an environment that differs from CI's. The macOS checks still need a separate draft pull request, so a local gate is not the whole gate.

### Run the gate in CI only after landing

Main is fast-forwarded to the segment's tip, and CI runs the gate on main afterwards.

**Rejected**: a defect reaches main, which is what the train exists to prevent; a failure then costs a fix on main and a new segment instead of a rejected segment.

### Run the gate as CI on a pull request per segment

Each segment is pushed to origin as a train branch with a draft pull request to main, and the pull request's CI run on the segment's tip is its gate.

**Adopted** — see Decision.

## Decision

Adopt a CI run on a pull request per segment as the merge train's gate: a segment is a train branch stacked on the previous segment's tip and pushed to origin with a draft pull request to main; the CI run of that pull request on the segment's tip, every job of the CI workflow included, the macOS jobs among them, is the segment's gate. The segment lands by fast-forwarding main to that tip once its run has passed, and its train branch is deleted. Train branches carry no commit of their own beyond the units they stack.

An urgent change, such as the fix of a broken main, goes through a pull request as well: it boards at the front of the train and lands once its pull request's CI run has passed on its tip.

Locally, a unit runs the gates that cover what it changes before it is sent for review, as the `## Checks` section of `CLAUDE.md` says; `make check` stays the full local gate.

## Consequences

The gate is the same run CI makes for main, the macOS jobs included, so the macOS checks no longer need a separate condition. Segment branches are pushed to the public repository.

**Costs accepted:**

- Train throughput is bounded by CI capacity. GitHub-hosted runners carry about one CI run at a time, with 20 concurrent jobs and 5 macOS jobs; the self-hosted runners carry as many runs as their maximum runner counts allow.
- Every segment's branch and draft pull request are public until the branch is deleted at landing.
- A CI outage or a queued backlog stops the train, where a local gate stopped only when the train's own host failed.

## Invalidation Conditions

CI capacity falls below one segment run for every segment the train must land in a working day, or CI and local results diverge so that a CI pass no longer predicts main's health.
