# ADR 004: Worker Admission and Storage Binding

## Status

Implemented in Milestone 5.1.

## Decision

- Filter queued work by the worker's local capabilities in the claim query,
  before PostgreSQL grants ownership. Control workers match operation IDs.
  Artifact workers match the operation ID, revision, and declared contract
  fingerprint. `report_unavailable_tasks()` applies the same predicate without
  taking ownership. Capabilities are supplied by each worker call.
- Give each database schema an artifact catalog UUID. Bind it offline to one
  canonical local path, and record the same UUID in an exclusive file marker in
  that directory. Require both checks before claiming artifact work or using
  the official storage catalog.
- Keep heartbeat renewal active during outcome reporting. Completion still
  uses workflow → task → attempt locks, while renewal needs only task → attempt.
  The lease is verified after those locks at the existing authorization point.

## Alternatives and trade-offs

- Capability rejection after claim burned retry allowance and could fail an
  otherwise valid workflow. A database worker registry could track process
  liveness, but introduces service discovery and stale registration concerns.
  The current admission query and diagnostics work from configured registries.
- A root path alone cannot detect a directory replacement or identify two
  catalogs accidentally sharing a path. A file marker alone could be cloned
  into another local root. Verifying both catches those configuration errors
  and supports isolated catalogs. Restoring or relocating storage remains an
  offline operational decision.
- Stopping the heartbeat before database completion made lease loss possible
  while waiting on a healthy workflow's lock. Continuing it through reporting
  keeps ordinary lock contention from causing that lapse. Once completion
  acquires the task lock, its lease check remains authoritative and renewal can
  wait behind that write. The worker joins its heartbeat after the outcome
  returns or raises.

See the [operational runbook](../architecture/workflow-operations.md) and
[technical debt register](../architecture/technical-debt.md).
