# Workflow Reliability and Recovery

A logical task holds the DAG's execution state. Each claim creates a distinct
attempt in `workflow_task_attempts`. The attempt UUID is the ownership token,
including when the same worker reclaims the task. Worker IDs identify workers
in diagnostics and default to `hostname:pid`.

## Upgrade

Stop new workflow claims and let old workflow workers finish their current
tasks. Apply [migration 004](../../db/004_create_workflow_task_attempts.sql)
in one transaction. Its table lock and preflight check reject any `running`
workflow task before schema changes. An abandoned pre-upgrade `running` row
requires operator review and resolution while the old engine is quiescent.
Existing terminal and queued rows keep their status and no historical attempt
rows are invented. Resume workflow execution with the attempt-aware engine.

The migration stores `max_attempts` on each task and gives existing tasks a
budget of three. `save_workflow(..., max_attempts=3)` sets that budget for
each task in a new submission. The attempt table uses a composite foreign key,
unique positive attempt numbers within each task, and a partial unique index
for one `running` attempt per task. Checks cover terminal timestamps, lease
ordering, status, and failure diagnostics. An index over running leases
supports expiration discovery. [PostgreSQL partial indexes](https://www.postgresql.org/docs/17/indexes-partial.html)

## Claim and renew

`claim_next_task()` holds the queued task row lock while it checks the budget,
allocates the next attempt number and UUID, and records a running attempt and
task. A claim counts toward the budget even if its handler never starts. The
claim transaction commits before the handler is called.

`LeaseSettings(lease_seconds=30, heartbeat_seconds=5)` controls new attempt
leases and the worker heartbeat interval. `process_one_task()` runs renewal in
a dedicated thread through handler execution, artifact preparation where
applicable, and outcome reporting. Each `renew_lease(database_url,
workflow_id, task_id, attempt_id)` opens its own connection and extends the
original lease duration from the latest heartbeat. Renewal can keep the lease
alive while completion is waiting for the parent workflow lock. Once completion
holds the task and attempt locks, renewal may wait behind it and will observe
the committed result before checking whether it can renew. The worker stops
and joins the thread after outcome reporting returns or raises. A renewal
database error is logged and can retry at the next interval. A rejected renewal
stops renewal while the handler may continue.

## Authorization and lock ordering

A running attempt is authorized only when its UUID matches the task's active
attempt and `lease_expires_at` is strictly greater than the database time at
the guarded write. Equality counts as expired. Heartbeat, outcome, and recovery
sample `clock_timestamp()` after acquiring the relevant row locks. A completion
that passes this check while holding the locks can commit after the deadline.
An expired attempt cannot renew or report an outcome while it awaits recovery.
[PostgreSQL time functions](https://www.postgresql.org/docs/17/functions-datetime.html#FUNCTIONS-DATETIME-CURRENT)

| Operation | Row locks in acquisition order | Atomic effects |
|---|---|---|
| Claim | Queued task via `FOR UPDATE OF task SKIP LOCKED` | Insert attempt and mark task running. |
| Heartbeat | Running task, then matching attempt | Extend the valid attempt's lease. |
| Success | Workflow, running task, matching attempt | Finalize attempt and task, then release eligible dependents. |
| Failure or recovery | Workflow, running task, matching attempt | Finalize attempt and requeue the task or fail it and skip blocked descendants. |

Claims and heartbeats never acquire the workflow lock. Completion and recovery
take it first, with `FOR NO KEY UPDATE`. All these transactions use `READ
COMMITTED`. Separate statements after the workflow lock preserve fresh
snapshots for prerequisite checks. The lock serializes these transitions
within one workflow while different workflows can commit independently.
[PostgreSQL isolation](https://www.postgresql.org/docs/17/transaction-iso.html#XACT-READ-COMMITTED)

## Run recovery

Run recovery as a separate process with `DATABASE_URL` configured:

```bash
python -m workflow_cli recover --poll-seconds 2 --batch-size 100
```

`recover_expired_attempts(database_url, limit=100)` reads a bounded batch of candidates and commits each recovery in
its own transaction. It locks and rechecks each candidate, so another recovery
process, a heartbeat, or a completion can win between discovery and the
guarded write. The return value counts successful recoveries. A database error
propagates to the caller. The [runtime command](workflow-operations.md#run-recovery-independently)
logs connection failures and polls again after the configured delay.

## Retries and diagnostics

An expired lease and `RetryableTaskError` are retryable. Unavailable operations
remain queued without taking an attempt. `PermanentTaskError` such as invalid
operation configuration and unexpected handler exceptions are permanent. Retries become queued immediately within
budget and leave descendants blocked. Exhaustion fails the task and skips
blocked descendants transitively. Independent branches continue. A workflow
with attempt history stays `running` while awaiting a retry. A workflow is
terminal only after its remaining tasks finish.

Each attempt records worker identity, attempt number, claim time, latest
heartbeat, lease deadline, terminal timestamp, and outcome. Failure records
include a classification and a bounded engine-generated description. Detailed
exceptions go to worker logs with workflow, task, and attempt IDs. A database
error while recording an outcome propagates separately from handler failure.

## Guarantees and remaining risks

The engine grants exclusive database authorization to one still-valid attempt
at a time. Expiration can permit a new attempt while the previous callable is
still running. Delivery follows an at-least-once retry model within a finite
budget. The same operation may run multiple times, and repeated crashes before
handler entry can exhaust the budget without a handler running. Exactly-once
execution and exactly-once external side effects require additional guarantees.

Recovery handles abandonment when renewals stop. A hung handler with a healthy
heartbeat can retain its lease. A suspended process or a handler that keeps
Python's interpreter lock can miss heartbeats. Handler timeouts and forced
termination are separate concerns. Filesystem effects are outside the lease
transaction. The [artifact publication protocol](workflow-artifacts.md#authorized-publication)
isolates each attempt's files and ties official metadata to the same guarded
transaction as success. A separate [offline report](workflow-artifacts.md#offline-orphan-cleanup)
supports cleanup after workers have stopped.
