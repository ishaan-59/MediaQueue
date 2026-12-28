# ADR 002: Workflow Attempt Ownership

## Status

Implemented in Milestone 4.

## Decision

Persist a new attempt for every claim. A UUID identifies the active execution
and a partial unique index permits one running attempt per task. Use a fixed
budget on each logical task, and measure lease validity with the PostgreSQL
clock after acquiring locks. Serialize dependency-changing operations through
the parent workflow lock inherited from the deterministic engine.

## Rationale and trade-offs

- A mutable lease on the task alone would require separate history to explain
  retries and would need a fresh ownership token for each claim. Attempt rows
  capture both authorization and history. A current-attempt pointer would
  duplicate the active-row invariant and add another write on each transition.
- Per-worker retry limits could disagree after a reclaim. Persisting the budget
  at submission makes retries consistent across workers and recovery processes.
- Task and attempt locks suffice for claims and heartbeats. Outcome and recovery
  transitions also take the workflow lock to preserve fan-in correctness. Wide
  workflows with fast tasks can contend on that parent row.
- Immediate retries make the initial policy easy to reason about and can group
  several failures close together during a sustained outage. The fixed budget
  limits the number of attempts. Persisted history can inform a backoff policy
  later.
- Lease fencing governs database state. Attempt-specific file isolation and
  artifact publication require their own policy because a timed-out handler can
  keep running.

See the [workflow reliability design](../architecture/workflow-reliability.md)
for migration, locking, and operation details.
