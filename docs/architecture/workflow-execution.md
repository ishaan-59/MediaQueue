# Workflow Execution

The workflow engine runs persisted DAGs through Python callables backed by PostgreSQL.
The existing thumbnail worker continues to process standalone jobs. Workflow
definitions and structural validation are in `workflow.py`, graph persistence
is in `workflow_store.py`, and runtime state changes and dispatch are in
`workflow_engine.py`. [Reliability and recovery](workflow-reliability.md)
describes execution attempts, heartbeats, and the recovery process.
[Workflow artifacts](workflow-artifacts.md) covers the separate artifact queue,
operation contracts, and attempt-scoped files.

## Python interface

```python
import os

from workflow import Task, Workflow
from workflow_engine import get_workflow_status, process_one_task
from workflow_store import save_workflow


def record(task):
    print(task.workflow_id, task.task_id)


database_url = os.environ["DATABASE_URL"]
workflow_id = save_workflow(database_url, Workflow([
    Task("first", "record"),
    Task("second", "record", ("first",)),
]))

while process_one_task(database_url, {"record": record}) is not None:
    pass

print(get_workflow_status(database_url, workflow_id))
```

Use this example with a dedicated database containing demo workflows. A worker
claims only operations in its registry. Different workers can serve the same
queue with different registries.

- `claim_next_task(database_url, *, operations, worker_id=None, settings=LeaseSettings())`
  returns a `ClaimedTask` with a workflow UUID, task ID, operation, attempt UUID,
  attempt number, and worker identity, or `None` if there is no claimable work.
- `claim_next_artifact_task(database_url, storage, operations, ...)` requires a
  bound root and a registry of `ArtifactOperation` entries. It claims only a
  matching operation ID, contract revision, and fingerprint.
- `process_one_task(database_url, handlers)` claims and runs one task, records
  the outcome if ownership is valid, and returns the claimed task. It accepts
  the same worker options as the claim function. Several worker loops can call
  it concurrently. `None` signals a temporarily idle queue.
- `complete_task(database_url, workflow_id, task_id, attempt_id)` and
  `fail_task(database_url, workflow_id, task_id, attempt_id, *, failure_kind=...)`
  require an authorized attempt. `True` means a change committed and `False`
  means the attempt was ineligible to report an outcome. Success through
  `complete_task()` is limited to the control-only queue.
- `get_workflow_status(database_url, workflow_id)` derives a `WorkflowStatus`
  from one database snapshot and returns `None` for an unknown workflow ID.
- `report_unavailable_tasks()` returns queued tasks unmatched by the supplied
  registry and their pinned contract information. This diagnostic describes
  configured capabilities. It does not track which processes are live.

## Claim transaction

The engine filters capabilities before selecting a queued candidate with
`FOR UPDATE OF task SKIP LOCKED`. It rechecks the attempt budget, inserts the leased attempt, and updates the task
to `running` within one transaction. Ordering starts with workflow creation
time, then workflow UUID and task ID as tie breakers.
Locked tasks can be passed over, so this is a best-effort policy. Task
declaration order remains graph metadata. The transaction commits and its
connection closes before the handler runs. Independent tasks in the same
workflow can therefore run concurrently. [PostgreSQL locking clause](https://www.postgresql.org/docs/17/sql-select.html#SQL-FOR-UPDATE-SHARE)

## Completion transaction

Success, failure, and recovery use `READ COMMITTED`. Transactions lock the
workflow, task, and attempt in that order, then read the current database time
and verify the lease. The attempt outcome, task update, and any dependency
updates commit together. Operations run outside this transaction.

On success, the reverse edge index finds direct dependents. For each blocked
dependent, a `NOT EXISTS` query checks for any prerequisite whose stored state
differs from `succeeded`. If none exists, the dependent is queued. When two
prerequisites complete concurrently, the second transaction waits for the
parent lock. Its later SQL statements take fresh snapshots, so it observes
the first commit and can queue their shared dependent. Other workflows use
different parent rows. [PostgreSQL isolation](https://www.postgresql.org/docs/17/transaction-iso.html#XACT-READ-COMMITTED)

On permanent failure, a recursive query follows edges to all descendants.
`UNION` deduplicates nodes reached by multiple paths through the DAG. The
update skips blocked descendants and preserves all rows. Independent tasks
keep their current state and can continue through completion.

Registered handlers are trusted Python code supplied by the worker. A workflow
operation ID selects a mapping entry. `RetryableTaskError` permits retries
within the persisted budget. Other handler exceptions are permanent failures.
An unavailable capability leaves work queued without consuming an attempt.
Database errors while claiming or recording an outcome propagate to the caller.

## Derived workflow status

| Status | Task states |
|---|---|
| `pending` | Every task is `queued` or `blocked` and there is no attempt history. |
| `running` | A task has started or finished and work remains `queued`, `blocked`, or `running`. This includes waiting for a retry and workflows with a failed branch and active independent work. |
| `succeeded` | Every task succeeded. |
| `failed` | All tasks are terminal and at least one failed or was skipped. |

Waiting for a compatible worker leaves a never-started workflow `pending` and
a previously started workflow `running`. Use the registry diagnostic to
distinguish that configuration problem from ordinary queue waiting.

## Trade-offs and remaining questions

The workflow-row lock serializes completion within each workflow. This keeps
the fan-in check simple, at the cost of contention in wide workflows with many
short tasks. Relational readiness queries use the existing edge indexes and
keep task states as the source of truth. Dependency counters could reduce
readiness-query costs if measurements justify them. They would need guarded
updates and a way to reconcile counters with persisted task states. Claim-query
indexing can likewise be evaluated against a representative queue history.

Run the [recovery callable](workflow-reliability.md#run-recovery) independently
to recover attempts abandoned after a committed claim. Handler side effects
occur outside the database transaction. The [publication protocol](workflow-artifacts.md#authorized-publication)
uses isolated files and lease-fenced metadata to protect official outputs.
