# Workflow Representation and Structural Validation

## Scope

Milestone 1 introduces a deterministic, in-memory representation of a media
workflow. It is independent of FastAPI, PostgreSQL, FFmpeg, workers, and any AI
planning layer. It does not schedule or execute tasks.

The implementation lives in `workflow.py` and contains:

- `Task`, an immutable logical task definition.
- `Workflow`, a validated collection of tasks forming a directed acyclic graph.
- `WorkflowValidationError`, raised when the graph is structurally invalid.

An operation is currently an opaque identifier. Whether an operation is
supported and whether its inputs and parameters are valid are semantic concerns
for a later operation-contract layer.

## Representation

Each task declares its direct prerequisite task IDs. `Workflow` derives two
in-memory adjacency lists:

- task ID -> declared prerequisite IDs;
- task ID -> direct dependent IDs.

The first supports topological analysis and prerequisite queries. The second
supports efficient downstream traversal without repeatedly scanning every task.
Tuples and read-only mappings provide task lookup and adjacency without
exposing mutable collections. Frozen workflow fields protect the already
validated graph from accidental reassignment.

Cycle detection and topological ordering use the standard-library
`graphlib.TopologicalSorter`.

## Structural Rules and Assumptions

A workflow is accepted only when all of the following are true:

1. It contains at least one task.
2. Every entry is a `Task`.
3. Every task has a unique, non-blank string ID.
4. Every task has a non-blank string operation identifier.
5. Every dependency is a non-blank string referencing a task in the workflow.
6. A task does not depend on itself.
7. A task does not declare the same dependency more than once.
8. The complete dependency graph is acyclic.

Empty workflows are rejected because there is no executable work and accepting
one could hide an invalid generated plan. This can be revisited if draft
workflows need to exist before tasks are added.

Duplicate dependency declarations are rejected instead of silently deduplicated.
They have no additional graph meaning, usually indicate a producer error, and
would conflict with a likely future uniqueness constraint on persisted edges.

Disconnected components are valid. They may represent independent branches and
all of their root tasks are reported. The task declaration order is retained for
query results; `topological_order()` returns a valid ordering for that declared
graph, not a priority or scheduling policy.

## Query API

After successful construction, a workflow provides:

- `tasks`: immutable tasks in declaration order;
- `root_task_ids`: IDs of tasks with no prerequisites;
- `topological_order()`: one valid prerequisite-first ordering;
- `prerequisites(task_id)`: direct prerequisite IDs;
- `dependents(task_id)`: direct dependent IDs;
- `task(task_id)`: the immutable task definition.

The graph exposes direct prerequisite and dependent queries. The
[execution engine](workflow-execution.md) uses persisted edges for readiness
and traverses descendants for permanent failure propagation.

## PostgreSQL Persistence

Milestone 2 stores workflow graphs as rows in `workflows`, `workflow_tasks`,
and `workflow_dependencies`. `save_workflow(database_url, workflow)` takes a
validated `Workflow` and returns its UUID after committing all rows in one
transaction. Root task rows start as `queued` and other task rows start as
`blocked`.

`load_workflow(database_url, workflow_id)` returns a structural `Workflow` or
`None` for an unknown ID. Task declaration order is stored explicitly, and
prerequisite lists are rebuilt in prerequisite-task declaration order. The
original ordering of each prerequisite list can differ after a round trip.
Dependencies represent unordered execution relationships. Use named artifact
bindings whenever input selection matters.

The edge table uses workflow-scoped foreign keys and indexes for traversal in
both directions. Graph-wide rules such as acyclicity and non-emptiness are
enforced through the validated Python creation path. The persisted graph is
fixed through the Python API after submission.

New persisted task IDs must be nonblank and at most 256 UTF-8 bytes. Operation
IDs use the same portable identifier grammar as artifact contracts. Migration
`006` guards new or changed identifiers and illegal status changes. Legacy
identifier values remain stored and can still be loaded and executed under a
matching capability. Python owns graph-wide validation, Unicode string
validation, and contract parameter rules. PostgreSQL guards uniqueness, scoped
foreign keys, per-row state transitions, and output ledger completeness.

The artifact-aware definition layer reuses this DAG. Its [semantic validator](workflow-artifacts.md#definitions-and-contracts)
merges explicit control edges with prerequisites inferred from named output
bindings and validates both the resulting graph and operation contracts.

## Deferred Questions

- Should a future workflow format support optional dependencies? This milestone
  treats every declared dependency as mandatory.
- What stable ordering, if any, should be promised between simultaneously ready
  tasks? Declaration order currently aids repeatable tests but is not a
  scheduling priority.

Those decisions affect later persistence, semantic validation, and scheduling
contracts, so this milestone does not make them permanent.
