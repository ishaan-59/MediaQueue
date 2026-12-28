# Workflow Artifacts and Semantic Validation

## Definitions and contracts

`workflow.py` still validates graph shape. An artifact workflow supplies
`TaskSpec` definitions with an operation ID, parameters, named inputs, and
optional `control_dependencies`. Each input is a `SourceRef(artifact_id)` or
a `TaskOutputRef(task_id, output_name)`. Task-output references are relative to
the submitted workflow. Two outputs of the same type are selected by their
task and output names.

`OperationContract` declares the operation ID and revision, required input slots
and their accepted type labels, required outputs and their type labels, and
parameter rules. `Parameter` supports string, integer, number, boolean, object,
and array types, optional parameters, and inclusive numeric bounds. A contract
can require strict ordering between pairs of required numeric parameters.
Parameters are immutable, JSON-compatible values with UTF-8 strings, finite numbers,
signed 64-bit integers, and bounded nesting. Declarations use lowercase slot
names of up to 64 characters.

`validate_workflow(tasks, contracts, source_types)` checks explicit control
edges before deduplication. Every upstream output binding contributes a
mandatory execution edge. The effective DAG is the union, validated with the
existing graph logic. Semantic validation then checks operation support, the
exact input slots, parameter rules, source registrations, output names, and
artifact type compatibility. Validation never runs handlers. Type labels are
declarations. The storage layer verifies the managed path, regular-file status,
and byte size. Production media handlers inspect codecs, stream configuration,
and output properties during execution. See [Production Media Operations](media-operations.md).

## Persistence and compatibility

`save_artifact_workflow(database_url, tasks, contracts, max_attempts=3)` commits
the validated graph and metadata together. `load_artifact_workflow()` returns
the artifact specifications in task declaration order. As with control-only
workflows, dependency lists are reconstructed in prerequisite-task declaration
order. `load_workflow()` returns the effective DAG for either mode.

| Schema addition | Responsibility |
|---|---|
| `workflows.artifact_aware` | Keeps artifact-aware claims and completion separate from control-only work. |
| `workflow_dependencies.is_control` | Marks explicitly declared control edges on the same row that carries the effective dependency. |
| `source_artifacts` | Holds registered source UUIDs, declared types, managed keys, and sizes. |
| `workflow_artifact_tasks` | Holds parameters and the saved contract revision and fingerprint. |
| `workflow_output_specs` | Holds the immutable named outputs and their declared types. |
| `workflow_input_bindings` | Binds each named input to a source or to a same-workflow output declaration and its effective DAG edge. |
| `workflow_published_artifacts` | Holds one official record per logical task output with the scoped attempt, managed key, size, and publication time. The output declaration supplies its type. |
| `artifact_storage_config` | Binds this catalog's UUID to one canonical local storage root. |

The composite output, edge, and attempt foreign keys prevent mixing workflow
or task ownership. A task transition to `succeeded` in the artifact queue also
requires a succeeded attempt with every declared output in the ledger.
Storage keys are unique and constrained to the generated form.
[PostgreSQL foreign keys](https://www.postgresql.org/docs/17/ddl-constraints.html#DDL-CONSTRAINTS-FK)

### Contract revision policy

Claiming checks the worker's exact operation ID, revision, and contract
fingerprint before granting ownership. A missing or incompatible registration
leaves the task queued for another worker. The fingerprint covers declared
input types, output names and types, parameter rules, and any declared strict
parameter order. Handler behavior and external tool semantics follow the
revision policy.

- Bump the revision for changes to inputs, outputs, or validation rules, even
  when the change looks additive. The declared fingerprint must match the
  particular definition being executed.
- Bump the revision when the behavior of an omitted parameter changes. A
  handler-supplied default is part of the operation's effective semantics even
  though defaults are not supplied by the contract layer.
- Bump the revision for semantic changes and incompatible handler or tool
  changes. Keep a compatible worker available for queued work pinned to the old
  revision, or explicitly resubmit it under a new contract.
- A compatible implementation fix may retain the revision if it preserves the
  accepted inputs, defaults, promised output semantics, and failure behavior.
  There is no automatic compatibility inference from Python source changes.

Migration `005` preserves control-only workflows, including their existing
states and attempt histories. Migration `006` adds storage binding and state
guards without changing workflow mode or attempt ownership. Follow the
[upgrade runbook](workflow-operations.md#upgrade-and-bind-storage) before
resuming artifact work. Migration `007` adds aliases for uploads and
compatibility thumbnail workflows. New HTTP requests use managed storage,
and historical files remain available through the compatibility routes.
[Workflow API and cutover](workflow-api.md#compatibility-and-upgrade)

## Source registration and storage layout

Bind the catalog to the trusted local storage root before registration or
claiming. All artifact workers, readers, and cleanup operators for that
catalog must use the same physical files at the bound path. `register_source_artifact(db,
storage, stream, artifact_type)` accepts caller-opened binary data. It creates
a new managed copy and registers a stable UUID. It does not accept a filesystem
path from a workflow or depend on the lifetime of the original upload. Keep the
managed source copy immutable while workflows reference it.

```text
<storage root>/
  .mediaqueue-namespace
  sources/<source UUID hex>
  staging/<workflow UUID hex>/<attempt UUID hex>/<output name>
  published/<workflow UUID hex>/<attempt UUID hex>/<output name>
```

`process_one_artifact_task(db, storage, operations)` claims from the artifact
queue. Its `ArtifactOperation` pairs a contract with a trusted handler. The
handler receives an `ArtifactContext` with the claim and attempt identity,
immutable parameters, explicit resolved inputs, and an exclusive staging
directory. It writes to `context.output_path(name)`, closes all outputs, and
returns the iterable of output names. Unreported files in staging are scratch
files and never become artifacts. Control-only workers continue to use
`process_one_task()` and receive the original `ClaimedTask` argument.

The engine uses directory-relative, no-follow opens below the trusted root.
User task IDs are never path components. Regular-file checks reject symlinks,
directories, special files, and hard-linked inputs and outputs. Managed sources
and prepared output files are read-only by default. Directory separation and
read-only file modes protect ordinary application use. Handlers share the OS
identity of the worker and must treat inputs and the managed publication area
as read-only. [Python directory-relative file operations](https://docs.python.org/3.12/library/os.html#files-and-directories)

## Authorized publication

The heartbeat stays active through input resolution, handler execution,
preparation, and outcome reporting. The engine validates the complete output
list, copies closed staging files into new inodes via temporary files, flushes
those files, and installs their names with an exclusive link operation. A
lingering open staging descriptor still points to the original inode. Copying
and file validation happen before completion takes its row locks.

Completion locks the workflow, task, and attempt in that order. It checks the
attempt UUID and current lease with the database clock, verifies the prepared
metadata exactly matches the saved output names, and inserts the official
artifact rows. It then finalizes the attempt, marks the task succeeded, and
releases dependents in the same transaction. Output-free `complete_task()`
is limited to control-only workflows. `complete_artifact_task()` is the
low-level completion call for a claim and its already-prepared files. The
worker loop performs these steps on behalf of handlers.

Downstream tasks look up the official named outputs of succeeded attempts and
resolve their managed paths. A missing file, byte-size mismatch, unresolved
binding, or other storage invariant failure is a permanent input failure.
Database errors while storing or resolving metadata propagate to the worker
caller. A reported `RetryableTaskError` can retry with a new attempt and
fresh staging. An old attempt can continue writing in its own staging area,
while its expired or superseded token prevents publication or dependent release.

The database ledger determines official ownership. File data is synced before
metadata commits. Managed directory entries and new directory links are also
synced where the filesystem supports directory `fsync`. Unsupported directory
sync is logged. Other sync failures stop publication before the ledger commits.
Files stay in place through process crashes, database rollback, and uncertain
commit outcomes so an operator can reconcile against the ledger. An OS crash
or power loss can still expose storage-specific durability gaps, particularly
where directory sync is unavailable. Database and filesystem backups and
restore need coordination. Physical storage failure and same-size content
corruption require separate protection.
[File and directory synchronization](https://man7.org/linux/man-pages/man2/fsync.2.html)

## Offline orphan cleanup

`report_orphans(db, storage)` is read-only. It reports managed staging dirs for
terminal attempts and publication dirs for terminal attempts with zero official
rows. It excludes all still-running attempts, including those past their lease
deadline, and any published directory containing an authoritative record.
`reconcile_artifact_storage(db, storage)` adds registered sources, valid
unregistered source names, interrupted source-copy files, and missing or
inconsistent registered sources and official publications. It takes a
read-only database snapshot and then checks the local tree. In-flight
registrations can look unregistered in an online report. Unrecognized paths
and unsafe entries are never cleanup recommendations.

1. Stop artifact claims, recovery, and source registrations. Verify all current
   and stale handler processes have exited or stopped writing. A lease deadline
   or elapsed grace period alone gives no proof that a writer stopped.
2. Reconcile uncertain commits against the authoritative PostgreSQL primary.
   Keep any file with an official artifact or registered source row. If the
   primary cannot be queried, postpone cleanup. Run the report again after
   confirming the engine is quiescent.
3. Inspect the exact returned attempt directories and safe unregistered or
   partial source files. Move only confirmed candidates to an operator-controlled
   quarantine outside the managed tree. Skip unknown or symlink paths and retain
   missing or inconsistent registered metadata for repair. Keep a record of
   what was moved and review it before purging. Resume workers against the
   original managed root after the offline procedure.

## Synthetic demonstration

Use a dedicated demo database with migrations `003` through `006` applied and
set `DATABASE_URL` to that database. From the repository root:

```bash
python -m examples.artifact_workflow --storage-root data/workflow-demo
```

Two workers read a registered text source and publish separate uppercase and
lowercase artifacts. The uppercase task reports one transient failure by
default and publishes on its second attempt. A fan-in task binds both named
outputs and retrieves the final result `MEDIAQUEUE | mediaqueue`. Pass
`--no-retry` to run each task once. The example prints the workflow status and
official artifact path.
