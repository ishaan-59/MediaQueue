# Running Workflow Workers

Run the workflow engine independently of FastAPI. Set `DATABASE_URL` to the
workflow database and apply migrations through `006` for CLI execution.
Apply `001`, `002`, and `007` as well for the HTTP compatibility routes.
Apply `008` for durable queue timing and performance reports. [Performance runbook](performance-instrumentation.md)
`python -m worker` drains old standalone thumbnail jobs and exits when the
historical queue is empty. [API cutover and compatibility](workflow-api.md#compatibility-and-upgrade)

## Upgrade and bind storage

Stop and drain old workflow workers before upgrading. Migration `006` creates
an unbound storage catalog and adds task identifier and transition guards. It
preserves existing rows, including attempts and artifact references. The new
identifier rules apply to new definitions and identifier changes. Existing
identifiers that the older structural loader accepted remain readable and
claimable with a matching legacy handler.

With artifact writers stopped, bind the existing managed root before starting
new artifact workers, registering sources, or retrieving artifacts:

```bash
python -m workflow_cli bind-storage --storage-root data/workflow-demo
```

Use the actual existing root when upgrading a catalog that contains artifacts.
Binding verifies registered sources and official outputs for presence and byte
size. If a file is missing or inconsistent, restore or reconcile it before
retrying the bind. The schema's UUID is recorded in a marker at the configured
canonical root. A different path, missing or foreign marker, or unbound
catalog fails before an artifact claim. Use one shared physical managed root
at the bound path for the workers and readers of that catalog. Treat the
marker as part of the store during backup or restore, and avoid running
workers against independent copies. This check detects configuration mistakes
in the local deployment. It cannot establish that two machines mount the same
physical files. Storage relocation needs a planned offline migration.

## Start a worker

An operator supplies a trusted `module:attribute` that exports a registry
mapping or a zero-argument factory returning one. Factories run during startup,
before polling or claims. The synthetic demo registry can run artifact tasks in
a dedicated demo database:

```bash
python -m workflow_cli worker --queue artifact \
  --registry examples.artifact_workflow:OPERATIONS \
  --storage-root data/workflow-demo --worker-id artifact-1 \
  --lease-seconds 30 --heartbeat-seconds 5 --poll-seconds 2
```

For production media operations, start the artifact worker with the validated
registry factory and the catalog's bound root.

```bash
python -m workflow_cli worker --queue artifact \
  --registry media.operations:create_operations \
  --storage-root data/media-demo --worker-id media-1
```

The factory preflights FFmpeg and FFprobe. Use
`python -m workflow_cli unavailable --queue artifact --registry media.operations:create_operations`
to inspect unmatched media contracts against a preflighted registry. See
[Production Media Operations](media-operations.md) to configure the tools,
register a source, submit a workflow, and read artifact and attempt details.

For a control worker, supply a mapping of operation names to callables such
as `HANDLERS = {"record": print}` in a trusted `local_ops.py` module and run
`python -m workflow_cli worker --queue control --registry local_ops:HANDLERS`.
Control handlers receive a `ClaimedTask`. Artifact handlers receive an
`ArtifactContext`. Worker registries may support disjoint operations or
different revisions. Capability checks happen before ownership is granted.

`--once` attempts a single claim. In continuous mode the worker drains
compatible work and waits `--poll-seconds` when idle. SIGINT and SIGTERM stop
the polling loop from starting another claim. A claim already in progress can
finish, and its heartbeat stays active through outcome reporting. An idle
worker exits when its current polling interval ends. Abrupt termination can
leave an attempt running until its lease expires and recovery runs. A real
FFmpeg encode has been observed to continue following abrupt worker death.
Verify writer quiescence separately before handling abandoned attempt files.
A handler that hangs and continues renewing requires operator intervention.
[Concurrent media and failure experiments](media-workflow-verification.md#fault-and-shutdown-checkpoints)

## Run recovery independently

Run recovery in a separate process, even when every execution worker is busy:

```bash
python -m workflow_cli recover --poll-seconds 2 --batch-size 100
```

Use `--once` to run one batch. Claim, outcome, and recovery events log the
workflow, task, and attempt IDs. In continuous mode a PostgreSQL connection
failure is logged and polling resumes after the configured delay. Application
and schema errors surface to the operator. An uncertain outcome is reconciled
against PostgreSQL state before any file movement or cleanup.

## Inspect blocked configuration and storage

```bash
python -m workflow_cli unavailable --queue artifact --registry examples.artifact_workflow:OPERATIONS
python -m workflow_cli reconcile --storage-root data/workflow-demo
```

The first command shows queued tasks that the supplied registry cannot claim,
including pinned revisions and fingerprints for artifact work. It describes the
registry you supplied. Worker presence and liveness are separate concerns. The
second command reports registered and unregistered sources, interrupted source
copies, missing or inconsistent official files, and orphan attempt directories.
Both commands are read-only. Follow the
[offline cleanup procedure](workflow-artifacts.md#offline-orphan-cleanup) before moving candidate files.
