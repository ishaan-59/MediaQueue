# ADR 003: Explicit Artifact Bindings and Lease-Fenced Publication

## Status

Implemented in Milestone 5 for local synthetic handlers.

## Decision

Treat a named upstream output reference as a mandatory execution prerequisite.
Use the existing relational edge rows for the union with explicit control
dependencies. Bind each input to a source UUID or an output declaration in the
same workflow. Pin the task's submitted operation contract by revision and
fingerprint.

Separate writable staging from prepared publication files. A workflow attempt
copies its reported files to new attempt-scoped inodes before the completion
transaction. PostgreSQL inserts the official artifact records and commits task
success and dependent release under the same attempt lease. Only those records
make a file discoverable to downstream tasks.

## Consequences

- Input selection remains explicit when several upstream tasks produce the
  same type. A data binding and an explicit control edge can coexist without
  declaring the dependency twice. Contract changes can be detected when an
  existing definition is picked up by a different worker deployment.
- Copying costs additional disk space and I/O. A rename would preserve the
  staged inode, including any writable descriptors still held by the handler.
  Copying before database authorization keeps that I/O outside completion locks.
- A failed transaction can leave complete files without database metadata.
  The database can also commit when a worker loses its acknowledgment. Files
  stay in place until an offline operator checks authoritative metadata and
  verifies workers have stopped. Online deletion would have to coordinate with
  both in-flight publishers and stale writers.

See the [artifact architecture](../architecture/workflow-artifacts.md) for the
storage contract, worker interfaces, and cleanup procedure.
