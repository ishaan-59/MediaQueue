# ADR 001: Unified Execution Infrastructure

## Status

Implemented for new media requests in Milestone 6C.

## Context

The original application supported two execution paths:

- Synchronous processing, where FastAPI directly invokes FFmpeg and waits for execution to finish.
- Asynchronous processing, where FastAPI submits a job to PostgreSQL and a background worker claims and executes it.

Maintaining separate execution paths introduces redundancy in execution management and makes it harder to consistently implement scheduling, failure recovery, resource management, and performance monitoring.

## Alternatives Considered

1. Maintain separate synchronous and asynchronous execution paths.
2. Adopt an entirely synchronous execution architecture.
3. Unify media processing under a common asynchronous execution infrastructure.

## Decision

Use one asynchronous workflow engine for new media-processing work.
FastAPI validates requests, submits workflows, and reads their outcomes.
Independent workers execute eligible tasks. The synchronous compatibility
route uses bounded waiting on the persisted workflow. Historical standalone
records and pre-existing media remain available. [ADR 007](007-local-api-and-legacy-aliases.md)

## Rationale

A unified execution infrastructure provides a consistent foundation for dependency-aware scheduling, concurrent execution, fault tolerance, artifact management, and performance instrumentation.

It also separates HTTP request handling from computationally expensive media-processing operations.

## Consequences

**Advantages**
- Reduced architectural redundancy.
- Consistent execution and recovery mechanisms.
- Centralized job state management.
- Greater scalability and extensibility.
- Simplified performance evaluation.

**Trade-offs**
- Additional database and scheduling overhead.
- Increased latency for inexpensive operations.
- Clients must retrieve execution status or wait for asynchronous completion.
