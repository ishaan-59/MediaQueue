# ADR 001: Unified Execution Infrastructure

## Status
Proposed

## Context

MediaQueue V1 supports two execution paths:

- Synchronous processing, where FastAPI directly invokes FFmpeg and waits for execution to finish.
- Asynchronous processing, where FastAPI submits a job to PostgreSQL and a background worker claims and executes it.

Maintaining separate execution paths introduces redundancy in execution management and makes it harder to consistently implement scheduling, failure recovery, resource management, and performance monitoring.

## Alternatives Considered

1. Maintain separate synchronous and asynchronous execution paths.
2. Adopt an entirely synchronous execution architecture.
3. Unify media processing under a common asynchronous execution infrastructure.

## Decision

MediaQueue V2 should use a unified, asynchronous, worker-based execution architecture for all media-processing operations.

FastAPI will be responsible for accepting requests, validating inputs, submitting workflows, and retrieving execution status. Background workers will be responsible for executing eligible tasks.

Synchronous client-facing behavior may be supported in the future without introducing a separate execution mechanism.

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