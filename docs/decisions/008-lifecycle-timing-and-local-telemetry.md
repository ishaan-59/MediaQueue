# ADR 008 — Durable lifecycle timing and local telemetry

## Context

The engine records attempt authorization and artifact publication in
PostgreSQL. Its existing rows have creation, claim, heartbeat, lease, finish,
and artifact timestamps. Before Milestone 7A, they cannot identify when a
blocked task became eligible or which queue interval preceded a replacement
claim. The media and HTTP examples measure a few elapsed intervals locally.

## Decision

Add nullable observations to the existing task and attempt tables. Record the
initial task write, first eligibility, current queue entry, and terminal task
write at the existing state changes. Copy queue entry into the attempt in the
claim transaction. Use database triggers so the observations share the outcome
or rollback of the state changes, including claims made by an older worker.
Existing rows acquire observations only on subsequent transitions.

Export process-local spans separately as versioned per-process JSON Lines.
Use a bounded background writer and an explicit incomplete-trace policy.
Observers join telemetry to the PostgreSQL ledger. They derive readiness,
publication, and outcomes from the ledger. Timing code reports durations with
a monotonic clock and uses UTC timestamps for chronology.

## Alternatives and trade-offs

Deriving a ready time from workflow creation or predecessor finish omits the
actual readiness decision, retries, and commit visibility. A full transition
journal preserves more history but introduces extra writes on every
transition. The nullable columns preserve one initial wait, each claimed
queue entry, and the current unclaimed entry. They cannot recover missing
timestamps for historical attempts.

The triggers add row-local timestamp work and one existing primary-key lookup
when an attempt is inserted. There is no new scheduling rule, telemetry table,
or index. Detailed spans stay outside database transactions. Export can lose
events on process death or I/O failure, so reports identify missing spans and
unsealed files. Database timestamps are written before commit and do not
establish when another connection first saw the result.
