# MediaQueue Technical Debt Register

## Milestone 5.1 audit

The audit covered the structural and semantic workflow layers, persistence and
migrations, the worker and recovery transactions, artifact files and metadata,
the standalone thumbnail path, and the tests and architecture decisions. The
baseline was 163 passing tests with database integration enabled on PostgreSQL
17.12. The entries below distinguish reproduced defects from intentional
limits. Update their status as fixes land or measurements clarify priorities.

| ID | Classification and severity | Component, consequence, and reproduction | Resolution and evidence | Status |
|---|---|---|---|---|
| MQ-01 | Correctness defect, high | Claiming filtered queue mode only. Poll an older queued task from a worker with the wrong operation or a changed contract. The worker could consume an attempt and permanently fail valid work. | Filter operation and artifact contract before taking the task lock. Keep work queued and report unmatched tasks. See [admission tests](../../tests/test_workflow_admission_postgres.py) and [ADR 004](../decisions/004-worker-admission-and-storage-binding.md). | Resolved |
| MQ-02 | Reliability risk, high | Artifact workers accepted process-local paths without checking the catalog. Start a worker against a second directory. It could claim work before finding that official inputs were missing. | Verify canonical path and exclusive catalog UUID marker before claiming, resolving, registering, or reporting. Bind preexisting stores offline after verifying protected files. See [storage tests](../../tests/test_artifact_reconciliation_postgres.py). | Resolved for local storage |
| MQ-03 | Reliability risk, high | A copied source could survive failed insertion or an uncertain commit. A missing or wrong-size registered file had no inventory view. Simulate a failed SQL insert, an interrupted copy, or a lost commit acknowledgment. | Reconcile registrations, unregistered and partial copies, missing or inconsistent files, official outputs, and terminal attempt directories. Preserve files until offline primary-ledger verification. See [reconciliation tests](../../tests/test_artifact_reconciliation_postgres.py). | Reporting resolved. Cleanup remains offline |
| MQ-04 | Correctness defect, high | Heartbeats stopped before outcome reporting. Hold a parent workflow lock longer than the remaining lease while a prepared task waits to complete. The task could expire despite a healthy worker. | Continue renewal through success or failure reporting. Keep lock order and the database-time authorization point. See [completion and lease tests](../../tests/test_workflow_completion_postgres.py). | Resolved |
| MQ-05 | Maintainability issue, medium | Graph values and public properties were read-only, but internal workflow attributes could be reassigned and invalidate the checked graph. | Freeze the workflow fields and use tuples and read-only mappings. Keep linear-time graph construction. See [workflow tests](../../tests/test_workflow.py). | Resolved |
| MQ-06 | Integrity gap, medium | Control submissions accepted identifiers that did not round-trip safely through PostgreSQL. Existing status constraints limited the vocabulary but allowed direct transitions such as succeeded → queued. | Apply common new-submission identifier checks and guard illegal status updates. Historical identifiers keep their stored values and can still complete. Application validation still owns graph shape, contract semantics, and lease transitions. See [migration and integrity tests](../../tests/test_workflow_admission_postgres.py). | Resolved for new writes and state transitions |
| MQ-07 | Maintainability issue, medium | Recovery and worker loops had callable building blocks but lacked a runnable lifecycle and diagnostics. | Provide local worker, recovery, binding, and read-only diagnostics commands. Graceful shutdown drains a current claim. See the [runbook](workflow-operations.md) and [worker stop test](../../tests/test_workflow_cli.py). | Resolved |
| MQ-08 | Reliability risk, medium | Source and publication file contents were flushed but their directory entries had no sync step. Process-crash reconciliation existed, while an OS crash could lose the name. | Sync managed directory entries where supported, preserve file sync, and propagate other I/O failures. See [storage tests](../../tests/test_artifact_storage.py) and the [durability limits](workflow-artifacts.md#authorized-publication). | Improved. Power-loss guarantees deferred pending storage validation |
| MQ-09 | Architectural limitation, medium | Contract fingerprints cover declarations. A handler with the same declaration and altered behavior can still produce a different result. | Require a revision bump for semantic or default changes. Keep behavior-preserving fixes compatible. Source-code fingerprints would not capture external tools or runtime semantics. See the [revision policy](workflow-artifacts.md#contract-revision-policy). | Policy documented. Arbitrary handler fingerprinting deferred |
| MQ-10 | Architectural trade-off, low | Prerequisite presentation order is normalized on persistence. Named bindings already identify inputs, and scheduler readiness does not use list order. | Treat edges as unordered. Preserve separately stored task declaration order and deterministic display order. Per-edge ordinals add no execution correctness. See [graph representation](workflow-representation.md). | Reviewed. No schema change |
| MQ-11 | Architectural limitation, medium | PostgreSQL and the filesystem have separate failure domains. An acknowledgment can be lost after commit, and expired handlers may still write in staging. File size alone cannot detect same-size corruption. | Retain independent copies, lease fencing, and offline reconciliation. Media handlers now verify actual source and output formats and properties. Whole-file content verification remains separate. See [artifact architecture](workflow-artifacts.md). | Media checks implemented. Stronger durability and content guarantees deferred |
| MQ-12 | Architectural boundary, medium | Historical thumbnail jobs and files have a simpler state and filesystem model. | New API work uses the artifact engine. A finite drain and read compatibility preserve earlier jobs. See [ADR 001](../decisions/001-unified-execution.md) and [cutover](workflow-api.md#compatibility-and-upgrade). | New work consolidated. Historical cleanup deferred |
| MQ-13 | Potential performance bottleneck, low until measured | A wide workflow may contend on its completion row. Queue history, capability matching, connection overhead, and file copying may affect throughput. No existing benchmark establishes their relative cost. | Measure claim latency as queue history and registry size grow, completion lock wait as fan-in width grows, and heartbeat connection and publication I/O costs independently. Retain present locks, indexes, and copies until the measurements justify a change. | Deferred to benchmarking |
| MQ-14 | Architectural limitation, medium | An active heartbeat can outlive a hung handler. A network call already in flight or a handler stuck in native code can also delay graceful shutdown. | Keep recovery independent, bound supported database connection and heartbeat statement waits, and document operator shutdown and what expiration fences. Arbitrary handler termination needs a separate execution isolation design. | Documented. Forced cancellation deferred |

The audit found the scoped dependency and attempt foreign keys, one-active-
attempt constraint, lease authorization point, and separate publication copies
already matched their stated responsibilities. Regression tests cover those
guarantees, so the milestone retained those mechanisms.

## Milestone 6A media integration

The media audit used PostgreSQL 17.12 and FFmpeg/FFprobe 8.1.2. The baseline
was 192 passing tests with database integration enabled. Production handlers
run through the existing claim, attempt, and publication path.

| ID | Classification and severity | Component and consequence | Resolution and evidence | Status |
|---|---|---|---|---|
| MQ-15 | Confirmed reliability limitation, medium | On the tested arm64 Mac, FFmpeg advanced after its worker was killed. A normal subprocess timeout terminates its owned group, while lease expiration revokes authority to publish. | The experiment supervisor retained ownership and reaped its child. Tests verified lease recovery, protected official outputs, and offline quarantine. See [subprocess supervision](media-workflow-verification.md#subprocess-supervision-and-reconciliation). | Automatic cleanup after production worker death remains open |
| MQ-16 | Architectural limitation, medium | Container and stream metadata summarize timing. Sparse or irregular frame timestamps and decode errors outside a selected interval can escape header inspection. | Validate the output within the documented window and duration tolerance. Decode the generated small fixtures in tests. Use targeted VFR and unusual-media fixtures before broadening the contract. | Bounded policy implemented |
| MQ-17 | Maintainability issue, low | Tool builds can vary in decoding, seeking, and muxing behavior even when their feature listings agree. | Validate required local features at startup and record the versions used in tests. Keep contract revisions pinned when observable tool behavior changes. | Tested with FFmpeg 8.1.2 |
| MQ-18 | Potential performance bottleneck, low until measured | FFprobe passes, software encoding, and independent publication copies add time, storage, and CPU use. Inputs with expensive seeks or encoding can hit the initial timeout. | The 6B harness recorded real frame-progress overlap, per-task handler and copy intervals, and overall elapsed time. Local one-, two-, and four-worker timings varied. The measurements support further controlled trials of CPU, storage, and scheduler contention. | Diagnostic measurements recorded. Controlled benchmarking deferred |

Future experiments retain software-only, model-only, simulated inference, and
integrated configurations. Record inference, validation, scheduling, queueing,
media processing, publication, end-to-end and critical-path latency, plus
throughput, resource utilization, recovery latency and retry overhead.
Use elapsed intervals and the workflow DAG to account for overlap. The 6A demo
reports per-attempt times, with local inference and FFmpeg contention on Apple
Silicon reserved for a controlled experiment.

## Milestone 6B review

The baseline passed 241 tests against PostgreSQL 17.12 with FFmpeg and FFprobe
8.1.2. The `run_tool()` audit checked its process session and ownership,
concurrent bounded pipe reads, deadline handling, termination, and reaping.
The verified scenarios ran on the existing production implementation.

- **Graceful drain.** A real CLI worker renewed its lease after SIGTERM and
  finished its active publication. A handler that can renew indefinitely
  still requires operator intervention if it hangs.
- **Recovery and content integrity.** Both publication checkpoints recovered
  on elapsed leases. The old output could neither substitute for the
  replacement nor modify its official digest. The SHA-256 and decoded content
  checks are experiment checks. Production storage still has the same-size
  corruption and durability limits in MQ-08 and MQ-11.
- **Capability operation.** The split registry admitted only compatible
  work. `unavailable` accurately listed work against the supplied registry.
  Operating a suitable live worker for each pinned revision remains a
  deployment responsibility.
- **Publication overhead.** Copy durations are recorded independently from
  handler durations. Quantifying storage contention and copy cost under
  different workloads requires controlled trials.

[Milestone 6B evidence and reproduction commands](media-workflow-verification.md)

## Milestone 6C API integration

| ID | Classification | Observation and follow-up |
|---|---|---|
| MQ-19 | Deployment limitation | The local API trusts its catalog and operator-managed storage. Request limits bound one upload or submission. Public operation requires authentication, authorization, tenant isolation, aggregate quotas, and deployment controls. |
| MQ-20 | Submission trade-off | General POSTs create a new workflow each time. Compatibility requests serialize on upload and reuse matching active or successful workflows. Future orchestration clients may need durable idempotency keys and retention policy. |
| MQ-21 | Storage consistency | Multipart data spools temporarily and then copies into managed storage. A database failure can leave an unregistered file that needs reconciliation. Readers verify official publication, namespace, path and size. Same-size corruption and changes by local storage administrators require separate controls. |
| MQ-22 | Legacy transition | Existing job handles and JPEGs are readable. Running standalone rows need manual review because there is no lease history. Lazy registration leaves historical originals in place. Retention and retirement of these records need a separate operational decision. |
| MQ-23 | Operational and performance trade-off | Compatibility waiting polls PostgreSQL within a bounded request. Contract discovery reports known contracts without live worker availability. Measure connection, upload, validation, polling, and byte-serving costs before adding pooling or other optimizations. |
| MQ-24 | Future architecture | Cross-workflow access needs durable references, provenance, authorization, and retention rules. Keep orchestration state outside immutable DAGs and revisit artifact references against concrete analytical use cases. See [ADR 006](../decisions/006-immutable-workflows-and-orchestration.md). |

MQ-15 remains open for abrupt subprocess survival. The API does not grant
process ownership or bypass the existing publication lease.

## Milestone 7A measurement review

The full baseline passed 268 cases, including all five opt-in media experiments.
The additive lifecycle migration and local spans make the outstanding
performance hypotheses measurable. The linear and parallel demonstrations
recorded separate queue and dependency intervals. The parallel run observed
two FFmpeg processes concurrently. The API demonstration measured round trips
and client receipt of five outputs. In the prepared-output fault scenario, the
replacement published after recovery and the missing worker span was flagged.
These runs exercise the measurement boundaries under real work. [Metric dictionary and experiment commands](performance-instrumentation.md)

| ID | Classification | Observation and next measurement |
|---|---|---|
| MQ-13 | Performance hypothesis | Claim selection combines capability matching, queue history and SQL transport. Measure scaling with history, registry size and worker count. Vary DAG width and fan-in to quantify readiness queries and completion contention. The latter's current span includes SQL and lock acquisition. Connection setup has its own timer. |
| MQ-18 | Performance hypothesis | Independent copy, file sync and FFprobe have distinct spans. Vary artifact sizes and worker counts with fixed media settings. Measure FFmpeg internal threading and worker-level parallelism independently, using CPU, available memory, swap and I/O observations to characterize host contention. |
| MQ-23 | Performance hypothesis | The API records body reception, spooling, copying, registration, polling and serving. Vary upload or download sizes and polling cadence in separate runs. ASGI send completion and client receipt are distinct boundaries. |
| MQ-25 | Measurement limitation | Lifecycle timestamps precede commit and can be missing on older rows. Repeated trials should specify the observed engine boundary or a client polling window. Compare the lifecycle-trigger cost separately if row-transition overhead becomes material. |
| MQ-26 | Measurement limitation | An abrupt exit, slow writer or unavailable destination can leave missing spans. Sampling misses short-lived child processes and peaks. The measured sampler pass duration includes its own output time. Choose cadence and repetition count after measuring observer impact on the dedicated host. |

The same hypotheses apply to the software-only baseline. Before combining
local inference and FFmpeg, use separate model-only and simulated-inference
experiments to characterize the work before evaluating the integrated system.

## Milestone 7B benchmark review

The run completed all 204 trials. The 90 measured primary runs used a
single seven-task graph, three profiles, and one, two or four workers. The
varying host load and unavailable thermal readings limit generalization.
[Software-only benchmark results](software-only-benchmarking.md#initial-results)

| Priority | Observation | Targeted experiment |
|---|---|---|
| Encoder concurrency, MQ-18 | On the representative profile, FFmpeg accounted for approximately 97–98% of aggregate handler time. At two workers the median total ledger work was 47.20 s, compared with 26.86 s at one worker, and makespan medians were within 0.18 s. | Repeat under stable power and background conditions, varying worker count and encoder threads independently. Preserve output verification, and sample CPU, threads, memory and I/O in separate profiling trials. |
| Idle worker polling, MQ-13 | The median first-root wait was close to two seconds across the matrix. Lightweight median makespan at one worker was 3.44 s. | Interleave selected poll intervals and controlled submission phases, and measure driver latency, claim activity and database load. |
| Claim, publication and contention, MQ-13 and MQ-18 | In the two-worker representative runs, seven publication copies took 27.8 ms in aggregate at the median, and completion transactions took 83.8 ms. | Use targeted queue-history, registry, artifact-size, or fan-in scaling if evidence from a wider workload warrants it. |
| Client observation, MQ-23 and MQ-25 | The moderate HTTP terminal observation windows were about 224–226 ms at the median. Downloading all seven outputs took about 79–80 ms over loopback. | Compare client polling policies and larger transfer sizes separately from the engine controls. Retain client receipt and DB state-write boundaries. |
| Observer cost, MQ-26 | Basic and detail export had observed DB-makespan median increases of 13.3 ms and 30.0 ms on the fixed lightweight workload. The sampler used about 0.53–0.55 CPU seconds per moderate profile trial. | Keep the primary baseline on basic telemetry with sampling disabled. Use paired measurements to quantify sampler latency effects. |
