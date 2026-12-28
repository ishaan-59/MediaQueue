# Performance instrumentation

## Repository audit

Before `008`, the workflow and attempt ledger recorded creation, claim, lease,
heartbeat, outcome and artifact times. It lacked the actual `blocked → queued`
write and the queue entry carried into a retry or recovery claim. The worker
already performed claim and outcome reporting in separate transactions, with
the handler and independent artifact copies between them. The media runner
already supervised bounded tool calls, and the API had distinct upload and
download paths. The instrumentation follows those boundaries. The unchanged
suite passed 268 tests with the five opt-in media cases enabled.

## Measurement architecture

PostgreSQL remains the authority for task readiness, attempt ownership, outcomes,
and official artifacts. Migration `008` adds nullable timestamps to the task
and attempt rows. Its triggers record the
write in the same transaction as the state change. A claim copies the task's
queue entry into its attempt before changing the task to `running`. The task
keeps a timestamp for its current queue entry only. This design retains the
initial dependency interval and every claimed queue interval with one indexed
task lookup per attempt insert. Existing rows keep unknown observations until
a subsequent transition supplies one. [Migration 008](../../db/008_observe_workflow_lifecycle.sql) · [ADR 008](../decisions/008-lifecycle-timing-and-local-telemetry.md)

Python records elapsed intervals around calls, with `span(name, **context)` for
propagated context and `phase(name)` for subintervals of the same span. An
exception ends the span with its type and is re-raised unchanged. A handled
failure can have `outcome=ok` and a `result`, `failure_kind`, or HTTP status
that describes the application outcome. Context is local to the request or
attempt and is copied into the heartbeat thread. Writers are independent
per process. API, CLI, worker, and media execution use the same interface.

The experiment driver records client receipt, startup, and shutdown. A separate
sampler thread in that driver observes resources. A read-only repeatable-read
report joins a snapshot of the ledger to available spans and derives DAG
metrics. The report uses official artifact rows for publication, including when
a worker has already died or its commit acknowledgment was lost.

## Clock and timestamp policy

Span durations and client timings use `time.perf_counter_ns()` in the process
that produced them. `start_ns` and `observer_elapsed_ns` belong to their local
clock domain. Use UTC `started_at`, `ended_at`, and sample `at` for chronology
and use identifiers for joins. Use one clock for both endpoints of any duration.
Subprocess spans use the supervising worker's clock, including launch and wait.
[Python monotonic clocks](https://docs.python.org/3.12/library/time.html#time.perf_counter_ns)

PostgreSQL `workflows.created_at` is the transaction-start `now()`. Recovery
candidate detection is the scan's `statement_timestamp()`. Readiness and
terminal task observations use `clock_timestamp()` in the row trigger.
Attempt `started_at` is taken for the claim insert. Attempt `finished_at` is
the greater of the existing heartbeat time and the database time at accepted
lease authorization. An artifact's `published_at` is taken during metadata
insertion. These database observations precede commit. Driver acknowledgment
is measured separately after successful context exit, and includes the driver's
cleanup. A successful driver acknowledgment or reader observation follows the
state's commit. The export keeps those observations on their respective clocks.
A database wall-clock reversal yields
`null` for durations with inverted endpoints. Clock adjustments can also affect
positive database intervals. [PostgreSQL date and time functions](https://www.postgresql.org/docs/17/functions-datetime.html)

## Metric dictionary

### PostgreSQL lifecycle

These metrics are seconds derived from a single catalog's stored timestamps.
The transition writes and the claim read share transactions with engine state.

| Metric | Start | End | Scope and limits |
|---|---|---|---|
| `dependency_wait_seconds` | Initial task insert (`initial_observed_at`) | First write of `queued` (`first_ready_at`) | Logical task. New roots are zero because both observations are stamped together. Blocked, skipped, or older tasks that lack an endpoint are `null`. Includes time until the scheduler records eligibility. |
| `ready_queue_seconds` | Task queue entry copied into the attempt (`queue_entered_at`) | Claim insert (`started_at`) | Attempt. Queue cause is `root` or `dependencies` for the first claim, `retry` after `failed`, and `recovery` after `expired`. An open queue entry and cause remain on a currently queued task until it is claimed. An entry before `008` may be unknown even if there is a later claim. |
| `ledger_duration_seconds` | Attempt insert | `finished_at` | Attempt. Includes claim-to-authorization elapsed time, including waiting and pre-handler work. For expired attempts it includes waiting for recovery authorization. Actual handler time comes from `worker.handler`. |
| `lease_deadline_to_authorization_seconds` | Last persisted lease deadline | Expired attempt `finished_at` | Expired attempt. Includes recovery scan, scheduling and authorization delay. The lease deadline and the worker's actual exit are separate observations. |
| `recover_authorization_to_requeue_seconds` | Previous expired attempt `finished_at` | Replacement attempt's copied queue entry | Replacement attempt. Captures the pre-commit interval between authorization and requeue. The replacement's own `ready_queue_seconds` measures requeue to claim. |
| `claim_to_metadata_write_seconds` | Producing attempt insert | Official artifact `published_at` | Artifact. For a replacement this identifies time from its claim to its successful publication write. Use the outcome driver's acknowledgment for the process-local reporting duration. |
| `observed_db_makespan_seconds` | Earliest root queue entry | Latest terminal task write | Workflow, including a failed terminal workflow with complete timestamps. Excludes upload, validation before root insertion, and client polling. The boundaries describe observed state writes. |
| `total_ledger_work_seconds` and `critical_path.seconds` | Per-task attempt insert | Per-task `finished_at` | Clean successful workflow. Total work adds all weights. A topological traversal selects the maximum weighted path across mandatory dependencies, including control edges and disconnected components. Path weight may change under concurrency. |
| `attempt_overlap.busy_union_seconds`, `overlap_seconds`, `peak_active` | Claim inserts | Finish authorizations | Clean successful workflow. Sweep the half-open intervals for time with any attempt active, time with at least two active, and maximum active count. These are ledger intervals on one clock. |
| `worker_busy_union_seconds`, `worker_utilization_fraction` | Attempt inserts for a worker ID | Their finish authorizations | Union per observed worker, divided by the observed DB makespan for the utilization fraction. Uses one distinct worker ID per process. Idle configured workers need to be accounted for separately. Measures ledger occupancy, with CPU measured by the sampler. |
| `ideal_fixed_weight_bound_seconds` | All per-task weights | Weighted critical path and total work divided by supplied `W` | Workflow estimate `max(critical path, work / W)`. Assumes fixed durations, mandatory edges, comparable workers, and no added overhead. Two workers competing for CPU or storage may change those durations. |

The regular path, work, overlap, and utilization analysis requires success
with exactly one attempt per task and valid attempt intervals. The report
lists failed and expired attempt durations and the number of replacement claims
separately. A failed attempt's duration is observable work and waiting, while
its contribution to counterfactual workflow delay depends on concurrent work.
Use makespan for elapsed workflow time and total work for aggregate weights.

### Submission, claim, and attempt spans

Unless stated otherwise, the unit of spans and `*_ns` attributes in the
following tables is nanoseconds on the producing process's monotonic clock.
A span includes its children. Phase attributes measure intervals inside the
named span. Use the union of child intervals on the same clock when deriving
exclusive time, especially for concurrent heartbeats. Error paths can leave a
phase unavailable because execution never reached it.

| Span or field | Start → end | Scope and limits |
|---|---|---|
| `api.json_decode`, `api.workflow_representation` | Buffered request bytes → decoded JSON, then Pydantic input → validated representation | Request. JSON decode includes UTF-8 decoding. ASGI byte counts describe the observed body. |
| `submission.domain_conversion` | Parsed API representation → validated limits and task specs | Request. Includes conversion of named logical references. |
| `validation.structure`, `validation.semantics`, `validation.contract` | Begin DAG construction → checked structure, then enter semantic validation → checked declarations, bindings and parameters | Submission. `validation.contract` is per-task parameter validation in detail mode and is contained in semantics. Structure records task and edge counts. |
| `submission.source_lookup` | Source catalog query start → fetched source metadata mapped by ID | Submission. One batched query, including round trip and client mapping. |
| `submission.rows` | First workflow insert → dependency insert return | Submission. `task_rows_ns` covers the workflow and declared tasks. `dependency_rows_ns` covers edge insertion. Task and edge counts exclude artifact declarations. |
| `submission.artifact_rows` | Start pinned definitions → binding insert return | Submission. `definitions_and_outputs_ns` includes expected outputs. `bindings_ns` and `binding_count` cover named input bindings. |
| `submission.transaction`, `source.registration`, `legacy.submission` | Enter submission or registration → acknowledged transaction or error | Request or Python call. In artifact submission, source lookup and semantic validation run within the transaction. HTTP source registration includes its managed copy in the transaction. Standalone Python source registration copies before its metadata transaction. |
| `connect_ns`, `transaction_ns`, `driver_exit_ns` | Connect call → driver returns, connection context enter → context exit, successful body → driver exit | Attributes where present on submission, claim and outcome. `driver_exit_ns` combines acknowledgment and driver cleanup. `transaction_outcome` distinguishes `acknowledged`, `body_failed` (exception passed to rollback), and `commit_unacknowledged` (failure after the body returned, with commit visibility uncertain). |
| `cli.registry`, `cli.run`, `cli.poll` | Load registry → registry return, enter service loop → leave loop, enter call → work, empty result, or error | CLI process. Poll iterations omit the sleep between calls. Registry duration includes runnable media preflight where configured. |
| `worker.claim` | Enter claim → transaction acknowledged or error | Worker iteration. `selection_sql_ns` includes capability matching, budget filtering, queue ordering, `SKIP LOCKED` and round trip. `attempt_budget_sql_ns` checks selected task history. `attempt_creation_sql_ns` covers attempt insert and task update. Empty results can reflect locked rows, capability mismatches, or exhausted work. |
| `worker.attempt`, `claim_ack_to_handler_ns` | Enter attempt processing after the claim → completion reporting and heartbeat shutdown. Dispatch starts at successful claim context exit and stops just before calling the handler | Attempt. Dispatch includes local setup, input context and staging. `outcome_ns` measures the reporting call. `accepted` describes the engine's response if received. An abruptly killed attempt can have an open ledger interval or a terminal ledger row with no worker span. |
| `attempt.input_context`, `artifact.resolve`, `attempt.verify_pinned_contract`, `attempt.verify_contract`, `attempt.staging` | Start context construction → ready handler context. Subspans cover artifact storage validation, pinned fingerprint and output declarations, parameter validation, and staging directory creation | Attempt. The enclosing span includes additional storage-binding and metadata queries. `artifact.resolve` identifies the input and its validated size. |
| `worker.handler` | Handler entry boundary → its return or exception | Attempt. Includes media validation and tool calls for a media handler. Copying prepared outputs and outcome reporting have separate boundaries. |

### Tools and publication

| Span or field | Start → end | Scope and limits |
|---|---|---|
| `media.preflight` | Start local executable check → supported environment returned | Worker registry startup. Emits FFmpeg and FFprobe versions and contains startup tool invocations. |
| `media.input_inspection`, `media.parameters` | Start source probe → checked source properties, start parameter policy → accepted requested settings or error | Attempt. Properties include input bytes, dimensions, seconds, average frames per second, codec and audio presence. Parameters include applicable trim or thumbnail timing. |
| `media.encode`, `media.ffmpeg`, `media.ffprobe` | Build the encoding argument list and run FFmpeg → return or error. Tool spans bracket each FFmpeg or FFprobe call | Attempt. Encode records encoder, dimensions and applicable CRF, preset, audio, interval or JPEG quality. It includes decoding, filtering and muxing. Probe and encode calls retain their existing executable settings and timeout behavior. |
| `media.output_inspection`, `media.output_verification` | Inspect the staged file and parse probe output → media properties, then check the output contract → success or failure | Attempt. `media.probe_json` in detail mode measures probe JSON processing separately from the subprocess. |
| `media.subprocess.launch_ns`, `runtime_through_wait_ns` | Before `Popen` → returned process handle, then successful launch return → wait or termination and reap | Subprocess. Runtime includes pipe draining and any reap after timeout. It is wall time in the worker, distinct from sampled child CPU time. Parent records child PID, exit code, classification and capture byte counts, including stderr read versus retained. |
| `media.subprocess.until_timeout_detection_ns`, `terminate_reap_ns` | Successful launch return → timeout recognized, termination begins → owned child reaped | Subprocess. The tool deadline starts before launch. Detection timing excludes launch and can include scheduling delay. Termination time is contained in runtime. |
| `handler_return_to_preparation_ns`, `artifact.prepare` | Handler successfully returns → preparation entry, then validate output names and prepare → complete independent copies | Attempt. Records count and total bytes of prepared outputs. Preparation alone confers no publication authority. |
| `artifact.publication_copy`, `storage.inspect_regular`, `storage.copy_bytes`, `storage.directory_sync` | Staged output open → validated independent copy and destination directory sync. Detailed phases cover `fstat` checks, bytes copied and flushed (`stream_copy_ns`), file `fsync` (`file_sync_ns`), and individual directory syncs | Output. Copy includes source checks, file sync, atomic destination name installation and a check that the staging file stayed stable. Directory creation can incur additional sync inside the parent preparation span. |
| `db.outcome` | Before reporting connection → driver acknowledgment, application rejection, or error | Attempt. Named phases cover prepared validation, parent row lock SQL, ownership SQL, lease authorization SQL, metadata insertion, dependency release, and skip propagation. A lock-bearing SQL phase includes statement execution and round trip. Pre-commit `authorized_at`, stale rejections, body failure, and missing acknowledgment are separate. |
| `artifact.receipt` | After positive outcome acknowledgment → local marker emitted | Output. Carries producing attempt, artifact ID, output name and size. For authoritative receipt time and identity, use official PostgreSQL rows. |
| `worker.heartbeat` | Renewal call → renewed, rejected, or database error | Attempt. Includes database connection and renewal work. Only routine successful renewals are sampled. |
| `recovery.poll`, `recovery.candidate` | Begin candidate scan → finish reporting its batch. Per candidate, begin recovery → driver result | Recovery service. `candidate_scan_ns` includes connection and reading the candidate list. `detection_after_deadline_seconds` uses PostgreSQL statement start minus the stored lease deadline. `candidate_read_to_outcome_ack_ns` uses the service's clock from completed scan context to the candidate's outcome return following acknowledgment, including earlier candidates in the batch. `accepted` distinguishes requeue or terminal expiry from rejection. |
| `experiment.worker_termination` | Send the controlled termination signal → supervisor observes exit | Fault experiment. Termination and lease expiry are separate. The termination span and the ledger expose the failure timeline with their own clocks. |

### API, client, and experiment observations

| Span or field | Start → end | Scope and limits |
|---|---|---|
| `api.request` | Entry to HTTP ASGI middleware → app return, interruption or exception | Request, including route template, method, status and safe error category. Covers discovery, submission, status, task, attempt, artifact, and legacy routes. Unique IDs are context fields. |
| `receive_wait_ns`, `api.multipart`, `source.copy` | Sum of ASGI body receive awaits. Start multipart parser → parsed and spooled upload. Managed file copy call → copy returns | Upload. Body reception and temporary spooling can overlap within multipart parsing. Request bytes count ASGI chunks consumed by the app, including multipart framing. Source bytes count the managed media file. Source registration measures the DB transaction, and client upload includes request transmission and response receipt. |
| `api.workflow_read`, `api.task_read`, `api.attempt_read` | Before read connection → rows fetched and connection context closed | Status request. Workflow status is derived from task states. `api.request` additionally includes response construction and body sends. |
| `api.artifact_lookup`, `api.artifact_storage_validation`, `api.file_response` | Before ledger query → official rows read, then start storage check → validated path, then enter response construction → `FileResponse` object returned | Listing, metadata and download. The final object span measures construction only. Files are served through the existing range and storage validation path. |
| `response_send_ns`, `response_bytes`, `response_complete` | Start of ASGI response headers → return from send of the final ASGI body chunk | Request. Bytes count acknowledged body messages. Partial bodies retain observed bytes. An ASGI disconnect or send error is marked when exposed to the app. `pathsend` delegates transmission and leaves its byte count and completion unavailable. A final ASGI acknowledgment reflects the server boundary. [ASGI HTTP spec](https://asgi.readthedocs.io/en/latest/specs/www.html) |
| `legacy.wait`, `poll_count`, `poll_sql_ns` | Start synchronous thumbnail wait → success, failure or timeout | Compatibility request. Counts polling queries and sums completed SQL round trips. Connection establishment, interval sleeps and final artifact check are encompassed by wait duration. |
| `client.http.receipt_ns`, `upload_ns`, `submission_ns` | Before the loopback client's request → fully received response body | Client. Includes connection and transfer. JSON parsing follows byte receipt. Download receipt includes streaming into a local file. Request UUID joins client and server observations. |
| `submit_to_terminal_observed_ns`, `accepted_to_terminal_observed_ns` | Before HTTP submission or after its acknowledgment → end of the first terminal status body | Client workflow. Uses a previously registered source. Poll count and round trips are recorded. The harness polls with a 200 ms sleep between nonterminal polls. |
| `terminal_observation_window_ns` | Start of last nonterminal poll, or start of submission if the first poll was terminal → receipt of first terminal poll | Client workflow. An upper bound on the unknown delay from terminal commit to client observation, given the primary snapshot returned by each poll. Each request is tagged with its UUID. |
| `download_window_ns`, `upload_to_last_download_ns` | First artifact download start, or upload start → receipt of the last requested output | Client workflow. The API demo downloads all five outputs including intermediates. The download window includes gaps between sequential fetches, including verification of earlier downloads. The last file is checked after its receipt endpoint. |
| `experiment.worker_startup`, `experiment.service_shutdown`, `experiment.case` | Start worker launch → CLI workers ready. Start owned service termination → services reaped. Enter isolated case → temporary catalog and storage cleaned up | Experiment. Startup is outside the engine workflow window. The case includes fixture work, optional sampling, and the final PostgreSQL snapshot. JSONL draining and final report writing follow the case span. |

## Resource observation

The optional `psutil` dependency is used by the experiment driver only. It runs
on macOS and Linux, with counters left `null` when unavailable. The configured
`--sample-seconds` is the sleep between passes, 0.25 s by default, with sample
collection adding to the actual cadence. The observer groups the API, workers,
recovery and optional dedicated PostgreSQL tree by PID and creation time, and
labels observed FFmpeg and FFprobe children. Sampling may miss short-lived
processes and cannot follow an orphan after it leaves the observed tree.
[psutil counters and platform support](https://psutil.io/)

| Field | Unit and boundary | Scope and limits |
|---|---|---|
| `cpu_seconds`, `cpu_percent_one_core` | OS user plus system CPU seconds since process start, and adjacent observed delta divided by observer elapsed seconds times 100 | PID and creation time. Percent can exceed 100 for multiple cores, and is unknown at first sighting. The interval ends at the sample, which is collected over finite time. |
| `rss_bytes`, `peak_observed_rss_bytes_by_role`, `threads`, `active_descendants_observed` | Bytes, thread count and descendant count at a sample. Peaks are maxima across sampled process RSS per role | Process tree. RSS can include shared memory. Measuring unique physical memory would require accounting for shared pages. The peak is a sampled maximum. |
| `system_available_bytes`, `system_swap_used_bytes`, `system_swap_in_bytes`, `system_swap_out_bytes` | OS memory and swap snapshot bytes and cumulative swap counters since boot | Host. Includes unrelated processes. On Apple Silicon these are unified-memory observations with no attribution to GPU memory or utilization. |
| `read_bytes`, `write_bytes`, `system_disk_read_bytes`, `system_disk_write_bytes` | OS process-lifetime or boot-to-sample I/O bytes | Process or host where supported. Caching and unrelated host I/O affect these counters. macOS process disk I/O is generally unavailable through this interface. |
| `managed_logical_bytes`, trace bytes | File lengths at end of the case, before managed root cleanup for source, staging and publication files | Experiment. Logical bytes can differ from physical blocks, instantaneous peak, and disk writes. Trace files are counted separately. |
| `max_sampler_iteration_ns`, `samples` | Observer monotonic time from pass start through flushed resource record, and number of completed passes | Experiment. Duration includes OS queries and observer output. Use it with the observed cadence when choosing a sampling rate. |

## Export, correlation, and incomplete traces

Each process writes exclusively to `trace-<pid>-<process_id>.jsonl` using a
random process UUID and owner-only permissions. Use a private directory for a
single run. Version 1 records share `schema_version`, `experiment_id` (UUID or
`null`), `process_id`, `pid`, `role`, and `kind`. A `span` record also has `name`,
`span_id`, `parent_span_id`, UTC start and end, `start_ns`, `duration_ns`,
`outcome`, `context` and `attributes`. A final `summary` record includes UTC
`at`, `written`, `sampled_out`, `dropped_queue`, and `dropped_sink` under `counts`.

Join HTTP and client spans by request ID. The middleware accepts a valid
`X-Request-ID` UUID or generates one, and children inherit it. Join submissions
and status reads with workers using `workflow_id`, then `task_id`, `attempt_id`,
`attempt_number`, and `worker_id`. The operation, contract revision and
fingerprint identify the pinned contract. `artifact_id` joins input resolution,
publication receipts and serving. `subprocess_pid` identifies a child in the
worker span. Join sampled resources using process identity and sample window
as available. Span and parent IDs connect nested calls within a process.
Future orchestration, inference request and provider identities can use this
schema pattern with explicit context field additions. Text values are bounded
and instrumentation uses selected fields. Raw media, request bodies, credentials,
paths, complete commands, subprocess diagnostics, and exception messages are
excluded from trace events. Task and worker IDs are still operational data.

The producer enqueues with a fixed 1,024-event capacity per process. A separate
writer flushes each bounded JSON line and reserves room for a summary at the
32 MiB default file cap. Detail mode adds file and contract subspans. Empty
polls, empty claims and successful renewals keep the first and then every
configured Nth event per span name. Sampling is counted independently of loss.
Queue or file overflow drops events with a warning and counters where writable.
Write failure, shutdown timeout and abrupt exit can leave an unsealed or partial
file. These events are best effort and use no telemetry file `fsync`. The
authoritative lifecycle and receipts survive according to the existing
PostgreSQL and storage durability policies.

The reader checks final summaries against written records, checks malformed
lines, and reconciles terminal attempts with complete `worker.attempt` records
when those events are available. Missing attempt events and unsealed, dropped,
empty or malformed files make a present trace incomplete. `no_files` describes
an absent export. A seal attests to events handled by a given writer process.
For example, a process killed before it created a file can be detected when it
has a ledger attempt with no terminal worker span. Missing values are `null`
or flagged explicitly. Reconcile suspected successful publication against the
official ledger even if its local receipt or acknowledgment was lost.

## Run the demonstrations

Install `requirements-dev.txt` and use the production worker's FFmpeg and
FFprobe. The harness accepts a dedicated local `mediaqueue_experiments` or
`mediaqueue_test` database with permission to create schemas. It creates fresh
schemas, applies the relevant migrations including `008`, binds a private
managed root, and removes those temporary resources when each case ends.

```bash
createdb mediaqueue_experiments
export MEDIAQUEUE_EXPERIMENT_DATABASE_URL='dbname=mediaqueue_experiments'
python -m examples.performance_workflow --output-dir /tmp/mediaqueue-7a
```

Use a fresh output directory. `--scenario` selects `linear`, `parallel`, `api`,
`recovery`, `overhead`, or `all`. `--postgres-pid` optionally includes the local
test server and its children in resource samples. Each case writes `report.json`
and trace files. The parallel and API cases also write `resources.jsonl`, and
the API case retains `http.json` and the downloaded files. The API sampler
also observes the legacy compatibility exercise and output verification.

The engine-only boundary uses already registered sources and measures earliest
root eligibility to last terminal write. The engine driver also records Python
submission acknowledgment and subsequent terminal polling. The API-driven
boundary uses the already uploaded source and ends at client terminal observation.
The full HTTP boundary starts with the upload and ends with the last requested
download. A future direct FFmpeg reference needs equivalent inputs, operations,
dependencies, command settings, and output requirements. Differences include
validation, persistence, polling, recovery guarantees, and publication copies
in addition to scheduling. The four research configurations remain software-only,
model-only, simulated inference, and integrated. These demonstrations exercise
the software-only configuration.

For an existing catalog, apply `008` after `006` for CLI workflows and after
`007` when using the HTTP compatibility routes. Apply migrations once using a
single migration transaction. The report command requires `008`. For a live
run, point the API, workers and recovery at the same private trace directory
and experiment ID, with distinct `MEDIAQUEUE_TELEMETRY_ROLE` values.

```bash
psql -X "$DATABASE_URL" --single-transaction -v ON_ERROR_STOP=1 -f db/008_observe_workflow_lifecycle.sql
export MEDIAQUEUE_TELEMETRY_DIR=/tmp/mediaqueue-live-traces
export MEDIAQUEUE_TELEMETRY_MODE=basic
export MEDIAQUEUE_EXPERIMENT_ID="$(uuidgen)"
python -m performance "$WORKFLOW_ID" --worker-count 2 --traces "$MEDIAQUEUE_TELEMETRY_DIR"
```

With no `MEDIAQUEUE_TELEMETRY_DIR`, or with `MEDIAQUEUE_TELEMETRY_MODE=off`,
local export is disabled. `basic` is the default with a directory. `detail`
adds detailed subspans. `MEDIAQUEUE_TELEMETRY_IDLE_EVERY` defaults to 16 (1
keeps every event) and `MEDIAQUEUE_TELEMETRY_MAX_BYTES` defaults to 33554432
per process. Stop the producers gracefully to read sealed reports. Durable
lifecycle timestamps are recorded whenever `008` is installed, including off
mode. Use `MEDIAQUEUE_TEST_DATABASE_URL` with a `mediaqueue_test` database and
`MEDIAQUEUE_RUN_MEDIA_EXPERIMENTS=1` for the full [regression suite](media-workflow-verification.md#regression-tests).

## Initial evidence and overhead

The local verification used PostgreSQL 17.12 and FFmpeg/FFprobe 8.1.2 on arm64
macOS. The linear fixture exercised compression, trimming, thumbnail, and the
timing of each incoming dependency. The parallel case used two workers and all
seven tasks, including the control edge into G. Overlapping ledger intervals
agreed with independent resource samples showing two active FFmpeg processes.
The HTTP case uploaded a fixture and verified five downloaded artifacts. The
recovery case killed a worker after artifact preparation and recovered the
expired attempt. The replacement owns the visible output.

| Case | Observations from one run |
|---|---|
| Linear | 0.626 s DB makespan. Weighted path `compress → trim → thumbnail` was 0.545 s. Peak one attempt. |
| Parallel | 8.142 s DB makespan. Total ledger work was 14.800 s and overlap was 6.708 s. Weighted path `A → D → F` was 8.092 s. |
| API | 68.6 ms upload, 14.5 ms submission, 7.147 s DB makespan, 7.377 s submission to client terminal receipt, 224.5 ms terminal observation window, 98.3 ms download window, and 7.556 s upload to final receipt. |
| Recovery | Task A waited 2.429 s for its first claim and 2.817 s for its replacement after requeue. Candidate scan began 48.2 ms after the lease deadline. Candidate read through acknowledged outcome took 5.52 ms. The replacement wrote output metadata 1.016 s after claim. The killed worker's attempt is present in the ledger and missing its terminal span. |

The optional sampler observed approximately 66.5 MiB peak API RSS and
332.3 MiB peak FFmpeg RSS in the HTTP demonstration. Its slowest recorded
pass took 267 ms during the API case and 450 ms during the parallel case,
with a configured 250 ms sleep between passes. Those pass durations include
OS lookups and flushing observer output.

The overhead check ran the same fixture, DAG, worker, encoder configuration,
100 ms worker poll and 50 ms driver poll twice per mode, in the order off,
basic, detail, detail, basic, off. Worker startup and the optional system
sampler were outside the measured workflow. Migration `008` was active in
each mode. The check isolates local span collection and export with ordinary
run-to-run variation. It leaves the cost of the migration itself unmeasured.
See the raw `overhead.json` generated with `--scenario overhead`.

| Mode | DB makespan, ms | Submit to terminal poll, ms | Trace bytes per run |
|---|---:|---:|---:|
| Off | 628.50 / 623.22 | 645.25 / 641.82 | 0 / 0 |
| Basic | 647.21 / 614.99 | 708.02 / 652.21 | 78,416 / 78,411 |
| Detail | 632.05 / 630.99 | 649.21 / 654.07 | 122,311 / 122,318 |

The two-run mean DB makespan was 5.25 ms higher in basic mode and 5.67 ms
higher in detail mode than in off mode. The comparison shows variability
across individual runs and needs repetition to estimate latency cost. Use
the observer's iteration time and sample cadence when planning the 7B trials.

## Implementation files

| Area | Added | Updated |
|---|---|---|
| Ledger, reporting and export | `db/008_observe_workflow_lifecycle.sql`, `telemetry.py`, `performance.py` | `workflow_spec.py`, `workflow_store.py`, `workflow_engine.py`, `workflow_cli.py` |
| Media and artifact work | | `workflow_artifacts.py`, `artifact_storage.py`, `media/operations.py`, `media/probe.py`, `media/tools.py` |
| API | `api/telemetry.py` | `main.py`, `api/http.py`, `api/models.py`, `api/service.py`, `api/routes.py`, `api/legacy.py` |
| Demonstrations | `examples/performance_workflow.py`, `examples/resource_observer.py` | `examples/api_workflow.py`, `examples/media_recovery.py`, `examples/parallel_media_workflow.py`, `requirements-dev.txt` |
| Tests | `tests/test_telemetry.py`, `tests/test_performance_lifecycle.py`, `tests/test_instrumented_media_api.py` | `tests/conftest.py`, `tests/test_legacy_workflow_api.py` |
| Documentation | `docs/architecture/performance-instrumentation.md`, `docs/decisions/008-lifecycle-timing-and-local-telemetry.md` | `README.md`, `docs/architecture/technical-debt.md`, `docs/architecture/workflow-operations.md`, `docs/architecture/media-workflow-verification.md` |
