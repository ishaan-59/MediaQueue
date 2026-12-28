# MediaQueue

**Multimodal media understanding and workflow execution — In Development**

MediaQueue is a media-processing and workflow execution platform built with Python, FastAPI, PostgreSQL, and FFmpeg.

The local backend executes structured media workflows. The long-term project
will use visual, audio, and speech observations to connect a user's intent
with an exact moment or editing result.

## Project Vision

A future orchestrator could locate a reaction after a boss fight, rank
matching moments, then generate a thumbnail or clip from the selected
timestamp. It will submit separate analysis and editing workflows, reason
over official intermediate results, and refine the plan before the next
submission. The deterministic engine owns validation, scheduling, recovery,
and publication. [Project scope and architecture diagram](docs/requirements.md)

## Current Capabilities

- Local FastAPI endpoints for managed upload, contract discovery, and structured workflow submission.
- Workflow and task status, attempt history, and official artifact downloads.
- Independent workers for FFmpeg-backed thumbnail, compression, and trimming operations.
- Compatibility upload and thumbnail routes backed by the workflow scheduler for new work.
- PostgreSQL-backed transactional claims, renewable leases, bounded retries, and recovery.
- Durable queue and dependency timings, optional structured traces, and local performance experiments.
- Automated testing using Pytest.

## Active Development

The execution foundation is available through HTTP and Python. The timing
infrastructure supports repeatable software-only benchmarks before introducing
media analysis and model providers.

| Capability | Status |
|---|---|
| Existing system architecture audit | Completed |
| Component architecture documentation | Completed |
| Task state machine | Drafted |
| Architectural Decision Records | In progress |
| DAG-based workflow representation | Implemented (in-memory structural validation) |
| Transactional workflow persistence | Implemented (Python and PostgreSQL) |
| Dependency-aware scheduling | Implemented (Python workflow engine) |
| Capability-aware workflow claims | Implemented using worker registries and pinned contracts |
| Atomic and idempotent state transitions | Implemented for workflow task completion |
| Workflow attempt leases and heartbeats | Implemented |
| Bounded workflow retries and failure recovery | Implemented with an independent recovery command |
| Attempt authorization and diagnostics | Implemented in PostgreSQL |
| Semantic workflow validation | Implemented with versioned operation contracts |
| Attempt-specific artifact isolation | Implemented on local filesystems |
| Intermediate artifact management | Implemented with named bindings and lease-fenced publication |
| Storage binding and reconciliation | Implemented for a local catalog and offline cleanup |
| Production media workflows | Implemented for supported local MP4/MOV inputs |
| Concurrent media and worker-loss recovery | Verified with independent CLI workers and official artifact checks |
| Structured workflow API and compatibility thumbnails | Implemented on the same worker infrastructure |
| Failure propagation | Implemented for permanent workflow task failures |
| Performance instrumentation | Implemented with durable lifecycle timestamps and local structured traces |
| AI planning integration | Planned |

## Technology Stack

| Layer | Technology |
|---|---|
| Programming language | Python |
| API framework | FastAPI |
| Request validation | Pydantic |
| Database | PostgreSQL |
| Database interface | Psycopg |
| Media processing | FFmpeg |
| Database containerization | Docker |
| Testing | Pytest |
| Architecture documentation | Draw.io, Graphviz |

## System Architecture

FastAPI registers source files and persists structured workflows in
PostgreSQL. Independent workers claim matching tasks and process media.
The compatibility thumbnail endpoint waits for the same worker to publish
its result.

PostgreSQL maintains persistent execution state, while the local filesystem stores uploaded media and generated artifacts.

Database transactions and row-level locking coordinate concurrent job claiming and prevent multiple workers from simultaneously claiming the same queued job.

The Python workflow engine extends this foundation with persisted directed
acyclic graphs (DAGs), concurrent tasks, and dependency resolution. Workflow
attempts use renewable leases, persistent history, and bounded recovery.
Artifact workflows bind named inputs to managed sources or upstream outputs.
Authoritative output metadata commits with task success and dependent release.

### Architecture Documentation

- [Current scope and architecture](docs/requirements.md)
- [Workflow API and compatibility runbook](docs/architecture/workflow-api.md)
- [Workflow Representation and Structural Validation](docs/architecture/workflow-representation.md)
- [Workflow Execution and Python usage](docs/architecture/workflow-execution.md)
- [Workflow Reliability and Recovery](docs/architecture/workflow-reliability.md)
- [Workflow Artifacts and Semantic Validation](docs/architecture/workflow-artifacts.md)
- [Workflow Operations](docs/architecture/workflow-operations.md)
- [Production Media Operations](docs/architecture/media-operations.md)
- [Concurrent Media Workflow Verification](docs/architecture/media-workflow-verification.md)
- [Performance Instrumentation and Metric Dictionary](docs/architecture/performance-instrumentation.md)
- [Software-only Benchmarking](docs/architecture/software-only-benchmarking.md)
- [Technical Debt Register](docs/architecture/technical-debt.md)
- [Architectural Decision Records](docs/decisions/)
- [ADR 001: Unified Execution Infrastructure](docs/decisions/001-unified-execution.md)

## Engineering Methodology

MediaQueue follows an architecture-first development approach:

1. Analyze existing infrastructure and architectural limitations.
2. Establish functional and non-functional requirements.
3. Evaluate architectural alternatives and trade-offs.
4. Document engineering decisions through Architectural Decision Records.
5. Design component interfaces and execution guarantees.
6. Implement and test incrementally.
7. Benchmark and optimize through reproducible experiments.

Development prioritizes correctness, simplicity, reliability, testability, and measurable performance.

## Performance Evaluation

The planned benchmarking infrastructure will distinguish model-related limitations from software infrastructure bottlenecks.

Four independent experimental configurations will be supported:

| Configuration | AI inference | Media execution |
|---|---|---|
| Software-only | None | Real |
| Model-only | Real | None |
| Simulated inference | Mock | Real |
| Integrated | Real | Real |

Planned evaluation metrics include:

- End-to-end workflow latency.
- Critical-path execution time.
- Queue waiting and scheduling latency.
- Media-processing throughput.
- Worker utilization and resource consumption.
- Artifact publication latency.
- Failure detection and recovery time.
- AI-generated workflow correctness.
- Resource contention between local model inference and media-processing workers.

Experiments will account for concurrent execution rather than simply summing individual task durations.

---

## Getting Started

### Requirements

- Python 3.12.
- FFmpeg and FFprobe available on your `PATH`. The media workflow worker checks
  for software `libx264`, AAC, and MJPEG support.
- Docker with its engine running for PostgreSQL.

Verify FFmpeg installation:

```bash
ffmpeg -version
ffprobe -version
```

### Set Up Python

From the repository root on macOS or Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

### Start PostgreSQL

For a fresh setup, create a local PostgreSQL container. Replace `your_local_password` with a local development password using letters and numbers for compatibility with the example connection URL.

```bash
docker run -d \
  --name mediaqueue-learning-db \
  -e POSTGRES_USER=mediaqueue \
  -e POSTGRES_PASSWORD=your_local_password \
  -e POSTGRES_DB=mediaqueue \
  -p 127.0.0.1:55433:5432 \
  -v mediaqueue-learning-pgdata:/var/lib/postgresql/data \
  postgres:17
```

If the container already exists:

```bash
docker start mediaqueue-learning-db
```

The named volume preserves database files between sessions.

Check database readiness:

```bash
docker exec mediaqueue-learning-db pg_isready \
  -h 127.0.0.1 -U mediaqueue -d mediaqueue
```

Once PostgreSQL reports `accepting connections`, apply the database migrations in order from the repository root:

```bash
docker exec -i mediaqueue-learning-db psql \
  -v ON_ERROR_STOP=1 \
  -U mediaqueue -d mediaqueue < db/001_create_jobs.sql
```

```bash
docker exec -i mediaqueue-learning-db psql \
  -v ON_ERROR_STOP=1 \
  -U mediaqueue -d mediaqueue < db/002_add_job_operation.sql
```

```bash
docker exec -i mediaqueue-learning-db psql \
  --single-transaction -v ON_ERROR_STOP=1 \
  -U mediaqueue -d mediaqueue -f - < db/003_create_workflows.sql
```

For an existing workflow database, stop new claims and drain the workflow
engine before applying migration `004`. It rejects unresolved `running`
workflow tasks. See the [upgrade procedure](docs/architecture/workflow-reliability.md#upgrade).

```bash
docker exec -i mediaqueue-learning-db psql \
  --single-transaction -v ON_ERROR_STOP=1 \
  -U mediaqueue -d mediaqueue -f - < db/004_create_workflow_task_attempts.sql
```

Migration `005` adds artifact metadata. Existing workflows remain control-only.
Retire older workflow worker binaries before submitting artifact-aware workflows.

```bash
docker exec -i mediaqueue-learning-db psql \
  --single-transaction -v ON_ERROR_STOP=1 \
  -U mediaqueue -d mediaqueue -f - < db/005_create_workflow_artifacts.sql
```

Drain old workflow workers before applying `006`. It preserves stored
workflows and attempts. Artifact catalogs require an explicit local storage
binding before work resumes. See [the workflow upgrade runbook](docs/architecture/workflow-operations.md#upgrade-and-bind-storage).

```bash
docker exec -i mediaqueue-learning-db psql \
  --single-transaction -v ON_ERROR_STOP=1 \
  -U mediaqueue -d mediaqueue -f - < db/006_harden_workflow_runtime.sql
```

Migration `007` adds compatibility mappings for legacy uploads and new
thumbnail jobs. Review the drain and startup order when upgrading an
existing installation. [Legacy upgrade procedure](docs/architecture/workflow-api.md#compatibility-and-upgrade)

```bash
docker exec -i mediaqueue-learning-db psql \
  --single-transaction -v ON_ERROR_STOP=1 \
  -U mediaqueue -d mediaqueue -f - < db/007_add_legacy_workflow_mappings.sql
```

Migration `008` adds queue and readiness observations to the existing task and
attempt rows. Historical measurements remain unknown. The performance report
uses these fields to distinguish dependency, retry, and recovery intervals.

```bash
docker exec -i mediaqueue-learning-db psql \
  --single-transaction -v ON_ERROR_STOP=1 \
  -U mediaqueue -d mediaqueue -f - < db/008_observe_workflow_lifecycle.sql
```

Apply each migration only once per database.

### Start the API

In the first terminal:

```bash
source .venv/bin/activate

export DATABASE_URL='postgresql://mediaqueue:your_local_password@127.0.0.1:55433/mediaqueue'
export MEDIAQUEUE_STORAGE_ROOT="$PWD/data/media"

python -m workflow_cli bind-storage --storage-root "$MEDIAQUEUE_STORAGE_ROOT"
python -m uvicorn main:app --host 127.0.0.1 --port 8000
```

Open the [interactive API documentation](http://127.0.0.1:8000/docs).

### Start the Worker

In a second terminal, set the same database URL and use the bound storage
root. Run recovery in a third terminal with the same database URL.

```bash
source .venv/bin/activate

export DATABASE_URL='postgresql://mediaqueue:your_local_password@127.0.0.1:55433/mediaqueue'
export MEDIAQUEUE_STORAGE_ROOT="$PWD/data/media"

python -m workflow_cli worker --queue artifact --registry media.operations:create_operations \
  --storage-root "$MEDIAQUEUE_STORAGE_ROOT" --worker-id media-1
```

```bash
python -m workflow_cli recover
```

Multiple workers can share a bound catalog. Use distinct worker IDs.

## Run a Workflow Through HTTP

Use `POST /sources` with a multipart `file`, inspect `GET /operations`,
and submit a structured graph to `POST /workflows`. The receipt links to
workflow status. Task details and attempt history take `task_id` as a query
parameter. List the official outputs under `/workflows/{workflow_id}/artifacts`
and download through each artifact's `content_url`.

With the API and workers running, the end-to-end example uploads a generated
720p video, compresses two branches, trims a clip, and downloads the media and
verified thumbnails. It also exercises the compatibility route.

```bash
python -m examples.api_workflow --output-dir /tmp/mediaqueue-api-demo
```

For compatibility clients, upload with `POST /uploads` and send the returned
upload ID to `POST /jobs` or `POST /uploads/{upload_id}/thumbnail`. Retrieve
the JPEG with `GET /uploads/{upload_id}/thumbnail`. The synchronous POST
has a bounded wait. A timed-out request links to its persistent job.
Historical files and job IDs remain readable, and `python -m worker` is
available for an explicit, finite drain of existing standalone jobs.
[API reference, request examples, limits, and migration](docs/architecture/workflow-api.md)

## Run a Synthetic Artifact Workflow

Set `DATABASE_URL` to a dedicated demo database with migrations `003` through
`006` applied, then run:

```bash
python -m examples.artifact_workflow --storage-root data/workflow-demo
```

Two workers transform a registered text source. The uppercase branch retries
once, and a fan-in task combines the two official outputs as
`MEDIAQUEUE | mediaqueue`. See the [artifact interfaces and offline cleanup procedure](docs/architecture/workflow-artifacts.md).

## Run a Video Artifact Workflow

Set `DATABASE_URL` to a dedicated demo catalog with migrations `003` through
`006` applied. Bind a local storage root and run the example.

```bash
python -m workflow_cli bind-storage --storage-root data/media-demo
python -m examples.media_workflow --storage-root data/media-demo
```

The example registers a generated video, compresses it, trims a clip, and
generates a JPEG from the published clip. It reports workflow status,
attempt history, official paths, and verified media properties. Pass
`--source /absolute/path/to/video` to use a local video or `--submit-only` to
run the chain with a separate production worker.

```bash
python -m workflow_cli worker --queue artifact --registry media.operations:create_operations \
  --storage-root data/media-demo --worker-id media-1
```

Supported formats, parameter bounds, runtime configuration, and inspection
commands are in [Production Media Operations](docs/architecture/media-operations.md).

## Verify Concurrent Media Execution and Recovery

Use a dedicated local database and let the experiment create its own schema
and managed storage. It runs the seven-task workflow with real CLI workers
and an independent recovery process.

```bash
createdb mediaqueue_experiments
export MEDIAQUEUE_EXPERIMENT_DATABASE_URL='dbname=mediaqueue_experiments'
python -m examples.parallel_media_workflow --workload moderate --workers 2 --report /tmp/media-parallel.json
python -m examples.parallel_media_workflow --workload representative --scenario encoding --report /tmp/media-recovery.json
```

The report includes frame-progress evidence of encoding overlap, attempt
history, output digests, and reconciliation findings. The harness cleans
up its temporary resources and its own processes. See instructions for
the capability, publication, and shutdown scenarios in
[Concurrent Media Workflow Verification](docs/architecture/media-workflow-verification.md).

## Measure Workflow Performance

With the development requirements installed, run the linear, parallel, API,
and recovery demonstrations plus a small telemetry overhead check. Use a
dedicated local experiment database and a fresh output directory.

```bash
export MEDIAQUEUE_EXPERIMENT_DATABASE_URL='dbname=mediaqueue_experiments'
python -m examples.performance_workflow --output-dir /tmp/mediaqueue-7a
```

The demonstration writes lifecycle reports, process-local JSONL traces, and
optional resource samples. For a workflow in an existing catalog migrated
through `008`, run `python -m performance "$WORKFLOW_ID"` with `DATABASE_URL`
set. Configure `MEDIAQUEUE_TELEMETRY_DIR` to enable local traces and
`MEDIAQUEUE_TELEMETRY_MODE=detail` for additional spans. See the [metric dictionary and runbook](docs/architecture/performance-instrumentation.md).

## Benchmark Software-only Workflows

The benchmark uses the same seven-task DAG at three source sizes, with one,
two, or four production worker processes. It also compares direct FFmpeg with
standalone handlers and measures HTTP latency, telemetry overhead, and
resources in separate trial groups. Use the dedicated experiment catalog and
a fresh output path for either command.

```bash
export MEDIAQUEUE_EXPERIMENT_DATABASE_URL='dbname=mediaqueue_experiments'
python -m examples.benchmark --smoke --output-dir data/benchmarks/smoke-7b
python -m examples.benchmark --output-dir data/benchmarks/7b-repeat
python -m examples.benchmark.figures data/benchmarks/7b-repeat
```

The full suite records the ordering seed, fixture digests, raw trial results,
statistical summaries, and plots. Use `--resume` with the same output directory
after an interruption. [Benchmark methodology and reproduction commands](docs/architecture/software-only-benchmarking.md)

## Operate Workflow Workers

Use `python -m workflow_cli worker` with a trusted handler registry and run
`python -m workflow_cli recover` in a separate process. Match artifact workers
to the bound local storage root. The `unavailable` command reports queued tasks
unmatched by a registry. The `reconcile` command inventories source files,
official outputs, and orphan candidates before offline cleanup. Commands,
signal handling, and configuration examples are in the
[workflow operations runbook](docs/architecture/workflow-operations.md).

## Run the Tests

With the virtual environment active:

```bash
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

Media tests use small FFmpeg-generated MP4/MOV fixtures and temporary storage.
The full suite requires the same FFmpeg and FFprobe capabilities as a media worker.

To include PostgreSQL integration tests, set `MEDIAQUEUE_TEST_DATABASE_URL`
to a dedicated database named `mediaqueue_test`. The integration fixtures
apply their migrations in temporary schemas. The test role needs permission
to create schemas in that database.

Set `MEDIAQUEUE_RUN_MEDIA_EXPERIMENTS=1` for the opt-in four-worker and
real-process fault tests. The routine suite uses lightweight clips.
[Experiment test commands](docs/architecture/media-workflow-verification.md#regression-tests)

For a manual test of worker failure handling, upload a text file and submit a thumbnail job. The job should transition to `failed`, with the FFmpeg error reported in the worker terminal.

## Current Limitations

- The local API uses a trusted catalog. Public deployment requires authentication, authorization, tenant isolation, and resource quotas.
- Workflow leases fence database updates. An old handler can continue performing external side effects after lease expiry.
- Killing a worker abruptly can leave its FFmpeg subprocess active. Verify
  process quiescence before moving or cleaning its files.
- A hung handler can keep renewing its lease while its heartbeat thread is healthy.
- Production handlers inspect actual streams and generated outputs. Whole-file
  verification and content digests remain future work.
- The production media input policy covers selected local MP4/MOV formats with
  one video track and optional mono or stereo audio.
- Artifact storage is local and orphan cleanup is offline.
- The historical jobs table has its original status model. New compatibility jobs use workflow attempts and leases.
- General workflow submission creates a new workflow for every accepted request.
- Detailed timing exports are local and best effort. An interrupted process can leave gaps, which the report flags against the durable lifecycle observations.

These limitations motivate the ongoing development of the workflow execution infrastructure.

## Development Roadmap

- **Execution foundation.** The local API, deterministic engine, production media handlers, and recovery experiments are implemented.
- **Experimental foundation.** Workflow instrumentation and a reproducible software-only benchmark suite are available.
- **Multimodal understanding.** Add audio and frame extraction, timestamped speech, scene and event recognition, temporal indexing, and semantic retrieval.
- **Agentic orchestration.** Add interchangeable providers, structured tool selection, analysis-dependent editing, replanning, provenance, and budgets.
- **Product and research evaluation.** Add natural-language interaction and compare software-only, model-only, simulated-inference, and integrated workloads.

## License

See [LICENSE](LICENSE) for licensing information.
