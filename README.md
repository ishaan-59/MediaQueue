# MediaQueue

**AI-Assisted Media Workflow Execution Platform — In Development**

MediaQueue is a media-processing and workflow execution platform built with Python, FastAPI, PostgreSQL, and FFmpeg.

The project aims to enable natural-language-driven media processing through a reliable, dependency-aware execution engine capable of orchestrating complex workflows, concurrent operations, and AI-generated editing plans.

## Project Vision

MediaQueue aims to support natural-language instructions such as:

- Compress a video while maintaining visual quality.
- Remove unnecessary pauses and selected sections.
- Generate and embed subtitles.
- Convert long-form videos into short-form content.
- Execute multiple dependent media-processing operations within a single workflow.

An interchangeable AI planning layer will translate user instructions into structured workflow plans that deterministic software validates, schedules, executes, and monitors.

The execution infrastructure is designed to operate independently of AI models.

## Current Capabilities

- REST API built with FastAPI.
- Local media upload and artifact storage.
- Persistent PostgreSQL-backed job queue.
- Asynchronous background job processing.
- Concurrent worker coordination using `FOR UPDATE SKIP LOCKED`.
- Transactional job claiming.
- Synchronous and asynchronous thumbnail generation.
- Job status tracking and error reporting.
- Automated testing using Pytest.

## Active Development

Development currently focuses on designing a reliable, dependency-aware workflow execution infrastructure before integrating AI planning capabilities.

| Capability | Status |
|---|---|
| Existing system architecture audit | Completed |
| Component architecture documentation | Completed |
| Task state machine | Drafted |
| Architectural Decision Records | In progress |
| DAG-based workflow representation | Planned |
| Dependency-aware scheduling | Planned |
| Atomic and idempotent state transitions | Planned |
| Worker heartbeats and job leasing | Planned |
| Bounded retries and failure recovery | Planned |
| Execution-attempt isolation | Planned |
| Intermediate artifact management | Planned |
| Failure propagation | Planned |
| Performance instrumentation | Planned |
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

MediaQueue currently follows a producer–consumer architecture. FastAPI submits processing jobs to PostgreSQL, while independently running workers claim and execute available jobs.

PostgreSQL maintains persistent execution state, while the local filesystem stores uploaded media and generated artifacts.

Database transactions and row-level locking coordinate concurrent job claiming and prevent multiple workers from simultaneously claiming the same queued job.

The planned architecture extends this foundation through Directed Acyclic Graphs (DAGs), dependency resolution, fault-tolerant execution, and intermediate artifact management.

### Architecture Documentation

- [Existing Component Architecture](docs/architecture/component_architecture.drawio)
- [Proposed Task State Machine](docs/architecture/mediaqueue_v2_task_state_machine.svg)
- [Architectural Decision Records](docs/decisions/)
- [ADR 001: Unified Execution Infrastructure](docs/decisions/001-unified-execution.md)

### Proposed Task State Machine

![MediaQueue Task State Machine](docs/architecture/mediaqueue_v2_task_state_machine.svg)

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
- FFmpeg available on your `PATH`.
- Docker with its engine running for PostgreSQL.

Verify FFmpeg installation:

```bash
ffmpeg -version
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

Apply each migration only once per database.

### Start the API

In the first terminal:

```bash
source .venv/bin/activate

export DATABASE_URL='postgresql://mediaqueue:your_local_password@127.0.0.1:55433/mediaqueue'

python -m uvicorn main:app --reload
```

Open the [interactive API documentation](http://127.0.0.1:8000/docs).

### Start the Worker

In a second terminal, from the repository root:

```bash
source .venv/bin/activate

export DATABASE_URL='postgresql://mediaqueue:your_local_password@127.0.0.1:55433/mediaqueue'

python -m worker
```

The worker checks for available jobs every two seconds when idle.

Multiple worker processes can be started independently. PostgreSQL row-level locking coordinates concurrent job claiming.

## Run an Asynchronous Thumbnail Job

1. Open the interactive API documentation.
2. Use `POST /uploads` to upload a video longer than one second.
3. Copy the returned `upload_id`.
4. Submit a job using `POST /jobs`:

```json
{
  "upload_id": "YOUR-UPLOAD-ID",
  "operation": "thumbnail"
}
```

5. The API responds with `202 Accepted`, a job ID, and the initial queued status.
6. Use `GET /jobs/{job_id}` to monitor execution.
7. Once the job succeeds, retrieve the thumbnail using:

```text
http://127.0.0.1:8000/uploads/<upload_id>/thumbnail
```

Use the upload ID for artifact retrieval and the job ID for status retrieval. For UUID path fields in the interactive documentation, use the hyphenated `8-4-4-4-12` format.

### Current Job Lifecycle

```text
queued → running → succeeded
                 → failed
```

The current worker implements thumbnail generation. Compression and transcription are recognized operation types but are not yet implemented as worker handlers.

## Generate a Thumbnail Directly

MediaQueue currently also supports synchronous thumbnail generation.

With the API running:

1. Upload a fresh video using `POST /uploads`.
2. Call `POST /uploads/{upload_id}/thumbnail`.
3. Wait for FFmpeg to finish processing.
4. Retrieve the generated JPEG using `GET /uploads/{upload_id}/thumbnail`.

Uploads are stored in `data/uploads`, while generated thumbnails are stored in `data/thumbnails`.

Each upload currently has one thumbnail filename. Repeated direct generation requests return `409 Conflict`, and retrieving a missing thumbnail returns `404 Not Found`.

The proposed architecture will unify media processing under a common asynchronous worker-based execution infrastructure.

## API Reference

| Method | Endpoint | Description |
|---|---|---|
| GET | `/` | Welcome response |
| GET | `/health` | Basic API health check |
| POST | `/uploads` | Upload media |
| POST | `/jobs` | Submit a background processing job |
| GET | `/jobs/{job_id}` | Retrieve job status and errors |
| POST | `/uploads/{upload_id}/thumbnail` | Generate a thumbnail synchronously |
| GET | `/uploads/{upload_id}/thumbnail` | Retrieve a generated thumbnail |

## Run the Tests

With the virtual environment active:

```bash
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

The thumbnail tests use FFmpeg-generated sample media and temporary file storage.

For a manual test of worker failure handling, upload a text file and submit a thumbnail job. The job should transition to `failed`, with the FFmpeg error reported in the worker terminal.

## Current Limitations

- Jobs cannot express dependencies on other jobs.
- Workers do not implement lease-based crash recovery.
- Failed jobs are not automatically retried.
- Intermediate artifacts cannot be explicitly referenced by downstream tasks.
- Synchronous and asynchronous execution paths remain separate.
- Job state transitions lack comprehensive database-level safeguards.
- Performance instrumentation is limited.

These limitations motivate the ongoing development of the workflow execution infrastructure.

## Development Roadmap

### Phase 1 — Software Architecture and Infrastructure Design

- System architecture audit.
- Functional and non-functional requirements.
- Architectural Decision Records.
- DAG representation and validation.
- Task state machine.
- Workflow persistence and execution architecture.

### Phase 2 — Deterministic Workflow Execution

- Dependency-aware scheduling.
- Concurrent worker coordination.
- Atomic and idempotent state transitions.
- Failure propagation.
- Retries, leases, and crash recovery.
- Artifact isolation and publication.

### Phase 3 — Media Operation Expansion

- Video compression.
- Trimming, cropping, and resizing.
- Audio extraction and processing.
- Transcription and subtitle generation.
- Subtitle embedding.

### Phase 4 — AI Planning Integration

- Natural-language workflow generation.
- Structured editing plans.
- Plan validation.
- Interchangeable model providers.
- Transcript-based and semantic media editing.

### Phase 5 — Experimental Evaluation and Optimization

- Software-only benchmarking.
- Model-only benchmarking.
- Simulated inference experiments.
- Integrated workflow evaluation.
- Scheduling policy comparisons.
- Critical-path analysis.
- Resource contention analysis.
- Evaluation on Apple Silicon and NVIDIA Jetson hardware.

## License

See [LICENSE](LICENSE) for licensing information.