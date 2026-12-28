# Local workflow service API

FastAPI validates HTTP representations, registers managed sources, and
submits typed DAGs transactionally. The independent worker CLI claims,
executes, and publishes their tasks. Recovery runs in a separate process.
The current API accepts structured workflows using the production media
contracts. The trust boundary is a local development service.

## Endpoints

Swagger UI at `/docs`, ReDoc at `/redoc`, and `/openapi.json` describe the
request and response models. API response URLs are relative to the service.

| Request | Result |
|---|---|
| `POST /sources?artifact_type=video` | Register one multipart `file`, with HTTP 201 and a source metadata URL in `Location`. `video` is the default. |
| `GET /sources/{artifact_id}` | Source ID, declared type, registered size, and registration time. |
| `GET /operations` | Known submission contracts with revisions, fingerprints, slot types, parameter bounds, defaults, and ordering rules. Live worker availability is `unknown`. |
| `POST /workflows` | Submit the entire graph and receive HTTP 202, a workflow ID, `pending` initial status, creation time, and status URL. |
| `GET /workflows/{workflow_id}` | Coherent workflow and task snapshot with aggregate status and counts by state. |
| `GET /workflows/{workflow_id}/tasks?task_id=...` | One logical task with dependency and output information, the pinned contract, and parameters. |
| `GET /workflows/{workflow_id}/attempts?task_id=...` | Ordered execution attempts for one task, including authorized failure categories, worker IDs, heartbeat and lease times, and finish times. |
| `GET /workflows/{workflow_id}/artifacts` | Official and present published outputs for that workflow. |
| `GET /artifacts/{artifact_id}` | One official artifact's type, producing workflow, task, attempt, named output, byte size, publication time, and content URL. |
| `GET /artifacts/{artifact_id}/content` | Stream bytes with the declared output content type and HTTP byte-range support. |

The task-specific reads take the original task ID as a query parameter. This
preserves IDs with slashes without ambiguity between route names and IDs.
`POST /workflows` accepts named `source` or `task_output` binding objects
and an optional `control_dependencies` list per task. Every task-output input
infers a data dependency. Parameter types, bounds, and cross-parameter rules
come from the worker's contract declarations. An optional parameter may be
omitted. In contract discovery, a `null` default for `max_height` describes
an uncapped omitted value.

The workflow status endpoint uses one repeatable-read snapshot for creation
time, task states, attempt counts, and official output IDs. The counts report
logical states. A retryable or expired attempt can return the task to `queued`
while the workflow remains `running`. The attempt history endpoint exposes
bounded, engine-defined descriptions. FFmpeg diagnostics and storage paths
are internal. The task status output ID represents committed publication.
Artifact reads also validate the physical file.

## Make a request

The following commands assume the local stack is running. Register a file and
substitute the returned UUID for `SOURCE_UUID` in the workflow request.

```bash
api=http://127.0.0.1:8000
curl --fail-with-body -F 'file=@/absolute/path/source.mp4' "$api/sources"
curl --fail-with-body "$api/operations"
curl --fail-with-body -H 'Content-Type: application/json' --data-binary @- "$api/workflows" <<'JSON'
{
  "tasks": [
    {
      "task_id": "compress",
      "operation": "media.compress",
      "inputs": {"video": {"kind": "source", "artifact_id": "SOURCE_UUID"}},
      "parameters": {"max_height": 720}
    },
    {
      "task_id": "thumbnail",
      "operation": "media.thumbnail",
      "inputs": {"video": {"kind": "task_output", "task_id": "compress", "output_name": "video"}},
      "parameters": {"timestamp_seconds": 1}
    }
  ]
}
JSON
```

An accepted response has the following shape. The status can advance as
soon as the workers see the committed graph.

```json
{
  "workflow_id": "01996f2b-86e3-4b06-95d1-7214fd32db65",
  "status": "pending",
  "created_at": "2026-12-27T12:00:00Z",
  "status_url": "/workflows/01996f2b-86e3-4b06-95d1-7214fd32db65"
}
```

```bash
curl "$api/workflows/$workflow_id"
curl --get --data-urlencode 'task_id=compress' "$api/workflows/$workflow_id/tasks"
curl --get --data-urlencode 'task_id=compress' "$api/workflows/$workflow_id/attempts"
curl "$api/workflows/$workflow_id/artifacts"
curl --fail-with-body -o output.mp4 "$api/artifacts/$artifact_id/content"
curl -i -H 'Range: bytes=0-63' "$api/artifacts/$artifact_id/content"
```

Each general submission creates a distinct workflow. Retry execution and
repeated HTTP submission are separate. Clients can keep the receipt and
poll its status. General submission has no durable idempotency key. The
compatibility thumbnail routes reuse a matching workflow under the policy
below.

## Uploads and retrieval

Both upload routes accept one multipart file. The API counts actual request
bytes before JSON parsing or while parsing the multipart stream, including
when no reliable content length is available. Multipart bodies have a limit
equal to the file limit plus 64 KiB of framing. Multipart part headers
have a 16 KiB budget. A file must fit the exact file limit and be nonempty.
Starlette spools larger uploads to temporary storage,
then managed registration incrementally copies the file to its atomic
destination. New legacy uploads get one managed copy. A registration failure
can leave a copy without a ledger row, which is inventoried by reconciliation.
Original filenames and HTTP MIME values are metadata only. Media inspection
and codec policy apply during execution. [Supported media policy](media-operations.md#input-policy)

Artifact lookups join the official publication ledger to the succeeded
producing task and attempt. The API checks the bound namespace and validates
the file through the managed storage resolver before returning metadata or
sending bytes. It uses server-generated UUIDs. File responses send MP4 as
`video/mp4` and JPEG as `image/jpeg`, with generic binary media for
other artifact types. Starlette handles streaming and byte ranges, including
206 for a valid partial response and 416 for an unsatisfiable range. The
bound storage root is trusted local infrastructure. Stop readers and writers
before storage maintenance that can move authoritative files.
[Starlette file responses](https://www.starlette.io/responses/#fileresponse)

## Errors and configuration

General API errors carry a machine-readable `code` and a short `detail`.
Model errors can add sanitized issue locations and types. Compatibility
routes retain prior plain `detail` responses for their established conflicts
and failures. File-range errors use Starlette's HTTP range responses.

| Status | Meaning and representative codes |
|---|---|
| 400 | Malformed uploads or content length, including `malformed_upload`. |
| 404 | Unknown source, workflow, task, or official artifact. |
| 409 | A compatibility thumbnail already exists, or a historical job is still queued or running. |
| 413 | The actual request, upload, task count, dependency declarations, or parameter payload exceeds a limit. |
| 422 | Invalid representation, structural graph, semantic bindings or parameters, or unsupported operation. |
| 500 | Storage integrity error, unexpected database error, or failed compatibility execution. |
| 501 | Historical `/jobs` operation values `compress` and `transcribe`. Use `POST /workflows` for supported production compression. |
| 503 | Database or storage unavailable, unbound namespace, invalid configuration, or unavailable temporary upload storage. |
| 504 | The synchronous thumbnail polling budget elapsed. Follow `Location` to the persistent job. |

| Setting | Default and meaning |
|---|---|
| `DATABASE_URL` | Required for database operations. |
| `MEDIAQUEUE_STORAGE_ROOT` | Required for managed operations. Use the catalog's bound local root. |
| `MEDIAQUEUE_MAX_UPLOAD_BYTES` | 536,870,912 bytes per file. |
| `MEDIAQUEUE_MAX_WORKFLOW_BYTES` | 262,144 JSON request bytes. Also bounds the legacy job request. |
| `MEDIAQUEUE_MAX_WORKFLOW_TASKS` | 64 tasks. |
| `MEDIAQUEUE_MAX_WORKFLOW_DEPENDENCIES` | 256 declared control dependencies and task-output bindings combined. |
| `MEDIAQUEUE_MAX_TASK_PARAMETER_BYTES` | 8,192 bytes of compact UTF-8 JSON per task. |
| `MEDIAQUEUE_THUMBNAIL_WAIT_SECONDS` | 30 seconds of synchronous result polling after persistence, configurable up to 120. Database calls have separate bounded connection and statement settings. |

Task IDs are at most 256 UTF-8 bytes, operation identifiers at most 96
characters, and slot names at most 64 characters. API workflows use the
engine's default budget of three attempts. The service accepts uploaded
bytes. Registry imports are operator-configured in the worker CLI. Bind the
development API to loopback. Public deployment requires authentication,
authorization, tenant isolation, aggregate quotas, and explicit origin policy.

## Compatibility and upgrade

1. Stop the old API from accepting new standalone jobs. Stop all prior
   standalone workers after draining their in-flight work. Review the
   historical `running` rows separately. A running historical row is
   evidence of a claim, without information about attempt ownership or
   whether FFmpeg finished.
2. Apply migrations through `007` once, in order. Migration `007` adds two
   mapping tables. Existing jobs, files, workflow definitions and attempts
   are preserved. For a previously bound catalog use the same root. For
   a fresh catalog bind the chosen root before starting the service.
3. If confirmed legacy thumbnail jobs are still queued, run the finite
   historical drain `python -m worker` against the old job catalog before
   opening the API to new requests. The drain leaves historical `running`
   rows alone. Perform manual recovery offline after confirming the previous
   worker and subprocess are quiescent and reviewing its historical file.
   Start the API, production worker, and independent recovery.

New `POST /uploads` responses keep the legacy JSON shape and hexadecimal
upload ID. The compatibility upload ID aliases a managed source. A legacy
file in `data/uploads/<uuid-hex>` is lazily adopted on first thumbnail
submission. The transaction takes a lock scoped to the upload, registers the
source if needed, and commits its mapping with the workflow and thumbnail
mapping. Concurrent submissions with the same upload, fingerprint, and
one-second timestamp share an active or successful logical job. A new
explicit submission after a failed workflow can create a new job. Old IDs
remain readable. If an original upload still has a queued or running
standalone job, both submission routes return 409 and point to its
`/jobs/{job_id}` status. This keeps the two queues from processing the
same thumbnail during cutover.

The two thumbnail submission routes use a named one-task
`media.thumbnail` workflow with an explicit one-second timestamp. The
synchronous POST waits for workers and returns the legacy
`{upload_id, thumbnail_filename}` when it succeeds. The filename is a
compatibility label. Retrieve the JPEG from the existing GET route. A
polling timeout returns 504 and the job URL, leaving the workflow to its
existing attempt and lease policy. `POST /jobs` returns 202 and the current
state of the new or reused job. A successful reused job can already report
`succeeded`.

Historical JPEGs in `data/thumbnails/<uuid-hex>.jpg` remain accessible
through the compatibility GET route. A historical JPEG without a workflow
mapping gives 409 on another thumbnail submission, including through
`POST /jobs`. A finished workflow gives 409 on the synchronous POST and can
be reused through `POST /jobs`. New processing uses the documented production
media policy, which is narrower than the original standalone command.
Historical files remain in their original locations. New uploads and
thumbnails use managed paths. Historical job errors are exposed using the
stable failure description.

Recovery after a failed cutover starts from the authoritative PostgreSQL
catalog and its bound files. Inspect the mappings and reconcile uncertain
registrations before moving files. Keep migration `007` and its mappings
when rolling forward or restoring from backup. Older binaries cannot see
new managed upload IDs or execute mapped jobs on the standalone queue.
[Pre-integration compatibility audit](api-legacy-audit.md)

## Reproduce the HTTP demonstration

Use a fresh local demonstration database and a dedicated root. The shell
connections in each terminal must use the same catalog. From the repository
root, with the virtual environment active, run the following setup.

```bash
createdb mediaqueue_api_demo
export DATABASE_URL='dbname=mediaqueue_api_demo'
export MEDIAQUEUE_STORAGE_ROOT="$PWD/data/api-demo"
for migration in db/00[1-7]_*.sql; do
  psql "$DATABASE_URL" -X --single-transaction -v ON_ERROR_STOP=1 -f "$migration" || exit 1
done
python -m workflow_cli bind-storage --storage-root "$MEDIAQUEUE_STORAGE_ROOT"
python -m uvicorn main:app --host 127.0.0.1 --port 8000
```

Start two media workers and recovery in separate terminals. Adjust the
worker ID for the second process.

```bash
python -m workflow_cli worker --queue artifact --registry media.operations:create_operations \
  --storage-root "$MEDIAQUEUE_STORAGE_ROOT" --worker-id api-media-1
python -m workflow_cli recover
```

Run the HTTP client against the live service. It uploads a generated 720p
video, discovers contracts, submits a five-task graph, polls it, inspects
attempts, and downloads and probes the outputs. It then submits a synchronous
compatibility thumbnail and verifies the related single-task workflow.

```bash
python -m examples.api_workflow --url http://127.0.0.1:8000 --output-dir /tmp/mediaqueue-api-demo
```

The output directory contains the downloaded files and `report.json` with
requests, worker identities, attempt IDs, artifact IDs, media properties,
and compatibility evidence. See the [worker runbook](workflow-operations.md)
for lifecycle and reconciliation procedures.
