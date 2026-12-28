# Legacy API audit before Milestone 6C

This describes the pre-integration behavior from the checked-out implementation.

| Method and route | Request | Successful response | Other behavior |
|---|---|---|---|
| `GET /` | None | 200 `{"message":"functional"}` | Service welcome |
| `GET /health` | None | 200 `{"status":"ok"}` | Liveness response |
| `POST /uploads` | Multipart `file` | 200 `{filename, upload_id, content_type}` | A server-generated UUID as 32 lowercase hex characters, with the original filename and MIME type echoed as metadata |
| `POST /uploads/{upload_id}/thumbnail` | UUID path, empty body | 200 `{upload_id, thumbnail_filename}` | 404 for missing upload, 409 for existing JPEG, 500 for FFmpeg failure, timeout or missing output |
| `GET /uploads/{upload_id}/thumbnail` | UUID path | 200 `image/jpeg` file response | 404 if JPEG is absent |
| `POST /jobs` | JSON `{upload_id, operation?}` | 202 `{job_id, operation, status:"queued"}` | Default operation `thumbnail`. Missing upload returns 404. Recognized `compress` and `transcribe` return 501. Invalid UUIDs or operation values return 422. |
| `GET /jobs/{job_id}` | UUID path | 200 `{job_id, upload_id, operation, status, created_at, error}` | 404 for an unknown job. JSON UUIDs are hyphenated. |

Original uploads are in `data/uploads/<uuid-hex>`. Thumbnails are in
`data/thumbnails/<uuid-hex>.jpg`. The synchronous endpoint previously called
FFmpeg at one second with a 30-second subprocess timeout. The standalone
worker claimed `queued` jobs transactionally and used the same generator.
Historical job states are `queued`, `running`, `succeeded`, and `failed`.
These rows have timestamps and an error message, with execution attempts,
leases, and authoritative artifact metadata belonging to the separate
workflow infrastructure.

## Milestone 6B audit

The experiment runner creates a fresh schema and storage namespace and starts
independent CLI workers and recovery. Its test registry checks the schema and
bound root before installing instrumentation. Separate checkpoints hold the
encoder, the prepared-file result, or the uncommitted publication transaction.
The intermediate supervisor tracks actual FFmpeg frame progress and retains
the child handle so it can terminate and reap its own subprocess after a
worker crash. The runner owns its workers, waits for cleanup, and restricts
quarantine to offline reconciliation of its disposable catalog.

These checks verify concurrent encoding, elapsed lease recovery, prepared-copy
isolation, transaction rollback, graceful drain, and preservation of official
results. Automatic cleanup after an abrupt production worker exit is still an
operational limitation. The API integration reuses the production registry
and execution paths. [6B verification](media-workflow-verification.md)
