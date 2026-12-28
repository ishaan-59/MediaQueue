"""Compatibility aliases and bounded thumbnail waiting over artifact workflows."""

import os
import stat
from pathlib import Path
from time import monotonic, sleep
from uuid import UUID

import psycopg
from fastapi import HTTPException
from psycopg.rows import dict_row

from api.http import APIError, maximum_upload_bytes
from artifact_storage import ArtifactError, ArtifactStorage
from media.operations import CONTRACTS, THUMBNAIL, VIDEO_TYPE
from telemetry import span, transaction
from workflow_artifacts import get_published_artifact, register_source_in_transaction, require_artifact_storage
from workflow_spec import SourceRef, TaskSpec
from workflow_store import insert_artifact_workflow


TIMESTAMP_MICROSECONDS = 1_000_000
TASK_ID = "thumbnail"


def _historical_file(path: Path) -> Path | None:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ArtifactError("Historical media path is not a regular file with one link")
    return path


def historical_thumbnail(root: Path, upload_id: UUID) -> Path | None:
    return _historical_file(root / f"{upload_id.hex}.jpg")


def check_upload(db: str, uploads: Path, upload_id: UUID) -> None:
    with psycopg.connect(db) as conn:
        if conn.execute("SELECT 1 FROM legacy_upload_sources WHERE upload_id = %s", (upload_id,)).fetchone():
            return
    if _historical_file(uploads / upload_id.hex) is None:
        raise HTTPException(404, "Upload not found")


def _register_historical_upload(conn, storage, path: Path, upload_id: UUID) -> UUID:
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except FileNotFoundError as exc:
        raise HTTPException(404, "Upload not found") from exc
    except OSError as exc:
        raise ArtifactError("Cannot open historical upload") from exc
    with os.fdopen(descriptor, "rb") as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
            raise ArtifactError("Historical upload is not a regular file with one link")
        if not before.st_size:
            raise APIError(422, "invalid_upload", "Historical upload is empty.")
        if before.st_size > maximum_upload_bytes():
            raise APIError(413, "request_too_large", "Historical upload exceeds the configured upload limit.")
        source_id = register_source_in_transaction(conn, storage, stream, VIDEO_TYPE)
        after = os.fstat(stream.fileno())
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise ArtifactError("Historical upload changed during registration")
    conn.execute("INSERT INTO legacy_upload_sources VALUES (%s, %s)", (upload_id, source_id))
    return source_id


_THUMBNAIL_MATCH = """
    SELECT mapping.workflow_id, task.status FROM legacy_thumbnail_workflows AS mapping
    JOIN workflow_tasks AS task USING (workflow_id, task_id)
    WHERE mapping.upload_id = %s AND mapping.contract_fingerprint = %s AND mapping.timestamp_microseconds = %s
"""


def enqueue_thumbnail(db: str, storage: ArtifactStorage, uploads: Path, thumbnails: Path, upload_id: UUID) -> dict:
    with span("legacy.submission") as timing, transaction(psycopg.connect(db), timing) as conn:
        require_artifact_storage(conn, storage)
        # This covers first registration as well as concurrent job and thumbnail POSTs.
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"mediaqueue:upload:{upload_id}",))
        source = conn.execute("""
            SELECT artifact.artifact_id, artifact.storage_key, artifact.size_bytes
            FROM legacy_upload_sources AS alias JOIN source_artifacts AS artifact ON alias.source_artifact_id = artifact.artifact_id
            WHERE alias.upload_id = %s
        """, (upload_id,)).fetchone()
        historical_job = None
        if source is None:
            path = _historical_file(uploads / upload_id.hex)
            if path is None:
                raise HTTPException(404, "Upload not found")
            historical_job = conn.execute("""
                SELECT job_id FROM jobs WHERE upload_id = %s AND operation = 'thumbnail'
                    AND status IN ('queued', 'running') ORDER BY created_at, job_id LIMIT 1
            """, (upload_id,)).fetchone()
        else:
            source_id, key, size = source
            storage.resolve(key, size)

        match = conn.execute(
            _THUMBNAIL_MATCH + " AND task.status IN ('queued', 'running', 'succeeded')",
            (upload_id, THUMBNAIL.fingerprint, TIMESTAMP_MICROSECONDS),
        ).fetchone()
        if match is not None:
            timing.bind(workflow_id=match[0])
            timing.set(reused=True)
            return {"job_id": match[0], "operation": "thumbnail", "status": match[1]}
        if historical_thumbnail(thumbnails, upload_id) is not None:
            raise HTTPException(409, "Thumbnail already exists")
        if historical_job is not None:
            raise APIError(409, "legacy_job_in_progress", "Resolve the existing standalone thumbnail job first.",
                           headers={"Location": f"/jobs/{historical_job[0]}"})
        if source is None:
            source_id = _register_historical_upload(conn, storage, path, upload_id)

        workflow_id = insert_artifact_workflow(conn, [
            TaskSpec(TASK_ID, THUMBNAIL.operation, {"video": SourceRef(source_id)},
                     {"timestamp_seconds": TIMESTAMP_MICROSECONDS / 1_000_000}),
        ], CONTRACTS)
        conn.execute("""
            INSERT INTO legacy_thumbnail_workflows (workflow_id, upload_id, contract_fingerprint, timestamp_microseconds)
            VALUES (%s, %s, %s, %s)
        """, (workflow_id, upload_id, THUMBNAIL.fingerprint, TIMESTAMP_MICROSECONDS))
        timing.bind(workflow_id=workflow_id)
        timing.set(reused=False)
        return {"job_id": workflow_id, "operation": "thumbnail", "status": "queued"}


def get_job_status(db: str, job_id: UUID) -> dict:
    with psycopg.connect(db, row_factory=dict_row) as conn:
        active = conn.execute("""
            SELECT mapping.workflow_id AS job_id, mapping.upload_id, 'thumbnail' AS operation,
                   task.status, workflow.created_at,
                   CASE WHEN task.status = 'failed' THEN 'Thumbnail generation failed' END AS error
            FROM legacy_thumbnail_workflows AS mapping JOIN workflow_tasks AS task USING (workflow_id, task_id)
            JOIN workflows AS workflow USING (workflow_id) WHERE mapping.workflow_id = %s
        """, (job_id,)).fetchone()
        if active is not None:
            return active
        historical = conn.execute("""
            SELECT job_id, upload_id, operation, status, created_at,
                   CASE WHEN error IS NOT NULL THEN 'Thumbnail generation failed' END AS error
            FROM jobs WHERE job_id = %s
        """, (job_id,)).fetchone()
    if historical is None:
        raise HTTPException(404, "Job not found")
    return historical


def _official_thumbnail(db: str, storage: ArtifactStorage, workflow_id: UUID) -> Path:
    artifact = get_published_artifact(db, storage, workflow_id, TASK_ID, "image")
    if artifact is None:
        raise ArtifactError("Successful thumbnail task has no authoritative output")
    return artifact.path


def get_thumbnail_path(db: str, storage: ArtifactStorage, upload_id: UUID) -> Path:
    with psycopg.connect(db) as conn:
        require_artifact_storage(conn, storage)
        row = conn.execute(
            _THUMBNAIL_MATCH + " AND task.status = 'succeeded'",
            (upload_id, THUMBNAIL.fingerprint, TIMESTAMP_MICROSECONDS),
        ).fetchone()
    if row is None:
        raise HTTPException(404, "Thumbnail not found")
    return _official_thumbnail(db, storage, row[0])


def wait_for_thumbnail(db: str, storage: ArtifactStorage, job_id: UUID, seconds: int) -> None:
    with span("legacy.wait", workflow_id=job_id) as timing:
        _wait_for_thumbnail(db, storage, job_id, seconds, timing)


def _wait_for_thumbnail(db, storage, job_id, seconds, timing):
    deadline = monotonic() + seconds
    with timing.phase("connect_ns"):
        connection = psycopg.connect(db, autocommit=True)
    polls = poll_sql_ns = 0
    with connection as conn:
        while monotonic() < deadline:
            before = timing.stamp()
            polls += 1
            status, = conn.execute(
                "SELECT status FROM workflow_tasks WHERE workflow_id = %s AND task_id = %s", (job_id, TASK_ID),
            ).fetchone()
            if before is not None:
                poll_sql_ns += timing.stamp() - before
                timing.set(poll_count=polls, poll_sql_ns=poll_sql_ns, last_status=status)
            if status == "succeeded":
                _official_thumbnail(db, storage, job_id)
                return
            if status == "failed":
                raise HTTPException(500, "Thumbnail generation failed")
            remaining = deadline - monotonic()
            if remaining > 0:
                sleep(min(remaining, 0.1))
    timing.set(result="timeout")
    raise APIError(504, "thumbnail_wait_timeout", "Thumbnail generation timed out.",
                   headers={"Location": f"/jobs/{job_id}"})
