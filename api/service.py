"""Application services for submission, coherent workflow reads and official media."""

import json
from collections import Counter
from pathlib import Path
from uuid import UUID

import psycopg
from psycopg.rows import dict_row

from api.http import APIError, SubmissionLimits
from api.models import WorkflowSubmission
from artifact_storage import ArtifactStorage
from media.operations import CONTRACTS, OPERATION_DEFAULTS, VIDEO_TYPE
from telemetry import span, transaction
from workflow_artifacts import OFFICIAL_ARTIFACTS_SQL, register_source_in_transaction, require_artifact_storage
from workflow_engine import _FAILURE_DESCRIPTIONS, _derive_workflow_status
from workflow_spec import TaskOutputRef
from workflow_store import insert_artifact_workflow


_OPERATION_INFO = {
    "media.thumbnail": ("Extract a single JPEG from a video.", [
        "The requested timestamp must precede the video end and have a decodable frame in the seek window.",
    ]),
    "media.compress": ("Encode an H.264 MP4 with optional resizing.", [
        "Resizing keeps even dimensions and avoids upscaling. Output size depends on the source and settings.",
    ]),
    "media.trim": ("Re-encode a source interval as H.264 MP4.", [
        "The interval must fit the source and last at least 100 ms or two source frame periods, whichever is longer.",
    ]),
}


def operation_catalog() -> dict:
    operations = []
    for contract in CONTRACTS.values():
        description, limits = _OPERATION_INFO[contract.operation]
        defaults = OPERATION_DEFAULTS[contract.operation]
        operations.append({
            "operation": contract.operation, "revision": contract.revision, "fingerprint": contract.fingerprint,
            "description": description, "inputs": {name: sorted(types) for name, types in contract.inputs.items()},
            "outputs": dict(contract.outputs), "limitations": [
                "Supports selected local MP4/MOV files with one SDR video stream and optional mono or stereo audio.",
                *limits,
            ],
            "parameters": {name: {
                "type": rule.kind, "required": rule.required, "minimum": rule.minimum, "maximum": rule.maximum,
                "has_default": name in defaults, "default": defaults.get(name),
            } for name, rule in contract.parameters.items()},
            "parameter_order": [{"smaller": smaller, "larger": larger} for smaller, larger in contract.parameter_order],
        })
    return {"operations": operations, "live_worker_availability": "unknown"}


def _source_row(conn: psycopg.Connection, artifact_id: UUID) -> dict | None:
    with conn.cursor(row_factory=dict_row) as cursor:
        return cursor.execute("""
            SELECT artifact_id, artifact_type, size_bytes, registered_at, storage_key
            FROM source_artifacts WHERE artifact_id = %s
        """, (artifact_id,)).fetchone()


def register_upload(
    db: str, storage: ArtifactStorage, stream, *, artifact_type: str = VIDEO_TYPE, legacy: bool = False,
) -> dict:
    with span("source.registration", legacy=legacy) as timing:
        with timing.phase("connect_ns"):
            connection = psycopg.connect(db)
        with transaction(connection, timing) as conn:
            artifact_id = register_source_in_transaction(conn, storage, stream, artifact_type)
            timing.bind(artifact_id=artifact_id)
            if legacy:
                conn.execute("INSERT INTO legacy_upload_sources VALUES (%s, %s)", (artifact_id, artifact_id))
            return _source_row(conn, artifact_id)


def get_source(db: str, storage: ArtifactStorage, artifact_id: UUID) -> dict:
    with psycopg.connect(db) as conn:
        require_artifact_storage(conn, storage)
        row = _source_row(conn, artifact_id)
        if row is None:
            raise APIError(404, "source_not_found", "Source artifact not found.")
        storage.resolve(row["storage_key"], row["size_bytes"])
        return row


def submit_workflow(db: str, storage: ArtifactStorage, body: WorkflowSubmission, limits: SubmissionLimits) -> dict:
    with span("submission.domain_conversion", task_count=len(body.tasks)):
        specs = _submission_specs(body, limits)
    with span("submission.transaction", task_count=len(specs)) as timing:
        with timing.phase("connect_ns"):
            connection = psycopg.connect(db)
        with transaction(connection, timing) as conn:
            require_artifact_storage(conn, storage)
            workflow_id = insert_artifact_workflow(conn, specs, CONTRACTS)
            timing.bind(workflow_id=workflow_id)
            created_at, = conn.execute("SELECT created_at FROM workflows WHERE workflow_id = %s", (workflow_id,)).fetchone()
    return {"workflow_id": workflow_id, "status": "pending", "created_at": created_at, "status_url": f"/workflows/{workflow_id}"}


def _submission_specs(body, limits):
    if len(body.tasks) > limits.tasks:
        raise APIError(413, "workflow_limit", f"A workflow can contain at most {limits.tasks} tasks.")
    specs = [task.to_spec() for task in body.tasks]
    declarations = sum(len(spec.control_dependencies) + sum(isinstance(ref, TaskOutputRef) for ref in spec.inputs.values())
                       for spec in specs)
    if declarations > limits.dependencies:
        raise APIError(413, "workflow_limit", f"A workflow can declare at most {limits.dependencies} dependencies.")
    for spec in specs:
        size = len(json.dumps(spec.parameter_data(), ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        if size > limits.parameter_bytes:
            raise APIError(413, "workflow_limit", f"Parameters for a task can use at most {limits.parameter_bytes} bytes.")

    return specs


_TASKS_SQL = f"""
    WITH official AS ({OFFICIAL_ARTIFACTS_SQL})
    SELECT task.task_id, task.operation, task.status, task.max_attempts,
           definition.contract_revision, definition.contract_fingerprint,
           COALESCE(definition.parameters, '{{}}'::jsonb) AS parameters,
           ARRAY(SELECT edge.prerequisite_task_id FROM workflow_dependencies AS edge
                 JOIN workflow_tasks AS parent ON parent.workflow_id = edge.workflow_id
                     AND parent.task_id = edge.prerequisite_task_id
                 WHERE (edge.workflow_id, edge.task_id) = (task.workflow_id, task.task_id)
                 ORDER BY parent.position) AS dependencies,
           ARRAY(SELECT edge.prerequisite_task_id FROM workflow_dependencies AS edge
                 JOIN workflow_tasks AS parent ON parent.workflow_id = edge.workflow_id
                     AND parent.task_id = edge.prerequisite_task_id
                 WHERE (edge.workflow_id, edge.task_id) = (task.workflow_id, task.task_id) AND edge.is_control
                 ORDER BY parent.position) AS control_dependencies,
           (SELECT count(*) FROM workflow_task_attempts AS attempt
            WHERE (attempt.workflow_id, attempt.task_id) = (task.workflow_id, task.task_id)) AS attempt_count,
           COALESCE((
               SELECT jsonb_agg(jsonb_build_object('output_name', spec.output_name, 'artifact_type', spec.artifact_type,
                                                 'artifact_id', result.artifact_id) ORDER BY spec.output_name)
               FROM workflow_output_specs AS spec LEFT JOIN official AS result USING (workflow_id, task_id, output_name)
               WHERE (spec.workflow_id, spec.task_id) = (task.workflow_id, task.task_id)
           ), '[]'::jsonb) AS outputs
    FROM workflow_tasks AS task LEFT JOIN workflow_artifact_tasks AS definition USING (workflow_id, task_id)
    WHERE task.workflow_id = %s AND (%s::text IS NULL OR task.task_id = %s)
    ORDER BY task.position
"""


def _require_workflow(conn: psycopg.Connection, workflow_id: UUID):
    row = conn.execute("SELECT created_at FROM workflows WHERE workflow_id = %s", (workflow_id,)).fetchone()
    if row is None:
        raise APIError(404, "workflow_not_found", "Workflow not found.")
    return row[0]


def get_workflow(db: str, workflow_id: UUID) -> dict:
    with span("api.workflow_read", workflow_id=workflow_id), psycopg.connect(db) as conn, conn.cursor(row_factory=dict_row) as cursor:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        created_at = _require_workflow(conn, workflow_id)
        tasks = cursor.execute(_TASKS_SQL, (workflow_id, None, None)).fetchall()
    states = Counter(task["status"] for task in tasks)
    return {
        "workflow_id": workflow_id, "created_at": created_at, "tasks": tasks,
        "status": _derive_workflow_status(set(states), has_attempts=any(task["attempt_count"] for task in tasks)),
        "progress": {"total": len(tasks), **{state: states[state]
                     for state in ("blocked", "queued", "running", "succeeded", "failed", "skipped")}},
    }


def get_task(db: str, workflow_id: UUID, task_id: str) -> dict:
    with span("api.task_read", workflow_id=workflow_id, task_id=task_id), psycopg.connect(db, row_factory=dict_row) as conn:
        row = conn.execute(_TASKS_SQL, (workflow_id, task_id, task_id)).fetchone()
    if row is None:
        raise APIError(404, "task_not_found", "Task not found in this workflow.")
    return row


def get_attempts(db: str, workflow_id: UUID, task_id: str) -> list[dict]:
    with span("api.attempt_read", workflow_id=workflow_id, task_id=task_id), psycopg.connect(db, row_factory=dict_row) as conn:
        rows = conn.execute("""
            SELECT task.task_id, attempt_id, attempt_number, worker_id, attempt.status, started_at,
                   heartbeat_at, finished_at, lease_expires_at, failure_kind
            FROM workflow_tasks AS task LEFT JOIN workflow_task_attempts AS attempt USING (workflow_id, task_id)
            WHERE task.workflow_id = %s AND task.task_id = %s ORDER BY attempt_number
        """, (workflow_id, task_id)).fetchall()
    if not rows:
        raise APIError(404, "task_not_found", "Task not found in this workflow.")
    return [dict(row, error=_FAILURE_DESCRIPTIONS.get(row["failure_kind"])) for row in rows if row["attempt_id"]]


def _published_rows(
    db: str, storage: ArtifactStorage, *, workflow_id: UUID | None = None, artifact_id: UUID | None = None,
) -> list[dict]:
    with (
        span("api.artifact_lookup", workflow_id=workflow_id, artifact_id=artifact_id),
        psycopg.connect(db) as conn, conn.cursor(row_factory=dict_row) as cursor,
    ):
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        require_artifact_storage(conn, storage)
        if workflow_id is not None:
            _require_workflow(conn, workflow_id)
        rows = cursor.execute(f"""
            WITH official AS ({OFFICIAL_ARTIFACTS_SQL})
            SELECT official.* FROM official JOIN workflow_tasks AS task USING (workflow_id, task_id)
            WHERE (%s::uuid IS NULL OR official.workflow_id = %s) AND (%s::uuid IS NULL OR official.artifact_id = %s)
            ORDER BY task.position, official.output_name
        """, (workflow_id, workflow_id, artifact_id, artifact_id)).fetchall()
    return rows


def _artifact_metadata(row: dict) -> dict:
    return dict(row, content_url=f"/artifacts/{row['artifact_id']}/content")


def list_artifacts(db: str, storage: ArtifactStorage, workflow_id: UUID) -> list[dict]:
    rows = _published_rows(db, storage, workflow_id=workflow_id)
    for row in rows:
        _validate_artifact_path(storage, row)
    return [_artifact_metadata(row) for row in rows]


def get_artifact(db: str, storage: ArtifactStorage, artifact_id: UUID) -> tuple[dict, Path]:
    rows = _published_rows(db, storage, artifact_id=artifact_id)
    if not rows:
        raise APIError(404, "artifact_not_found", "Published artifact not found.")
    row, = rows
    return _artifact_metadata(row), _validate_artifact_path(storage, row)


def _validate_artifact_path(storage, row):
    with span("api.artifact_storage_validation", artifact_id=row["artifact_id"], workflow_id=row["workflow_id"],
              task_id=row["task_id"], attempt_id=row["attempt_id"], bytes=row["size_bytes"]):
        return storage.resolve(row["storage_key"], row["size_bytes"])
