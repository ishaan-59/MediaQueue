"""Claim and execute persisted workflow tasks using registered handlers."""

import logging
import os
import socket
from collections.abc import Callable, Collection, Mapping
from contextlib import contextmanager
from contextvars import copy_context
from dataclasses import dataclass, field, replace
from enum import StrEnum
from threading import TIMEOUT_MAX, Event, Thread
from typing import Literal
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from artifact_storage import ArtifactError, ArtifactStorage, PreparedOutputs, StorageConfigurationError
from telemetry import span, transaction
from workflow import WorkflowValidationError
from workflow_artifacts import (
    ArtifactOperation, _insert_prepared_outputs, build_artifact_context, require_artifact_storage,
)
from workflow_spec import OperationContract


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class LeaseSettings:
    lease_seconds: float = 30
    heartbeat_seconds: float = 5

    def __post_init__(self) -> None:
        for seconds in (self.lease_seconds, self.heartbeat_seconds):
            if (
                isinstance(seconds, bool)
                or not isinstance(seconds, (int, float))
                or not 0.000001 <= seconds <= TIMEOUT_MAX
            ):
                raise ValueError("Lease and heartbeat durations must be finite positive seconds")
        if self.heartbeat_seconds >= self.lease_seconds:
            raise ValueError("The heartbeat interval must be shorter than the lease")


class RetryableTaskError(Exception):
    """The operation encountered a transient failure."""


class PermanentTaskError(Exception):
    """The operation cannot succeed by retrying, for example due to invalid configuration."""


class WorkerConfigurationError(ValueError):
    """Stop a misconfigured worker and leave any active attempt to lease recovery."""


class FailureKind(StrEnum):
    TRANSIENT = "transient"
    PERMANENT = "permanent"
    UNSUPPORTED = "unsupported"
    UNEXPECTED = "unexpected"


_FAILURE_DESCRIPTIONS = {
    FailureKind.TRANSIENT: "The handler reported a transient operation failure.",
    FailureKind.PERMANENT: "The handler reported a permanent operation failure.",
    FailureKind.UNSUPPORTED: "This worker has no handler registered for the operation.",
    FailureKind.UNEXPECTED: "The handler raised an unexpected exception. See worker logs.",
    "lease_expired": "The attempt's lease expired before it reported an outcome.",
}


@dataclass(frozen=True, slots=True)
class ClaimedTask:
    workflow_id: UUID
    task_id: str
    operation: str
    attempt_id: UUID
    attempt_number: int
    worker_id: str
    _claim_ack_ns: int | None = field(default=None, kw_only=True, compare=False, repr=False)


class WorkflowStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


_COMPATIBLE_CAPABILITY = """
    EXISTS (
        SELECT 1 FROM jsonb_to_recordset(%(capabilities)s::jsonb)
            AS capability(operation text, revision text, fingerprint text)
        WHERE capability.operation = task.operation AND (
            (NOT workflow.artifact_aware AND capability.revision IS NULL)
            OR (workflow.artifact_aware AND capability.revision IS NOT NULL AND EXISTS (
                SELECT 1 FROM workflow_artifact_tasks AS definition
                WHERE definition.workflow_id = task.workflow_id AND definition.task_id = task.task_id
                    AND definition.contract_revision = capability.revision
                    AND definition.contract_fingerprint = capability.fingerprint
            ))
        )
    )
"""

_ATTEMPT_AVAILABLE = """
    NOT EXISTS (
        SELECT 1 FROM workflow_task_attempts AS attempt
        WHERE attempt.workflow_id = task.workflow_id AND attempt.task_id = task.task_id
            AND attempt.attempt_number >= task.max_attempts
    )
"""


def _control_capabilities(operations: Collection[str]) -> list[dict[str, str]]:
    if isinstance(operations, (str, bytes)):
        raise ValueError("Supply a collection of supported operation identifiers")
    capabilities = []
    for name in operations:
        if not isinstance(name, str) or not name.strip() or "\x00" in name:
            raise ValueError("Supported operations must have nonblank text identifiers")
        capabilities.append({"operation": name})
    return capabilities


def _artifact_capabilities(operations: Mapping[str, ArtifactOperation]) -> list[dict[str, str]]:
    capabilities = []
    for name, operation in operations.items():
        if (
            not isinstance(operation, ArtifactOperation)
            or not isinstance(operation.contract, OperationContract)
            or name != operation.contract.operation
            or not callable(operation.handler)
        ):
            raise ValueError("Each artifact registry entry must name its contract and provide a callable handler")
        capabilities.append({
            "operation": name, "revision": operation.contract.revision, "fingerprint": operation.contract.fingerprint,
        })
    return capabilities


def claim_next_task(
    database_url: str, *, operations: Collection[str], worker_id: str | None = None,
    settings: LeaseSettings = LeaseSettings(),
) -> ClaimedTask | None:
    """Claim a control-only task whose operation the caller supports."""
    return _claim(database_url, _control_capabilities(operations), worker_id, settings)


def claim_next_artifact_task(
    database_url: str, storage: ArtifactStorage, operations: Mapping[str, ArtifactOperation], *,
    worker_id: str | None = None, settings: LeaseSettings = LeaseSettings(),
) -> ClaimedTask | None:
    """Claim an artifact task only with matching storage, operation, revision, and fingerprint."""
    return _claim(database_url, _artifact_capabilities(operations), worker_id, settings, storage)


def _claim(
    database_url: str,
    capabilities: list[dict[str, str]],
    worker_id: str | None,
    settings: LeaseSettings,
    storage: ArtifactStorage | None = None,
) -> ClaimedTask | None:
    """Create an attempt and claim its task atomically before returning ownership."""
    if worker_id is None:
        worker_id = f"{socket.gethostname()[:100]}:{os.getpid()}"
    with span("worker.claim", worker_id=worker_id, capabilities=len(capabilities),
              queue="artifact" if storage is not None else "control") as timing:
        if not isinstance(worker_id, str) or not worker_id.strip() or len(worker_id) > 128 or not worker_id.isprintable():
            raise ValueError("worker_id must contain 1 to 128 printable characters")
        with timing.phase("connect_ns"):
            connection = psycopg.connect(database_url)
        with transaction(connection, timing) as conn:
            claimed = _claim_row(conn, capabilities, worker_id, settings, storage, timing)
        if claimed is not None and timing.enabled:
            claimed = replace(claimed, _claim_ack_ns=timing.stamp())
        timing.set(result="claimed" if claimed else "empty")
    if claimed:
        logger.info("Claimed workflow %s task %r attempt %s by %s",
                    claimed.workflow_id, claimed.task_id, claimed.attempt_id, claimed.worker_id)
    return claimed


def _claim_row(conn, capabilities, worker_id, settings, storage, timing):
    conn.isolation_level = psycopg.IsolationLevel.READ_COMMITTED
    if storage is not None:
        require_artifact_storage(conn, storage)
    with timing.phase("selection_sql_ns"):
        row = conn.execute(
            f"""
            SELECT task.workflow_id, task.task_id, task.operation, task.max_attempts
            FROM workflow_tasks AS task
            JOIN workflows AS workflow ON workflow.workflow_id = task.workflow_id
            WHERE task.status = 'queued' AND workflow.artifact_aware = %(artifact_aware)s
                AND {_COMPATIBLE_CAPABILITY} AND {_ATTEMPT_AVAILABLE}
            ORDER BY workflow.created_at, task.workflow_id, task.task_id
            LIMIT 1
            FOR UPDATE OF task SKIP LOCKED
            """,
            {"artifact_aware": storage is not None, "capabilities": Jsonb(capabilities)},
        ).fetchone()
    if row is None:
        return None

    workflow_id, task_id, operation, max_attempts = row
    with timing.phase("attempt_budget_sql_ns"):
        (previous_attempts,) = conn.execute(
            """
            SELECT COALESCE(max(attempt_number), 0)
            FROM workflow_task_attempts WHERE workflow_id = %s AND task_id = %s
            """,
            (workflow_id, task_id),
        ).fetchone()
    if previous_attempts >= max_attempts:
        return None

    attempt_number = previous_attempts + 1
    attempt_id = uuid4()
    timing.bind(
        workflow_id=workflow_id,
        task_id=task_id,
        operation=operation,
        attempt_id=attempt_id,
        attempt_number=attempt_number,
    )
    if timing.enabled and storage is not None:
        declared = next(item for item in capabilities if item["operation"] == operation)
        timing.bind(contract_revision=declared["revision"], contract_fingerprint=declared["fingerprint"])
    with timing.phase("attempt_creation_sql_ns"):
        conn.execute(
            """
            WITH claimed AS (SELECT clock_timestamp() AS claimed_at)
            INSERT INTO workflow_task_attempts (
                attempt_id, workflow_id, task_id, attempt_number, worker_id,
                started_at, heartbeat_at, lease_expires_at, status
            )
            SELECT %s, %s, %s, %s, %s, claimed_at, claimed_at,
                claimed_at + make_interval(secs => %s), 'running'
            FROM claimed
            """,
            (attempt_id, workflow_id, task_id, attempt_number, worker_id, settings.lease_seconds),
        )
        conn.execute(
            "UPDATE workflow_tasks SET status = 'running' WHERE workflow_id = %s AND task_id = %s",
            (workflow_id, task_id),
        )
    return ClaimedTask(workflow_id, task_id, operation, attempt_id, attempt_number, worker_id)


@dataclass(frozen=True, slots=True)
class UnavailableTask:
    workflow_id: UUID
    task_id: str
    operation: str
    artifact_aware: bool
    contract_revision: str | None
    contract_fingerprint: str | None


def report_unavailable_tasks(
    database_url: str, *, control_operations: Collection[str] = (),
    artifact_operations: Mapping[str, ArtifactOperation] | None = None, artifact_aware: bool | None = None,
) -> tuple[UnavailableTask, ...]:
    """Report queued work unmatched by the supplied registry, without locking or claiming it."""
    capabilities = _control_capabilities(control_operations) + _artifact_capabilities(artifact_operations or {})
    with psycopg.connect(database_url) as conn:
        rows = conn.execute(
            f"""
            SELECT task.workflow_id, task.task_id, task.operation, workflow.artifact_aware,
                   definition.contract_revision, definition.contract_fingerprint
            FROM workflow_tasks AS task JOIN workflows AS workflow USING (workflow_id)
            LEFT JOIN workflow_artifact_tasks AS definition USING (workflow_id, task_id)
            WHERE task.status = 'queued'
                AND (%(artifact_aware)s::boolean IS NULL OR workflow.artifact_aware = %(artifact_aware)s)
                AND NOT {_COMPATIBLE_CAPABILITY} AND {_ATTEMPT_AVAILABLE}
            ORDER BY workflow.created_at, task.workflow_id, task.task_id
            """,
            {"artifact_aware": artifact_aware, "capabilities": Jsonb(capabilities)},
        ).fetchall()
    return tuple(UnavailableTask(*row) for row in rows)


_RELEASE_DEPENDENTS = """
    UPDATE workflow_tasks AS dependent SET status = 'queued'
    FROM workflow_dependencies AS edge
    WHERE edge.workflow_id = %s AND edge.prerequisite_task_id = %s
        AND dependent.workflow_id = edge.workflow_id AND dependent.task_id = edge.task_id
        AND dependent.status = 'blocked'
        AND NOT EXISTS (
            SELECT 1
            FROM workflow_dependencies AS required
            JOIN workflow_tasks AS prerequisite
                ON prerequisite.workflow_id = required.workflow_id
                AND prerequisite.task_id = required.prerequisite_task_id
            WHERE required.workflow_id = edge.workflow_id AND required.task_id = edge.task_id
                AND prerequisite.status <> 'succeeded'
        )
"""

_SKIP_DESCENDANTS = """
    WITH RECURSIVE descendants(workflow_id, task_id) AS (
        SELECT workflow_id, task_id
        FROM workflow_dependencies
        WHERE workflow_id = %s AND prerequisite_task_id = %s
        UNION
        SELECT edge.workflow_id, edge.task_id
        FROM workflow_dependencies AS edge
        JOIN descendants AS parent
            ON parent.workflow_id = edge.workflow_id AND parent.task_id = edge.prerequisite_task_id
    )
    UPDATE workflow_tasks AS task SET status = 'skipped'
    FROM descendants
    WHERE task.workflow_id = descendants.workflow_id AND task.task_id = descendants.task_id
        AND task.status = 'blocked'
"""


def _lock_running_attempt(
    conn: psycopg.Connection, workflow_id: UUID, task_id: str, attempt_id: UUID
) -> tuple[int, int] | None:
    """Lock task then matching attempt, returning its number and task budget."""
    task = conn.execute(
        """
        SELECT max_attempts FROM workflow_tasks
        WHERE workflow_id = %s AND task_id = %s AND status = 'running'
        FOR NO KEY UPDATE
        """,
        (workflow_id, task_id),
    ).fetchone()
    if task is None:
        return None

    attempt = conn.execute(
        """
        SELECT attempt_number FROM workflow_task_attempts
        WHERE workflow_id = %s AND task_id = %s AND attempt_id = %s AND status = 'running'
        FOR NO KEY UPDATE
        """,
        (workflow_id, task_id, attempt_id),
    ).fetchone()
    if attempt is None:
        return None
    return attempt[0], task[0]


def renew_lease(database_url: str, workflow_id: UUID, task_id: str, attempt_id: UUID) -> bool:
    """Renew only the matching, still-valid active attempt, using its original duration."""
    with span("worker.heartbeat", workflow_id=workflow_id, task_id=task_id, attempt_id=attempt_id) as timing:
        renewed = _renew_lease(database_url, workflow_id, task_id, attempt_id)
        timing.set(result="renewed" if renewed else "rejected")
        return renewed


def _renew_lease(database_url, workflow_id, task_id, attempt_id):
    with psycopg.connect(database_url, connect_timeout=5) as conn:
        conn.isolation_level = psycopg.IsolationLevel.READ_COMMITTED
        conn.execute("SET LOCAL statement_timeout = '5s'")
        if _lock_running_attempt(conn, workflow_id, task_id, attempt_id) is None:
            return False

        renewed = conn.execute(
            """
            WITH tick AS (SELECT clock_timestamp() AS checked_at)
            UPDATE workflow_task_attempts AS attempt
            SET heartbeat_at = GREATEST(attempt.heartbeat_at, tick.checked_at),
                lease_expires_at = GREATEST(attempt.heartbeat_at, tick.checked_at)
                    + make_interval(secs => EXTRACT(EPOCH FROM
                        attempt.lease_expires_at - attempt.heartbeat_at)::double precision)
            FROM tick
            WHERE attempt.attempt_id = %s AND attempt.lease_expires_at > tick.checked_at
            """,
            (attempt_id,),
        )
        return renewed.rowcount == 1


def _finish_attempt(
    database_url: str,
    workflow_id: UUID,
    task_id: str,
    attempt_id: UUID,
    outcome: Literal["succeeded", "failed", "expired"],
    failure_kind: str | None = None,
    *,
    prepared: PreparedOutputs | None = None,
    storage: ArtifactStorage | None = None,
) -> bool:
    with span("db.outcome", workflow_id=workflow_id, task_id=task_id, attempt_id=attempt_id,
              requested_outcome=outcome, failure_kind=failure_kind) as timing:
        with timing.phase("connect_ns"):
            connection = psycopg.connect(database_url)
        with transaction(connection, timing) as conn:
            result = _record_outcome(conn, workflow_id, task_id, attempt_id, outcome, failure_kind, prepared, storage, timing)
        if result is None:
            timing.set(accepted=False, result="rejected")
            return False
        task_status, publications = result
        timing.set(accepted=True, result=task_status)
        for artifact_id, name, size in publications or ():
            with span("artifact.receipt", artifact_id=artifact_id, output_name=name, bytes=size):
                pass
    logger.info("Recorded workflow %s task %r attempt %s as %s (task %s)",
                workflow_id, task_id, attempt_id, outcome, task_status)
    return True


def _record_outcome(conn, workflow_id, task_id, attempt_id, outcome, failure_kind, prepared, storage, timing):
    conn.isolation_level = psycopg.IsolationLevel.READ_COMMITTED
    if prepared is not None:
        if outcome != "succeeded" or (prepared.workflow_id, prepared.task_id, prepared.attempt_id) != (
            workflow_id,
            task_id,
            attempt_id,
        ):
            return None
        if storage is None:
            raise ValueError("Artifact publication requires storage bound to the catalog")
        require_artifact_storage(conn, storage)
        with timing.phase("prepared_validation_ns"):
            storage.validate_prepared(prepared)

    # Acquire the parent lock before updating tasks. The following statements
    # get fresh snapshots after any earlier completion commits.
    with timing.phase("parent_lock_sql_ns"):
        workflow = conn.execute(
            "SELECT artifact_aware FROM workflows WHERE workflow_id = %s FOR NO KEY UPDATE",
            (workflow_id,),
        ).fetchone()
    if workflow is None:
        return None
    if outcome == "succeeded" and workflow[0] != (prepared is not None):
        return None
    with timing.phase("ownership_sql_ns"):
        ownership = _lock_running_attempt(conn, workflow_id, task_id, attempt_id)
    if ownership is None:
        return None
    attempt_number, max_attempts = ownership
    timing.bind(attempt_number=attempt_number)

    with timing.phase("authorization_sql_ns"):
        authorization = conn.execute(
            """
            WITH tick AS (SELECT clock_timestamp() AS checked_at)
            SELECT tick.checked_at FROM workflow_task_attempts AS attempt CROSS JOIN tick
            WHERE attempt.attempt_id = %s AND (attempt.lease_expires_at <= tick.checked_at) = %s
            """,
            (attempt_id, outcome == "expired"),
        ).fetchone()
    if authorization is None:
        return None
    timing.set(authorized_at=authorization[0])

    publications = ()
    if prepared is not None:
        with timing.phase("publication_metadata_ns"):
            publications = _insert_prepared_outputs(conn, prepared)
    conn.execute(
        """
            UPDATE workflow_task_attempts
            SET status = %s, finished_at = GREATEST(heartbeat_at, %s), failure_kind = %s, error = %s
            WHERE attempt_id = %s
            """,
        (outcome, authorization[0], failure_kind, _FAILURE_DESCRIPTIONS.get(failure_kind), attempt_id),
    )

    retryable = outcome == "expired" or failure_kind == FailureKind.TRANSIENT
    if outcome == "succeeded":
        task_status = "succeeded"
    elif retryable and attempt_number < max_attempts:
        task_status = "queued"
    else:
        task_status = "failed"

    conn.execute(
        """
            UPDATE workflow_tasks SET status = %s
            WHERE workflow_id = %s AND task_id = %s
            """,
        (task_status, workflow_id, task_id),
    )
    if task_status == "succeeded":
        with timing.phase("dependency_release_ns"):
            conn.execute(_RELEASE_DEPENDENTS, (workflow_id, task_id))
    elif task_status == "failed":
        with timing.phase("skip_descendants_ns"):
            conn.execute(_SKIP_DESCENDANTS, (workflow_id, task_id))
    return task_status, publications


def complete_task(database_url: str, workflow_id: UUID, task_id: str, attempt_id: UUID) -> bool:
    """Commit success and dependent release for an authorized control-only attempt."""
    return _finish_attempt(database_url, workflow_id, task_id, attempt_id, "succeeded")


def complete_artifact_task(
    database_url: str, storage: ArtifactStorage, task: ClaimedTask, prepared: PreparedOutputs,
) -> bool:
    """Authorize and atomically publish a prepared result and task success."""
    return _finish_attempt(database_url, task.workflow_id, task.task_id, task.attempt_id,
                           "succeeded", prepared=prepared, storage=storage)


def fail_task(
    database_url: str,
    workflow_id: UUID,
    task_id: str,
    attempt_id: UUID,
    *,
    failure_kind: FailureKind = FailureKind.PERMANENT,
) -> bool:
    """Finalize an authorized failure, requeuing transient failures within budget."""
    return _finish_attempt(
        database_url, workflow_id, task_id, attempt_id, "failed", FailureKind(failure_kind)
    )


def recover_expired_attempts(database_url: str, *, limit: int = 100) -> int:
    """Recover a batch of expired attempts, committing one recovery at a time."""
    if type(limit) is not int or limit < 1:
        raise ValueError("limit must be a positive integer")

    with span("recovery.poll") as timing:
        with timing.phase("candidate_scan_ns"), psycopg.connect(database_url) as conn:
            candidates = conn.execute(
                """
            SELECT workflow_id, task_id, attempt_id, lease_expires_at, statement_timestamp()
            FROM workflow_task_attempts
            WHERE status = 'running' AND lease_expires_at <= statement_timestamp()
            ORDER BY lease_expires_at, attempt_id
            LIMIT %s
            """,
                (limit,),
            ).fetchall()
        selected_at = timing.stamp()

        recovered = 0
        for workflow_id, task_id, attempt_id, deadline, statement_time in candidates:
            with span(
                "recovery.candidate",
                workflow_id=workflow_id,
                task_id=task_id,
                attempt_id=attempt_id,
                lease_deadline=deadline,
                detection_statement_at=statement_time,
            ) as candidate:
                accepted = _finish_attempt(database_url, workflow_id, task_id, attempt_id, "expired", "lease_expired")
                if accepted:
                    recovered += 1
                candidate.set(
                    accepted=accepted, detection_after_deadline_seconds=(statement_time - deadline).total_seconds()
                )
                candidate.elapsed("candidate_read_to_outcome_ack_ns", selected_at)
        timing.set(result="candidates" if candidates else "empty", candidates=len(candidates), recovered=recovered)
        return recovered


def _heartbeat_loop(database_url: str, task: ClaimedTask, interval: float, stop: Event) -> None:
    while not stop.wait(interval):
        try:
            renewed = renew_lease(database_url, task.workflow_id, task.task_id, task.attempt_id)
        except psycopg.Error:
            logger.exception(
                "Heartbeat database error for workflow %s task %r attempt %s",
                task.workflow_id, task.task_id, task.attempt_id,
            )
            continue
        if not renewed:
            if not stop.is_set():
                logger.debug(
                    "Heartbeat ended for no-longer-renewable workflow %s task %r attempt %s",
                    task.workflow_id, task.task_id, task.attempt_id,
                )
            return


@contextmanager
def _heartbeating(database_url: str, task: ClaimedTask, settings: LeaseSettings):
    stop = Event()
    heartbeat = Thread(
        target=copy_context().run,
        args=(_heartbeat_loop, database_url, task, settings.heartbeat_seconds, stop),
        name=f"workflow-heartbeat-{task.attempt_id}",
    )
    heartbeat.start()
    try:
        yield
    finally:
        stop.set()
        heartbeat.join()


def _handler_failure(task: ClaimedTask, exc: Exception) -> FailureKind:
    if isinstance(exc, RetryableTaskError):
        failure_kind = FailureKind.TRANSIENT
    elif isinstance(exc, (ArtifactError, PermanentTaskError)):
        failure_kind = FailureKind.PERMANENT
    else:
        failure_kind = FailureKind.UNEXPECTED
    logger.exception(
        "Workflow %s task %r attempt %s failed (%s)",
        task.workflow_id, task.task_id, task.attempt_id, failure_kind,
    )
    return failure_kind


def _attempt_span(task, contract=None):
    return span("worker.attempt", workflow_id=task.workflow_id, task_id=task.task_id,
                attempt_id=task.attempt_id, attempt_number=task.attempt_number, worker_id=task.worker_id,
                operation=task.operation, contract_revision=contract.revision if contract else None,
                contract_fingerprint=contract.fingerprint if contract else None)


def process_one_task(
    database_url: str,
    handlers: Mapping[str, Callable[[ClaimedTask], None]],
    *,
    worker_id: str | None = None,
    settings: LeaseSettings = LeaseSettings(),
) -> ClaimedTask | None:
    """Run one task outside the database transaction, then record the outcome."""
    handlers = dict(handlers)
    if not all(callable(handler) for handler in handlers.values()):
        raise ValueError("Control registry entries must provide callable handlers")
    task = claim_next_task(database_url, operations=handlers.keys(), worker_id=worker_id, settings=settings)
    if task is None:
        return None

    handler = handlers[task.operation]
    identity = (task.workflow_id, task.task_id, task.attempt_id)
    with _attempt_span(task) as timing:
        with _heartbeating(database_url, task, settings):
            try:
                with span("worker.handler"):
                    timing.elapsed("claim_ack_to_handler_ns", task._claim_ack_ns)
                    handler(task)
            except Exception as exc:
                failure_kind = _handler_failure(task, exc)
                timing.set(result="failed", failure_kind=failure_kind)
                with timing.phase("outcome_ns"):
                    recorded = fail_task(database_url, *identity, failure_kind=failure_kind)
            else:
                timing.set(result="succeeded")
                with timing.phase("outcome_ns"):
                    recorded = complete_task(database_url, *identity)
        timing.set(accepted=recorded)
    if not recorded:
        logger.warning("Outcome rejected for workflow %s task %r attempt %s", *identity)

    return task


def process_one_artifact_task(
    database_url: str,
    storage: ArtifactStorage,
    operations: Mapping[str, ArtifactOperation],
    *,
    worker_id: str | None = None,
    settings: LeaseSettings = LeaseSettings(),
) -> ClaimedTask | None:
    """Run one artifact task with a pinned contract and a private staging directory."""
    operations = dict(operations)
    task = claim_next_artifact_task(database_url, storage, operations, worker_id=worker_id, settings=settings)
    if task is None:
        return None

    identity = (task.workflow_id, task.task_id, task.attempt_id)
    operation = operations[task.operation]
    with _attempt_span(task, operation.contract) as timing:
        with _heartbeating(database_url, task, settings):
            recorded = _execute_artifact_attempt(database_url, storage, operation, task, identity, timing)
        timing.set(accepted=recorded)
    if not recorded:
        logger.warning("Outcome rejected for workflow %s task %r attempt %s", *identity)
    return task


def _execute_artifact_attempt(database_url, storage, operation, task, identity, timing):
    try:
        with span("attempt.input_context"):
            context = build_artifact_context(database_url, storage, task, operation.contract)
    except StorageConfigurationError:
        raise
    except ArtifactError as exc:
        return _report_handler_failure(database_url, task, identity, exc, timing)

    try:
        with span("worker.handler"):
            timing.elapsed("claim_ack_to_handler_ns", task._claim_ack_ns)
            generated = operation.handler(context)
            handler_returned = timing.stamp()
        with span("artifact.prepare") as preparation:
            timing.elapsed("handler_return_to_preparation_ns", handler_returned)
            prepared = storage.prepare_outputs(*identity, context.outputs.keys(), generated)
            if preparation.enabled:
                preparation.set(bytes=sum(file.size_bytes for file in prepared.files), outputs=len(prepared.files))
    except WorkerConfigurationError:
        raise
    except Exception as exc:
        return _report_handler_failure(database_url, task, identity, exc, timing)

    # Database errors propagate, and a lost acknowledgment never triggers file removal.
    try:
        timing.set(result="succeeded")
        with timing.phase("outcome_ns"):
            return complete_artifact_task(database_url, storage, task, prepared)
    except StorageConfigurationError:
        raise
    except ArtifactError as exc:
        return _report_handler_failure(database_url, task, identity, exc, timing)


def _report_handler_failure(database_url, task, identity, exc, timing):
    failure_kind = _handler_failure(task, exc)
    timing.set(result="failed", failure_kind=failure_kind)
    with timing.phase("outcome_ns"):
        return fail_task(database_url, *identity, failure_kind=failure_kind)


def _derive_workflow_status(states: set[str], *, has_attempts: bool = False) -> WorkflowStatus:
    if not states:
        raise WorkflowValidationError("A workflow must contain at least one task")
    if not has_attempts and states <= {"blocked", "queued"}:
        return WorkflowStatus.PENDING
    if states & {"blocked", "queued", "running"}:
        return WorkflowStatus.RUNNING
    if states == {"succeeded"}:
        return WorkflowStatus.SUCCEEDED
    return WorkflowStatus.FAILED


def get_workflow_status(database_url: str, workflow_id: UUID) -> WorkflowStatus | None:
    """Derive workflow status from one snapshot, returning None for an unknown ID."""
    with psycopg.connect(database_url) as conn:
        row = conn.execute(
            """
            SELECT ARRAY(
                SELECT DISTINCT task.status FROM workflow_tasks AS task
                WHERE task.workflow_id = workflow.workflow_id
            ), EXISTS (
                SELECT 1 FROM workflow_task_attempts AS attempt
                WHERE attempt.workflow_id = workflow.workflow_id
            )
            FROM workflows AS workflow
            WHERE workflow.workflow_id = %s
            """,
            (workflow_id,),
        ).fetchone()

    if row is None:
        return None
    states, has_attempts = row
    return _derive_workflow_status(set(states), has_attempts=has_attempts)
