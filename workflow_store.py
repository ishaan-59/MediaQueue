"""PostgreSQL persistence for validated workflow graphs."""

from collections.abc import Iterable, Mapping
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from telemetry import span, transaction
from workflow import Task, Workflow
from workflow_spec import (
    OperationContract, SourceRef, TaskOutputRef, TaskSpec, validate_label, validate_task_id, validate_workflow,
)


def _validate_budget(max_attempts: int) -> None:
    if type(max_attempts) is not int or not 1 <= max_attempts <= 2_147_483_647:
        raise ValueError("max_attempts must be a positive PostgreSQL integer")


def _insert_workflow(
    cursor: psycopg.Cursor,
    workflow: Workflow,
    max_attempts: int,
    control_edges: set[tuple[str, str]] | None = None,
) -> UUID:
    workflow_id = uuid4()
    with span("submission.rows", workflow_id=workflow_id, task_count=len(workflow)) as timing:
        with timing.phase("task_rows_ns"):
            _insert_task_rows(cursor, workflow, max_attempts, control_edges, workflow_id)
        with timing.phase("dependency_rows_ns"):
            _insert_dependency_rows(cursor, workflow, control_edges, workflow_id)
        if timing.enabled:
            timing.set(edge_count=sum(len(task.dependencies) for task in workflow.tasks))
    return workflow_id


def _insert_task_rows(cursor, workflow, max_attempts, control_edges, workflow_id):
    cursor.execute(
        "INSERT INTO workflows (workflow_id, artifact_aware) VALUES (%s, %s)",
        (workflow_id, control_edges is not None),
    )
    cursor.executemany(
        """
        INSERT INTO workflow_tasks (workflow_id, task_id, operation, position, status, max_attempts)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (
            (
                workflow_id, task.task_id, task.operation, position,
                "blocked" if task.dependencies else "queued", max_attempts,
            )
            for position, task in enumerate(workflow.tasks)
        ),
    )


def _insert_dependency_rows(cursor, workflow, control_edges, workflow_id):
    cursor.executemany(
        """
        INSERT INTO workflow_dependencies (workflow_id, task_id, prerequisite_task_id, is_control)
        VALUES (%s, %s, %s, %s)
        """,
        (
            (workflow_id, task.task_id, parent, control_edges is None or (task.task_id, parent) in control_edges)
            for task in workflow.tasks
            for parent in task.dependencies
        ),
    )


def save_workflow(database_url: str, workflow: Workflow, *, max_attempts: int = 3) -> UUID:
    """Persist a control-only DAG and its initial task states."""
    _validate_budget(max_attempts)
    for task in workflow:
        validate_task_id(task.task_id)
        validate_label(task.operation)
    with span("submission.transaction") as timing:
        with timing.phase("connect_ns"):
            connection = psycopg.connect(database_url)
        with transaction(connection, timing) as conn, conn.cursor() as cursor:
            workflow_id = _insert_workflow(cursor, workflow, max_attempts)
            timing.bind(workflow_id=workflow_id)
        return workflow_id


def save_artifact_workflow(
    database_url: str,
    tasks: Iterable[TaskSpec],
    contracts: Mapping[str, OperationContract],
    *,
    max_attempts: int = 3,
) -> UUID:
    """Validate and atomically persist task definitions, contracts, edges and bindings."""
    _validate_budget(max_attempts)
    with span("submission.transaction") as timing:
        with timing.phase("connect_ns"):
            connection = psycopg.connect(database_url)
        with transaction(connection, timing) as conn:
            workflow_id = insert_artifact_workflow(conn, tasks, contracts, max_attempts=max_attempts)
            timing.bind(workflow_id=workflow_id)
        return workflow_id


def insert_artifact_workflow(
    conn: psycopg.Connection, tasks: Iterable[TaskSpec], contracts: Mapping[str, OperationContract],
    *, max_attempts: int = 3,
) -> UUID:
    """Persist an artifact workflow in the caller's transaction."""
    _validate_budget(max_attempts)
    specs = tuple(tasks)
    contracts = dict(contracts)
    sources = {
        ref.artifact_id for spec in specs for ref in spec.inputs.values() if isinstance(ref, SourceRef)
    }
    with conn.cursor() as cursor:
        with span("submission.source_lookup", source_count=len(sources)):
            source_types = dict(cursor.execute(
                "SELECT artifact_id, artifact_type FROM source_artifacts WHERE artifact_id = ANY(%s::uuid[])",
                (list(sources),),
            ).fetchall())
        graph = validate_workflow(specs, contracts, source_types)
        workflow_id = _insert_workflow(cursor, graph, max_attempts, {
            (spec.task_id, parent) for spec in specs for parent in spec.control_dependencies
        })
        with span("submission.artifact_rows", workflow_id=workflow_id) as timing:
            with timing.phase("definitions_and_outputs_ns"):
                _insert_artifact_definitions(cursor, specs, contracts, workflow_id)
            with timing.phase("bindings_ns"):
                _insert_bindings(cursor, specs, workflow_id)
            if timing.enabled:
                timing.set(binding_count=sum(len(spec.inputs) for spec in specs))
    return workflow_id


def _insert_artifact_definitions(cursor, specs, contracts, workflow_id):
    cursor.executemany(
        """
            INSERT INTO workflow_artifact_tasks (workflow_id, task_id, parameters, contract_revision, contract_fingerprint)
            VALUES (%s, %s, %s, %s, %s)
            """,
        (
            (
                workflow_id,
                spec.task_id,
                Jsonb(spec.parameter_data()),
                contracts[spec.operation].revision,
                contracts[spec.operation].fingerprint,
            )
            for spec in specs
        ),
    )
    cursor.executemany(
        """
            INSERT INTO workflow_output_specs (workflow_id, task_id, output_name, artifact_type)
            VALUES (%s, %s, %s, %s)
            """,
        (
            (workflow_id, spec.task_id, name, artifact_type)
            for spec in specs
            for name, artifact_type in contracts[spec.operation].outputs.items()
        ),
    )


def _insert_bindings(cursor, specs, workflow_id):
    cursor.executemany(
        """
            INSERT INTO workflow_input_bindings (
                workflow_id, task_id, input_name, source_artifact_id, upstream_task_id, upstream_output_name
            ) VALUES (%s, %s, %s, %s, %s, %s)
            """,
        (
            (
                workflow_id,
                spec.task_id,
                name,
                *(
                    (ref.artifact_id, None, None)
                    if isinstance(ref, SourceRef)
                    else (None, ref.task_id, ref.output_name)
                ),
            )
            for spec in specs
            for name, ref in spec.inputs.items()
        ),
    )


def load_workflow(database_url: str, workflow_id: UUID) -> Workflow | None:
    """Load the structural graph by ID, or return None if the ID is unknown."""
    with psycopg.connect(database_url) as conn:
        rows = conn.execute(
            """
            SELECT task.task_id, task.operation, ARRAY(
                SELECT edge.prerequisite_task_id
                FROM workflow_dependencies AS edge
                JOIN workflow_tasks AS prerequisite
                    ON prerequisite.workflow_id = edge.workflow_id
                    AND prerequisite.task_id = edge.prerequisite_task_id
                WHERE edge.workflow_id = task.workflow_id AND edge.task_id = task.task_id
                ORDER BY prerequisite.position
            )
            FROM workflows AS workflow
            LEFT JOIN workflow_tasks AS task ON task.workflow_id = workflow.workflow_id
            WHERE workflow.workflow_id = %s
            ORDER BY task.position
            """,
            (workflow_id,),
        ).fetchall()

    if not rows:
        return None

    # An existing workflow with no task rows fails normal graph validation.
    return Workflow(
        Task(task_id, operation, tuple(prerequisites))
        for task_id, operation, prerequisites in rows
        if task_id is not None
    )


def load_artifact_workflow(database_url: str, workflow_id: UUID) -> tuple[TaskSpec, ...] | None:
    """Reconstruct the artifact definitions, including explicit control edges."""
    with psycopg.connect(database_url) as conn:
        rows = conn.execute(
            """
            SELECT task.task_id, task.operation, def.parameters, ARRAY(
                SELECT edge.prerequisite_task_id FROM workflow_dependencies AS edge
                JOIN workflow_tasks AS parent
                    ON parent.workflow_id = edge.workflow_id AND parent.task_id = edge.prerequisite_task_id
                WHERE edge.workflow_id = task.workflow_id AND edge.task_id = task.task_id AND edge.is_control
                ORDER BY parent.position
            ), COALESCE((
                SELECT jsonb_object_agg(binding.input_name, jsonb_build_array(
                    binding.source_artifact_id, binding.upstream_task_id, binding.upstream_output_name
                )) FROM workflow_input_bindings AS binding
                WHERE binding.workflow_id = task.workflow_id AND binding.task_id = task.task_id
            ), '{}'::jsonb)
            FROM workflow_tasks AS task
            JOIN workflow_artifact_tasks AS def ON def.workflow_id = task.workflow_id AND def.task_id = task.task_id
            WHERE task.workflow_id = %s ORDER BY task.position
            """,
            (workflow_id,),
        ).fetchall()
    if not rows:
        return None
    return tuple(
        TaskSpec(task_id, operation, {
            name: SourceRef(UUID(source)) if source is not None else TaskOutputRef(parent, output)
            for name, (source, parent, output) in bindings.items()
        }, parameters, tuple(controls))
        for task_id, operation, parameters, controls, bindings in rows
    )
