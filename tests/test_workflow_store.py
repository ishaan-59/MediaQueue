from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import errors

from workflow import Task, Workflow, WorkflowValidationError
from workflow_store import load_workflow, save_workflow


MIGRATIONS = Path(__file__).resolve().parents[1] / "db"
WORKFLOW_MIGRATION = MIGRATIONS / "003_create_workflows.sql"


def test_migration_preserves_existing_job(isolated_database):
    job_id, upload_id = uuid4(), uuid4()
    with psycopg.connect(isolated_database) as conn:
        conn.execute((MIGRATIONS / "001_create_jobs.sql").read_text())
        conn.execute((MIGRATIONS / "002_add_job_operation.sql").read_text())
        conn.execute(
            """
            INSERT INTO jobs (job_id, upload_id, status, operation)
            VALUES (%s, %s, 'succeeded', 'thumbnail')
            """,
            (job_id, upload_id),
        )
        original_row = conn.execute("SELECT * FROM jobs").fetchone()

    with psycopg.connect(isolated_database) as conn:
        conn.execute(WORKFLOW_MIGRATION.read_text())

    with psycopg.connect(isolated_database) as conn:
        assert original_row is not None
        assert conn.execute("SELECT * FROM jobs").fetchall() == [original_row]


def test_workflow_round_trip_and_initial_states(workflow_database):
    workflow = Workflow(
        [
            Task("join", "package", ("audio", "video")),
            Task("video", "compress", ("a-source",)),
            Task("z-independent", "future.operation"),
            Task("audio", "extract", ("a-source",)),
            Task("a-source", "read"),
        ]
    )
    workflow_id = save_workflow(workflow_database, workflow)

    loaded = load_workflow(workflow_database, workflow_id)

    assert loaded is not None
    assert loaded.tasks == (
        Task("join", "package", ("video", "audio")),
        *workflow.tasks[1:],
    )
    assert loaded.root_task_ids == ("z-independent", "a-source")
    assert loaded.dependents("a-source") == ("video", "audio")

    with psycopg.connect(workflow_database) as conn:
        states = conn.execute(
            """
            SELECT task_id, position, status FROM workflow_tasks
            WHERE workflow_id = %s ORDER BY position
            """,
            (workflow_id,),
        ).fetchall()

    assert states == [
        ("join", 0, "blocked"),
        ("video", 1, "blocked"),
        ("z-independent", 2, "queued"),
        ("audio", 3, "blocked"),
        ("a-source", 4, "queued"),
    ]


def test_single_task_workflows_can_reuse_task_ids(workflow_database):
    first = Workflow([Task("same-id", "first.operation")])
    second = Workflow([Task("same-id", "second.operation")])

    first_id = save_workflow(workflow_database, first)
    second_id = save_workflow(workflow_database, second)

    assert first_id != second_id
    first_loaded = load_workflow(workflow_database, first_id)
    second_loaded = load_workflow(workflow_database, second_id)
    assert first_loaded is not None and first_loaded.tasks == first.tasks
    assert second_loaded is not None and second_loaded.tasks == second.tasks


def test_unknown_workflow_returns_none(workflow_database):
    assert load_workflow(workflow_database, uuid4()) is None


def test_deleting_workflow_with_tasks_is_rejected(workflow_database):
    workflow_id = save_workflow(workflow_database, Workflow([Task("root", "test")]))

    with pytest.raises(errors.ForeignKeyViolation), psycopg.connect(workflow_database) as conn:
        conn.execute("DELETE FROM workflows WHERE workflow_id = %s", (workflow_id,))

    assert load_workflow(workflow_database, workflow_id) is not None


def test_empty_stored_workflow_fails_graph_validation(workflow_database):
    workflow_id = uuid4()
    with psycopg.connect(workflow_database) as conn:
        conn.execute("INSERT INTO workflows (workflow_id) VALUES (%s)", (workflow_id,))

    with pytest.raises(WorkflowValidationError, match="at least one task"):
        load_workflow(workflow_database, workflow_id)


@pytest.mark.parametrize(
    ("task_id", "operation", "position", "status", "error"),
    [
        ("existing", "test", 1, "queued", errors.UniqueViolation),
        ("another", "test", 0, "queued", errors.UniqueViolation),
        ("another", "test", -1, "queued", errors.CheckViolation),
        ("another", "test", 1, "ready", errors.CheckViolation),
        ("", "test", 1, "queued", errors.CheckViolation),
        ("another", "", 1, "queued", errors.CheckViolation),
    ],
    ids=[
        "duplicate-id", "duplicate-position", "negative-position",
        "unknown-status", "empty-id", "empty-operation",
    ],
)
def test_task_constraints(workflow_database, task_id, operation, position, status, error):
    workflow_id = save_workflow(workflow_database, Workflow([Task("existing", "test")]))

    with pytest.raises(error), psycopg.connect(workflow_database) as conn:
        conn.execute(
            """
            INSERT INTO workflow_tasks (workflow_id, task_id, operation, position, status)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (workflow_id, task_id, operation, position, status),
        )


@pytest.mark.parametrize(
    ("task_id", "prerequisite_id", "error"),
    [
        ("child", "root", errors.UniqueViolation),
        ("child", "child", errors.CheckViolation),
        ("child", "missing", errors.ForeignKeyViolation),
        ("child", "other", errors.ForeignKeyViolation),
        ("other", "root", errors.ForeignKeyViolation),
    ],
    ids=[
        "duplicate-edge", "self-edge", "missing-task",
        "foreign-prerequisite", "foreign-dependent",
    ],
)
def test_dependency_constraints(workflow_database, task_id, prerequisite_id, error):
    workflow_id = save_workflow(
        workflow_database,
        Workflow([Task("root", "test"), Task("child", "test", ("root",))]),
    )
    save_workflow(workflow_database, Workflow([Task("other", "test")]))

    with pytest.raises(error), psycopg.connect(workflow_database) as conn:
        conn.execute(
            """
            INSERT INTO workflow_dependencies (workflow_id, task_id, prerequisite_task_id)
            VALUES (%s, %s, %s)
            """,
            (workflow_id, task_id, prerequisite_id),
        )


def test_failed_edge_insert_rolls_back_entire_submission(workflow_database):
    with psycopg.connect(workflow_database) as conn:
        conn.execute(
            """
            ALTER TABLE workflow_dependencies ADD CONSTRAINT reject_edge_for_test
            CHECK (prerequisite_task_id <> 'second')
            """
        )
    workflow = Workflow(
        [
            Task("first", "test"),
            Task("second", "test"),
            Task("child", "test", ("first", "second")),
        ]
    )

    with pytest.raises(errors.CheckViolation) as exc:
        save_workflow(workflow_database, workflow)

    assert exc.value.diag.constraint_name == "reject_edge_for_test"
    with psycopg.connect(workflow_database) as conn:
        counts = conn.execute(
            """
            SELECT (SELECT count(*) FROM workflows),
                   (SELECT count(*) FROM workflow_tasks),
                   (SELECT count(*) FROM workflow_dependencies)
            """
        ).fetchone()
    assert counts == (0, 0, 0)
