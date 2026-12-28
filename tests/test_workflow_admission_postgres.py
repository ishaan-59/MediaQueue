from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from psycopg import errors

import workflow_engine as engine
from workflow import Task, Workflow
from workflow_artifacts import ArtifactOperation, get_published_artifact
from workflow_spec import OperationContract, SemanticValidationError, TaskSpec
from workflow_store import load_workflow, save_artifact_workflow, save_workflow


def runtime(db, workflow_id):
    with psycopg.connect(db) as conn:
        states = dict(conn.execute(
            "SELECT task_id, status FROM workflow_tasks WHERE workflow_id = %s", (workflow_id,)
        ).fetchall())
        attempts = conn.execute(
            "SELECT task_id, attempt_number, worker_id, status FROM workflow_task_attempts WHERE workflow_id = %s",
            (workflow_id,),
        ).fetchall()
    return states, attempts


def test_incompatible_control_worker_skips_earlier_queued_work_without_spending_budget(workflow_database):
    db = workflow_database
    earlier = save_workflow(db, Workflow([Task("old", "other")]), max_attempts=1)
    later = save_workflow(db, Workflow([Task("new", "supported")]))

    task = engine.process_one_task(db, {"supported": lambda task: None}, worker_id="only-supported")
    assert task is not None and task.workflow_id == later
    assert engine.process_one_task(db, {"supported": lambda task: None}) is None
    assert runtime(db, earlier) == ({"old": "queued"}, [])
    assert engine.get_workflow_status(db, earlier) is engine.WorkflowStatus.PENDING
    finding, = engine.report_unavailable_tasks(db, control_operations={"supported"}, artifact_aware=False)
    assert (finding.workflow_id, finding.task_id, finding.operation, finding.contract_revision) == (
        earlier, "old", "other", None,
    )

    assert engine.process_one_task(db, {"other": lambda task: None}, worker_id="compatible").attempt_number == 1
    assert runtime(db, earlier) == ({"old": "succeeded"}, [("old", 1, "compatible", "succeeded")])


@pytest.mark.parametrize("revision", ["2", "3"])
def test_competing_artifact_registries_claim_only_their_exact_contract(workflow_database, storage, revision):
    db = workflow_database
    left = OperationContract("render", "2", outputs={"out": "text"})
    # Both cases exercise a fingerprint mismatch. The second also changes the revision.
    right = OperationContract("render", revision, outputs={"out": "bytes"})
    left_id = save_artifact_workflow(db, [TaskSpec("root", "render")], {"render": left}, max_attempts=1)
    right_id = save_artifact_workflow(db, [TaskSpec("root", "render")], {"render": right}, max_attempts=1)
    both_running = Barrier(2, timeout=8)

    def registry_for(contract, expected_workflow, content):
        def handler(context):
            assert context.task.workflow_id == expected_workflow
            both_running.wait()
            context.output_path("out").write_bytes(content)
            return ("out",)

        return {"render": ArtifactOperation(contract, handler)}

    left_registry = registry_for(left, left_id, b"first contract")
    right_registry = registry_for(right, right_id, b"second contract")
    finding, = engine.report_unavailable_tasks(db, artifact_operations=right_registry, artifact_aware=True)
    assert (finding.workflow_id, finding.contract_revision, finding.contract_fingerprint) == (
        left_id, left.revision, left.fingerprint,
    )
    assert engine.claim_next_artifact_task(db, storage, {}) is None

    with ThreadPoolExecutor(max_workers=2) as pool:
        latter = pool.submit(engine.process_one_artifact_task, db, storage, right_registry, worker_id="right")
        former = pool.submit(engine.process_one_artifact_task, db, storage, left_registry, worker_id="left")
        assert (former.result(9).workflow_id, latter.result(9).workflow_id) == (left_id, right_id)

    assert runtime(db, left_id) == ({"root": "succeeded"}, [("root", 1, "left", "succeeded")])
    assert runtime(db, right_id) == ({"root": "succeeded"}, [("root", 1, "right", "succeeded")])
    assert get_published_artifact(db, storage, left_id, "root", "out").path.read_bytes() == b"first contract"
    assert get_published_artifact(db, storage, right_id, "root", "out").path.read_bytes() == b"second contract"


def test_public_claim_requires_capabilities():
    with pytest.raises(TypeError, match="operations"):
        engine.claim_next_task("unused")


@pytest.mark.parametrize("task_id, operation", [
    ("x" * 257, "valid"), ("a\x00b", "valid"), ("task", "a b"), ("task", "a" * 97),
])
def test_new_control_identifiers_are_checked_before_database_access(task_id, operation):
    with pytest.raises(SemanticValidationError):
        save_workflow("unused", Workflow([Task(task_id, operation)]))


def test_migration_preserves_historical_identifiers_and_allows_their_tasks_to_finish(workflow_artifact_database):
    db = workflow_artifact_database
    workflow_id = uuid4()
    old_task_id = "legacy" * 50
    with psycopg.connect(db) as conn:
        conn.execute("INSERT INTO workflows (workflow_id) VALUES (%s)", (workflow_id,))
        conn.execute(
            "INSERT INTO workflow_tasks (workflow_id, task_id, operation, position, status) VALUES (%s, %s, %s, 0, 'queued')",
            (workflow_id, old_task_id, "legacy handler"),
        )
    migration = Path(__file__).resolve().parents[1] / "db" / "006_harden_workflow_runtime.sql"
    with psycopg.connect(db) as conn:
        conn.execute(migration.read_text())

    assert load_workflow(db, workflow_id).task(old_task_id).operation == "legacy handler"
    assert engine.process_one_task(db, {"legacy handler": lambda task: None}).task_id == old_task_id
    assert runtime(db, workflow_id)[0] == {old_task_id: "succeeded"}


def test_database_guards_new_identifiers_and_terminal_status_updates(workflow_database):
    db = workflow_database
    workflow_id = save_workflow(db, Workflow([Task("root", "test")]))
    for task_id, op in [(" \t", "test"), ("x" * 257, "test"), ("new", "invalid operation")]:
        with pytest.raises(errors.CheckViolation, match="Invalid workflow task or operation identifier"):
            with psycopg.connect(db) as conn:
                conn.execute(
                    """INSERT INTO workflow_tasks (workflow_id, task_id, operation, position, status)
                       VALUES (%s, %s, %s, 1, 'queued')""",
                    (workflow_id, task_id, op),
                )
    task = engine.process_one_task(db, {"test": lambda task: None})
    with pytest.raises(errors.CheckViolation, match="Illegal workflow task status transition"):
        with psycopg.connect(db) as conn:
            conn.execute("UPDATE workflow_tasks SET status = 'queued' WHERE workflow_id = %s", (workflow_id,))
    with pytest.raises(errors.CheckViolation, match="Terminal workflow attempt status cannot change"):
        with psycopg.connect(db) as conn:
            conn.execute("UPDATE workflow_task_attempts SET status = 'running', finished_at = NULL WHERE attempt_id = %s",
                         (task.attempt_id,))
    assert runtime(db, workflow_id)[0] == {"root": "succeeded"}
