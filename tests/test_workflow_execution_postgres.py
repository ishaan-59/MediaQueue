from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from psycopg import errors, sql
from psycopg.conninfo import make_conninfo

from workflow import Task, Workflow
from workflow_engine import (
    WorkflowStatus,
    claim_next_task as claim_with_capabilities,
    complete_task,
    fail_task,
    get_workflow_status,
    process_one_task,
)
from workflow_store import save_workflow


SYNC_TIMEOUT = 8


def claim_next_task(database_url):
    return claim_with_capabilities(database_url, operations={"test"})


def task_states(database_url, workflow_id):
    with psycopg.connect(database_url) as conn:
        rows = conn.execute(
            "SELECT task_id, status FROM workflow_tasks WHERE workflow_id = %s",
            (workflow_id,),
        ).fetchall()
    return dict(rows)


def test_single_task_executes_after_claim_commits(workflow_database):
    workflow_id = save_workflow(workflow_database, Workflow([Task("only", "record")]))
    seen = []

    def record(task):
        # A separate session can see the committed claim and lock the task row.
        with psycopg.connect(workflow_database) as conn:
            row = conn.execute(
                """
                SELECT status FROM workflow_tasks WHERE workflow_id = %s AND task_id = %s
                FOR UPDATE NOWAIT
                """,
                (task.workflow_id, task.task_id),
            ).fetchone()
        seen.append((row, get_workflow_status(workflow_database, workflow_id)))

    assert get_workflow_status(workflow_database, uuid4()) is None
    assert get_workflow_status(workflow_database, workflow_id) is WorkflowStatus.PENDING
    task = process_one_task(workflow_database, {"record": record})

    assert task is not None and task.workflow_id == workflow_id and task.task_id == "only"
    assert seen == [(('running',), WorkflowStatus.RUNNING)]
    assert task_states(workflow_database, workflow_id) == {"only": "succeeded"}
    assert get_workflow_status(workflow_database, workflow_id) is WorkflowStatus.SUCCEEDED
    assert process_one_task(workflow_database, {"record": record}) is None


def test_linear_workflow_dispatches_in_prerequisite_order(workflow_database):
    workflow_id = save_workflow(
        workflow_database,
        Workflow([
            Task("last", "record", ("middle",)),
            Task("middle", "record", ("first",)),
            Task("first", "record"),
        ]),
    )
    seen = []

    def record(task):
        seen.append(task.task_id)

    assert task_states(workflow_database, workflow_id) == {
        "first": "queued", "middle": "blocked", "last": "blocked",
    }
    for expected in ("first", "middle", "last"):
        task = process_one_task(workflow_database, {"record": record})
        assert task is not None and task.task_id == expected
    assert seen == ["first", "middle", "last"]
    assert get_workflow_status(workflow_database, workflow_id) is WorkflowStatus.SUCCEEDED


def test_diamond_waits_for_both_prerequisites(workflow_database):
    workflow_id = save_workflow(
        workflow_database,
        Workflow([
            Task("root", "test"),
            Task("left", "test", ("root",)),
            Task("right", "test", ("root",)),
            Task("join", "test", ("left", "right")),
        ]),
    )
    root = claim_next_task(workflow_database)
    assert root is not None and root.task_id == "root"
    assert claim_next_task(workflow_database) is None
    assert complete_task(workflow_database, workflow_id, "root", root.attempt_id)
    assert task_states(workflow_database, workflow_id) == {
        "root": "succeeded", "left": "queued", "right": "queued", "join": "blocked",
    }

    first = claim_next_task(workflow_database)
    second = claim_next_task(workflow_database)
    assert first is not None and second is not None
    assert {first.task_id, second.task_id} == {"left", "right"}
    assert complete_task(workflow_database, workflow_id, first.task_id, first.attempt_id)
    assert task_states(workflow_database, workflow_id)["join"] == "blocked"
    assert claim_next_task(workflow_database) is None
    assert complete_task(workflow_database, workflow_id, second.task_id, second.attempt_id)
    join = claim_next_task(workflow_database)
    assert join is not None and join.task_id == "join"
    assert complete_task(workflow_database, workflow_id, "join", join.attempt_id)
    assert get_workflow_status(workflow_database, workflow_id) is WorkflowStatus.SUCCEEDED


def test_disconnected_components_and_workflow_scoped_task_ids(workflow_database):
    workflow = Workflow([
        Task("root", "test"),
        Task("child", "test", ("root",)),
        Task("independent", "test"),
    ])
    first_id = save_workflow(workflow_database, workflow)
    second_id = save_workflow(workflow_database, workflow)

    claimed = [claim_next_task(workflow_database) for _ in range(4)]
    roots = {(task.workflow_id, task.task_id): task.attempt_id for task in claimed if task is not None}
    assert set(roots) == {
        (first_id, "root"), (first_id, "independent"),
        (second_id, "root"), (second_id, "independent"),
    }
    assert claim_next_task(workflow_database) is None
    assert complete_task(workflow_database, first_id, "root", roots[first_id, "root"])
    assert task_states(workflow_database, first_id)["child"] == "queued"
    assert task_states(workflow_database, second_id)["child"] == "blocked"
    child = claim_next_task(workflow_database)
    assert child is not None and (child.workflow_id, child.task_id) == (first_id, "child")
    assert complete_task(workflow_database, first_id, "child", child.attempt_id)
    assert get_workflow_status(workflow_database, first_id) is WorkflowStatus.RUNNING
    assert complete_task(workflow_database, first_id, "independent", roots[first_id, "independent"])
    assert get_workflow_status(workflow_database, first_id) is WorkflowStatus.SUCCEEDED
    assert get_workflow_status(workflow_database, second_id) is WorkflowStatus.RUNNING


@pytest.mark.parametrize("task_count", [1, 2])
def test_workers_race_to_claim_queued_tasks(workflow_database, task_count):
    task_ids = {f"task-{i}" for i in range(task_count)}
    workflow_id = save_workflow(
        workflow_database, Workflow(Task(task_id, "test") for task_id in sorted(task_ids))
    )
    ready = Barrier(2, timeout=SYNC_TIMEOUT)

    def claim():
        ready.wait()
        return claim_next_task(workflow_database)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(claim) for _ in range(2)]
        claims = [task for future in futures if (task := future.result(SYNC_TIMEOUT)) is not None]

    assert len(claims) == task_count
    assert {(task.workflow_id, task.task_id) for task in claims} == {
        (workflow_id, task_id) for task_id in task_ids
    }
    assert task_states(workflow_database, workflow_id) == dict.fromkeys(task_ids, "running")
    with psycopg.connect(workflow_database) as conn:
        history = conn.execute(
            "SELECT attempt_id, attempt_number, status FROM workflow_task_attempts WHERE workflow_id = %s",
            (workflow_id,),
        ).fetchall()
    assert set(history) == {(task.attempt_id, 1, "running") for task in claims}


def test_claim_skips_locked_task_without_locking_workflow(workflow_database):
    workflow_id = save_workflow(
        workflow_database, Workflow([Task("locked", "test"), Task("other", "test")])
    )
    with psycopg.connect(workflow_database) as blocker:
        blocker.execute("SELECT 1 FROM workflows WHERE workflow_id = %s FOR UPDATE", (workflow_id,))
        blocker.execute(
            "SELECT 1 FROM workflow_tasks WHERE workflow_id = %s AND task_id = 'locked' FOR UPDATE",
            (workflow_id,),
        )
        claim = claim_next_task(workflow_database)
        assert claim is not None and claim.task_id == "other"
        assert claim_next_task(workflow_database) is None

    claim = claim_next_task(workflow_database)
    assert claim is not None and claim.task_id == "locked"


def test_independent_handlers_in_same_workflow_overlap(workflow_database):
    workflow_id = save_workflow(workflow_database, Workflow([Task("a", "meet"), Task("b", "meet")]))
    both_running = Barrier(2, timeout=SYNC_TIMEOUT)

    def meet(task):
        both_running.wait()

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(process_one_task, workflow_database, {"meet": meet}) for _ in range(2)]
        claims = [future.result(SYNC_TIMEOUT + 2) for future in futures]

    assert {task.task_id for task in claims if task is not None} == {"a", "b"}
    assert task_states(workflow_database, workflow_id) == {"a": "succeeded", "b": "succeeded"}


def test_concurrent_completions_release_shared_dependent(workflow_database, wait_for_blocker):
    workflow_id = save_workflow(
        workflow_database,
        Workflow([Task("left", "test"), Task("right", "test"), Task("join", "test", ("left", "right"))]),
    )
    other_id = save_workflow(workflow_database, Workflow([Task("left", "test")]))
    claimed = [claim_next_task(workflow_database) for _ in range(3)]
    attempts = {(task.workflow_id, task.task_id): task.attempt_id for task in claimed if task is not None}
    assert set(attempts) == {
        (workflow_id, "left"), (workflow_id, "right"), (other_id, "left"),
    }

    # Pause the first completion inside its task update, after it locks the parent.
    with psycopg.connect(workflow_database) as conn:
        conn.execute(
            """
            CREATE FUNCTION pause_left_completion() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock(hashtextextended(current_schema(), 0));
                RETURN NEW;
            END;
            $$;
            CREATE TRIGGER pause_left_completion BEFORE UPDATE ON workflow_tasks
            FOR EACH ROW WHEN (NEW.task_id = 'left' AND NEW.status = 'succeeded')
            EXECUTE FUNCTION pause_left_completion();
            """
        )

    left_name = f"{workflow_id.hex}-left"
    right_name = f"{workflow_id.hex}-right"
    left_url = make_conninfo(workflow_database, application_name=left_name)
    right_url = make_conninfo(workflow_database, application_name=right_name)

    with ThreadPoolExecutor(max_workers=2) as pool:
        with (
            psycopg.connect(workflow_database) as gate,
            psycopg.connect(workflow_database, autocommit=True) as observer,
        ):
            gate.execute("SELECT pg_advisory_xact_lock(hashtextextended(current_schema(), 0))")
            left = pool.submit(complete_task, left_url, workflow_id, "left", attempts[workflow_id, "left"])
            left_pid = wait_for_blocker(observer, left_name, gate.info.backend_pid)
            right = pool.submit(complete_task, right_url, workflow_id, "right", attempts[workflow_id, "right"])
            wait_for_blocker(observer, right_name, left_pid)

            assert task_states(workflow_database, workflow_id) == {
                "left": "running", "right": "running", "join": "blocked",
            }
            assert claim_next_task(workflow_database) is None
            # A different workflow can finish while both completion calls wait.
            assert fail_task(workflow_database, other_id, "left", attempts[other_id, "left"])

        assert left.result(SYNC_TIMEOUT)
        assert right.result(SYNC_TIMEOUT)

    assert task_states(workflow_database, workflow_id) == {
        "left": "succeeded", "right": "succeeded", "join": "queued",
    }
    with psycopg.connect(workflow_database) as conn:
        history = conn.execute(
            "SELECT task_id, status FROM workflow_task_attempts WHERE workflow_id = %s",
            (workflow_id,),
        ).fetchall()
    assert dict(history) == {"left": "succeeded", "right": "succeeded"}
    join = claim_next_task(workflow_database)
    assert join is not None and (join.workflow_id, join.task_id) == (workflow_id, "join")
    assert get_workflow_status(workflow_database, other_id) is WorkflowStatus.FAILED


def test_invalid_and_duplicate_transitions_are_no_ops(workflow_database):
    workflow_id = save_workflow(
        workflow_database, Workflow([Task("root", "test"), Task("child", "test", ("root",))])
    )
    for finish in (complete_task, fail_task):
        assert not finish(workflow_database, workflow_id, "root", uuid4())
        assert not finish(workflow_database, workflow_id, "child", uuid4())
        assert not finish(workflow_database, workflow_id, "missing", uuid4())
        assert not finish(workflow_database, uuid4(), "root", uuid4())

    assert task_states(workflow_database, workflow_id) == {"root": "queued", "child": "blocked"}
    root = claim_next_task(workflow_database)
    assert root is not None
    assert complete_task(workflow_database, workflow_id, "root", root.attempt_id)
    assert claim_next_task(workflow_database) is not None
    assert not complete_task(workflow_database, workflow_id, "root", root.attempt_id)
    assert not fail_task(workflow_database, workflow_id, "root", root.attempt_id)
    assert task_states(workflow_database, workflow_id) == {"root": "succeeded", "child": "running"}


@pytest.mark.parametrize(
    ("finish", "child_state"), [(complete_task, "queued"), (fail_task, "skipped")]
)
def test_completion_rolls_back_if_dependent_update_fails(workflow_database, finish, child_state):
    workflow_id = save_workflow(
        workflow_database, Workflow([Task("root", "test"), Task("child", "test", ("root",))])
    )
    root = claim_next_task(workflow_database)
    assert root is not None
    with psycopg.connect(workflow_database) as conn:
        conn.execute(sql.SQL(
            "ALTER TABLE workflow_tasks ADD CONSTRAINT reject_child_transition_for_test "
            "CHECK (task_id <> 'child' OR status <> {})"
        ).format(sql.Literal(child_state)))

    with pytest.raises(errors.CheckViolation) as exc:
        finish(workflow_database, workflow_id, "root", root.attempt_id)

    assert exc.value.diag.constraint_name == "reject_child_transition_for_test"
    assert task_states(workflow_database, workflow_id) == {"root": "running", "child": "blocked"}
    with psycopg.connect(workflow_database) as conn:
        assert conn.execute(
            "SELECT status, finished_at FROM workflow_task_attempts WHERE attempt_id = %s",
            (root.attempt_id,),
        ).fetchone() == ("running", None)
    assert claim_next_task(workflow_database) is None


def test_permanent_failure_skips_diamond_and_allows_independent_branch(workflow_database, caplog):
    workflow_id = save_workflow(
        workflow_database,
        Workflow([
            Task("a-failure", "broken"),
            Task("left", "record", ("a-failure",)),
            Task("right", "record", ("a-failure",)),
            Task("join", "record", ("left", "right")),
            Task("tail", "record", ("join", "z-independent")),
            Task("z-independent", "record"),
            Task("other-child", "record", ("z-independent",)),
        ]),
    )
    seen = []

    def broken(task):
        raise RuntimeError("deterministic handler exception")

    def record(task):
        seen.append(task.task_id)

    handlers = {"broken": broken, "record": record}
    failed = process_one_task(workflow_database, handlers)
    assert failed is not None and failed.task_id == "a-failure"
    assert "deterministic handler exception" in caplog.text
    assert task_states(workflow_database, workflow_id) == {
        "a-failure": "failed", "left": "skipped", "right": "skipped", "join": "skipped",
        "tail": "skipped", "z-independent": "queued", "other-child": "blocked",
    }
    assert get_workflow_status(workflow_database, workflow_id) is WorkflowStatus.RUNNING
    for task_id in ("a-failure", "left", "join"):
        assert not complete_task(workflow_database, workflow_id, task_id, failed.attempt_id)
        assert not fail_task(workflow_database, workflow_id, task_id, failed.attempt_id)

    assert process_one_task(workflow_database, handlers) is not None
    assert get_workflow_status(workflow_database, workflow_id) is WorkflowStatus.RUNNING
    assert process_one_task(workflow_database, handlers) is not None
    assert process_one_task(workflow_database, handlers) is None
    assert seen == ["z-independent", "other-child"]
    assert task_states(workflow_database, workflow_id)["tail"] == "skipped"
    assert get_workflow_status(workflow_database, workflow_id) is WorkflowStatus.FAILED
