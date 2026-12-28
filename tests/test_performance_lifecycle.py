from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier

import psycopg
import pytest

from examples.parallel_media_workflow import wait_for
from performance import longest_path, overlap, trace_summary, workflow_measurements
from workflow import Task, Workflow
from workflow_engine import (
    FailureKind,
    LeaseSettings,
    claim_next_task,
    complete_task,
    fail_task,
    recover_expired_attempts,
)
from workflow_store import save_workflow


def migrate(db):
    with psycopg.connect(db) as conn:
        conn.execute((Path(__file__).resolve().parents[1] / "db/008_observe_workflow_lifecycle.sql").read_text())


@pytest.fixture
def measured_database(workflow_database):
    return workflow_database


def test_longest_paths_and_overlap_are_not_sums_of_concurrent_work():
    linear = Workflow([Task("A", "op"), Task("B", "op", ("A",)), Task("C", "op", ("B",))])
    assert longest_path(linear, {"A": 2, "B": 3, "C": 5}) == {"seconds": 10, "tasks": ["A", "B", "C"], "reason": None}
    graph = Workflow(
        [Task("D", "op", ("B", "C")), Task("A", "op"), Task("B", "op", ("A",)), Task("C", "op"), Task("E", "op")]
    )
    weights = {"A": 2, "B": 3, "C": 9, "D": 1, "E": 7}
    assert longest_path(graph, weights)["tasks"] == ["C", "D"]
    assert longest_path(graph, weights)["seconds"] == 10
    assert longest_path(graph, {"A": 2})["reason"] == "missing_or_invalid_weights"
    moment = datetime(2026, 1, 1, tzinfo=UTC)
    intervals = [
        (moment, moment + timedelta(seconds=5)),
        (moment + timedelta(seconds=3), moment + timedelta(seconds=7)),
    ]
    assert overlap(intervals) == {"busy_union_seconds": 7, "overlap_seconds": 2, "peak_active": 2}


def test_root_and_fan_in_observations_follow_concurrent_completion(measured_database):
    db = measured_database
    identifier = save_workflow(db, Workflow([Task("a", "op"), Task("b", "op"), Task("join", "op", ("a", "b"))]))
    initial = workflow_measurements(db, identifier)["tasks"]
    assert [task["open_queue_cause"] for task in initial] == ["root", "root", None]
    assert [task["dependency_wait_seconds"] for task in initial] == [0, 0, None]
    claims = [claim_next_task(db, operations={"op"}, worker_id=name) for name in ("worker-a", "worker-b")]
    barrier = Barrier(2, timeout=5)

    def finish(task):
        barrier.wait()
        return complete_task(db, identifier, task.task_id, task.attempt_id)

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert all(pool.map(finish, claims))
    ready = workflow_measurements(db, identifier)["tasks"]
    assert ready[2]["first_ready_at"] >= max(task["terminal_observed_at"] for task in ready[:2])
    assert ready[2]["open_queue_cause"] == "dependencies" and ready[2]["dependency_wait_seconds"] > 0
    child = claim_next_task(db, operations={"op"})
    assert child.task_id == "join"
    assert complete_task(db, identifier, child.task_id, child.attempt_id)
    final = workflow_measurements(db, identifier, worker_count=2)
    assert final["analysis"]["ideal_fixed_weight_bound_seconds"] > 0
    attempt = final["tasks"][2]["attempts"][0]
    assert attempt["queue_cause"] == "dependencies" and attempt["ready_queue_seconds"] >= 0
    assert attempt["queue_entered_at"] == ready[2]["first_ready_at"]


def test_retry_and_elapsed_recovery_have_separate_queue_intervals(measured_database, tmp_path):
    db = measured_database
    identifier = save_workflow(db, Workflow([Task("root", "op")]))
    first = claim_next_task(db, operations={"op"})
    assert fail_task(db, identifier, "root", first.attempt_id, failure_kind=FailureKind.TRANSIENT)
    second = claim_next_task(db, operations={"op"}, settings=LeaseSettings(0.060, 0.020))
    assert wait_for(lambda: recover_expired_attempts(db), "expired attempt", timeout=5) == 1
    replacement = claim_next_task(db, operations={"op"})
    assert complete_task(db, identifier, "root", replacement.attempt_id)
    report = workflow_measurements(db, identifier)
    attempts = report["tasks"][0]["attempts"]
    assert [item["queue_cause"] for item in attempts] == ["root", "retry", "recovery"]
    assert len({item["queue_entered_at"] for item in attempts}) == 3
    assert all(item["ready_queue_seconds"] >= 0 for item in attempts)
    assert attempts[-1]["recover_authorization_to_requeue_seconds"] >= 0
    assert report["analysis"]["reason"] == "requires_clean_success"
    (tmp_path / "trace-killed.jsonl").write_text(
        '{"schema_version":1,"kind":"span","name":"worker.claim","context":{}}\n{"partial'
    )
    (tmp_path / "trace-empty.jsonl").touch()
    evidence = trace_summary(tmp_path, report)
    assert evidence["trace_status"] == "incomplete"
    filtered = trace_summary(tmp_path, report, experiment_id="local-run")
    assert filtered["trace_status"] == "incomplete"
    assert {item["file"] for item in filtered["files"]} == {"trace-empty.jsonl", "trace-killed.jsonl"}
    assert set(evidence["terminal_attempts_without_worker_span"]) == {
        str(x.attempt_id) for x in (first, second, replacement)
    }


def test_skipped_tasks_and_rolled_back_transition_get_no_ready_time(measured_database):
    db = measured_database
    identifier = save_workflow(db, Workflow([Task("root", "op"), Task("child", "op", ("root",))]))
    with psycopg.connect(db) as conn:
        conn.execute(
            "UPDATE workflow_tasks SET status = 'queued' WHERE workflow_id = %s AND task_id = 'child'", (identifier,)
        )
        assert (
            conn.execute(
                "SELECT first_ready_at FROM workflow_tasks WHERE workflow_id = %s AND task_id = 'child'", (identifier,)
            ).fetchone()[0]
            is not None
        )
        conn.rollback()
    claim = claim_next_task(db, operations={"op"})
    assert fail_task(db, identifier, "root", claim.attempt_id)
    result = workflow_measurements(db, identifier)
    child = result["tasks"][1]
    assert child["status"] == "skipped" and child["first_ready_at"] is None
    assert child["dependency_wait_seconds"] is None and not child["attempts"]
    assert result["analysis"]["reason"] == "requires_clean_success"


def test_migration_leaves_historical_readiness_unknown(workflow_runtime_database):
    db = workflow_runtime_database
    identifier = save_workflow(db, Workflow([Task("old", "op")]))
    claim = claim_next_task(db, operations={"op"})
    assert complete_task(db, identifier, "old", claim.attempt_id)
    migrate(db)
    report = workflow_measurements(db, identifier)
    (task,) = report["tasks"]
    assert task["status"] == "succeeded" and report["observed_db_makespan_seconds"] is None
    assert task["initial_observed_at"] is None and task["dependency_wait_seconds"] is None
    assert task["attempts"][0]["ready_queue_seconds"] is None
