from unittest.mock import Mock
from uuid import uuid4

import pytest

import workflow_engine as engine
from workflow import Task, Workflow, WorkflowValidationError
from workflow_store import save_workflow


@pytest.mark.parametrize(
    ("states", "status"),
    [
        ({"queued"}, engine.WorkflowStatus.PENDING),
        ({"queued", "blocked"}, engine.WorkflowStatus.PENDING),
        ({"running"}, engine.WorkflowStatus.RUNNING),
        ({"succeeded", "queued"}, engine.WorkflowStatus.RUNNING),
        ({"failed", "skipped", "queued"}, engine.WorkflowStatus.RUNNING),
        ({"failed", "running"}, engine.WorkflowStatus.RUNNING),
        ({"succeeded"}, engine.WorkflowStatus.SUCCEEDED),
        ({"succeeded", "failed", "skipped"}, engine.WorkflowStatus.FAILED),
        ({"succeeded", "skipped"}, engine.WorkflowStatus.FAILED),
    ],
)
def test_workflow_status_rules(states, status):
    assert engine._derive_workflow_status(states) is status


def test_empty_workflow_has_no_execution_status():
    with pytest.raises(WorkflowValidationError):
        engine._derive_workflow_status(set())


def test_workflow_waiting_for_retry_is_running():
    assert engine._derive_workflow_status(
        {"queued", "blocked"}, has_attempts=True
    ) is engine.WorkflowStatus.RUNNING


@pytest.mark.parametrize(
    "lease, interval", [(0, 1), (30, -1), (5, 5), (5, 6), (float("inf"), 1), (30, float("nan")), (30, True)]
)
def test_invalid_lease_settings(lease, interval):
    with pytest.raises(ValueError):
        engine.LeaseSettings(lease, interval)


@pytest.mark.parametrize("budget", [0, -1, 1.5, True, 2_147_483_648])
def test_invalid_attempt_budget_is_rejected_before_submission(budget):
    with pytest.raises(ValueError, match="max_attempts"):
        save_workflow("db", Workflow([Task("task", "test")]), max_attempts=budget)


@pytest.fixture
def dispatch(monkeypatch):
    task = engine.ClaimedTask(uuid4(), "task", "test", uuid4(), 1, "test-worker")
    claim = Mock(return_value=task)
    complete = Mock()
    fail = Mock()
    monkeypatch.setattr(engine, "claim_next_task", claim)
    monkeypatch.setattr(engine, "complete_task", complete)
    monkeypatch.setattr(engine, "fail_task", fail)
    return task, claim, complete, fail


def test_dispatch_is_idle_without_a_claim(dispatch):
    _, claim, complete, fail = dispatch
    claim.return_value = None
    handler = Mock()

    assert engine.process_one_task("db", {"test": handler}) is None
    handler.assert_not_called()
    complete.assert_not_called()
    fail.assert_not_called()


def test_dispatch_uses_registered_handler(dispatch):
    task, claim, complete, fail = dispatch
    handler = Mock()

    assert engine.process_one_task("db", {"test": handler}) == task
    assert set(claim.call_args.kwargs["operations"]) == {"test"}
    handler.assert_called_once_with(task)
    complete.assert_called_once_with("db", task.workflow_id, task.task_id, task.attempt_id)
    fail.assert_not_called()


def test_dispatch_propagates_database_completion_errors(dispatch):
    _, _, complete, fail = dispatch
    complete.side_effect = RuntimeError("completion unavailable")

    with pytest.raises(RuntimeError, match="completion unavailable"):
        engine.process_one_task("db", {"test": Mock()})

    fail.assert_not_called()
