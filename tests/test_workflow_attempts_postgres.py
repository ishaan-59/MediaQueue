from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from threading import Barrier, Event, enumerate as active_threads
from time import monotonic
from uuid import uuid4

import psycopg
import pytest
from psycopg import errors
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

import workflow_engine as engine
from workflow import Task, Workflow
from workflow_store import save_workflow


MIGRATION = Path(__file__).resolve().parents[1] / "db" / "004_create_workflow_task_attempts.sql"
SYNC_TIMEOUT = 8


def submit(database_url, *tasks, max_attempts=3):
    return save_workflow(database_url, Workflow(tasks or [Task("root", "test")]), max_attempts=max_attempts)


def claim(database_url, worker_id="worker", **options):
    task = engine.claim_next_task(database_url, operations={"test"}, worker_id=worker_id, **options)
    assert task is not None
    return task


def key(task):
    return task.workflow_id, task.task_id, task.attempt_id


def history(database_url, workflow_id):
    with psycopg.connect(database_url, row_factory=dict_row) as conn:
        return conn.execute(
            """SELECT * FROM workflow_task_attempts WHERE workflow_id = %s
               ORDER BY task_id, attempt_number""",
            (workflow_id,),
        ).fetchall()


def states(database_url, workflow_id):
    with psycopg.connect(database_url) as conn:
        return dict(conn.execute(
            "SELECT task_id, status FROM workflow_tasks WHERE workflow_id = %s", (workflow_id,)
        ).fetchall())


def expire(database_url, task):
    with psycopg.connect(database_url) as conn:
        conn.execute(
            """
            WITH tick AS (SELECT clock_timestamp() AS now)
            UPDATE workflow_task_attempts AS attempt
            SET started_at = LEAST(started_at, tick.now - interval '2 seconds'),
                heartbeat_at = tick.now - interval '2 seconds',
                lease_expires_at = tick.now - interval '1 second'
            FROM tick WHERE attempt.attempt_id = %s
            """,
            (task.attempt_id,),
        )


def test_attempt_migration_rejects_unresolved_legacy_running_task(legacy_workflow_database):
    workflow_id = uuid4()
    with psycopg.connect(legacy_workflow_database) as conn:
        conn.execute("INSERT INTO workflows (workflow_id) VALUES (%s)", (workflow_id,))
        conn.execute(
            """INSERT INTO workflow_tasks VALUES (%s, 'running', 'test', 0, 'running'),
                                                  (%s, 'finished', 'test', 1, 'succeeded')""",
            (workflow_id, workflow_id),
        )

    with pytest.raises(errors.ObjectNotInPrerequisiteState, match="Running workflow tasks"):
        with psycopg.connect(legacy_workflow_database) as conn:
            conn.execute(MIGRATION.read_text())

    with psycopg.connect(legacy_workflow_database) as conn:
        assert conn.execute("SELECT to_regclass('workflow_task_attempts')").fetchone() == (None,)
        assert states(legacy_workflow_database, workflow_id) == {
            "running": "running", "finished": "succeeded",
        }
        conn.execute("UPDATE workflow_tasks SET status = 'succeeded' WHERE workflow_id = %s", (workflow_id,))
        conn.execute(MIGRATION.read_text())
        assert conn.execute("SELECT DISTINCT max_attempts FROM workflow_tasks").fetchall() == [(3,)]
    assert history(legacy_workflow_database, workflow_id) == []
    assert engine.get_workflow_status(legacy_workflow_database, workflow_id) is engine.WorkflowStatus.SUCCEEDED


def test_attempt_schema_allows_only_one_running_attempt_per_task(workflow_database):
    workflow_id = submit(workflow_database)
    task = claim(workflow_database, "alice")
    row, = history(workflow_database, workflow_id)
    assert row["status"] == "running" and row["finished_at"] is None
    assert row["worker_id"] == "alice" and row["attempt_id"] == task.attempt_id
    assert row["started_at"] == row["heartbeat_at"]
    assert row["lease_expires_at"] - row["started_at"] == timedelta(seconds=30)
    assert states(workflow_database, workflow_id) == {"root": "running"}

    with pytest.raises(errors.UniqueViolation) as exc, psycopg.connect(workflow_database) as conn:
        conn.execute(
            """
            INSERT INTO workflow_task_attempts (
                attempt_id, workflow_id, task_id, attempt_number, worker_id, started_at,
                heartbeat_at, lease_expires_at, status
            )
            SELECT %s, workflow_id, task_id, 2, 'bob', started_at, heartbeat_at, lease_expires_at, status
            FROM workflow_task_attempts WHERE attempt_id = %s
            """,
            (uuid4(), task.attempt_id),
        )
    assert exc.value.diag.constraint_name == "workflow_task_attempts_one_running"
    assert history(workflow_database, workflow_id) == [row]


@pytest.mark.parametrize("fail_insert", [True, False])
def test_claim_rolls_back_if_attempt_or_task_write_fails(workflow_database, fail_insert):
    workflow_id = submit(workflow_database)
    with psycopg.connect(workflow_database) as conn:
        if fail_insert:
            conn.execute("ALTER TABLE workflow_task_attempts ADD CHECK (worker_id <> 'rejected')")
        else:
            conn.execute("ALTER TABLE workflow_tasks ADD CHECK (status <> 'running')")

    with pytest.raises(errors.CheckViolation):
        engine.claim_next_task(workflow_database, operations={"test"}, worker_id="rejected")

    assert states(workflow_database, workflow_id) == {"root": "queued"}
    assert history(workflow_database, workflow_id) == []


@pytest.mark.parametrize("next_worker", ["worker-a", "worker-b"])
def test_expiry_and_reclaim_fence_old_attempt(workflow_database, next_worker):
    workflow_id = submit(workflow_database, Task("root", "test"), Task("child", "test", ("root",)))
    assert engine.get_workflow_status(workflow_database, workflow_id) is engine.WorkflowStatus.PENDING
    first = claim(workflow_database, "worker-a")
    expire(workflow_database, first)

    for action in (engine.renew_lease, engine.complete_task, engine.fail_task):
        assert not action(workflow_database, *key(first))
    assert states(workflow_database, workflow_id) == {"root": "running", "child": "blocked"}
    assert engine.recover_expired_attempts(workflow_database) == 1
    assert engine.recover_expired_attempts(workflow_database) == 0
    assert states(workflow_database, workflow_id) == {"root": "queued", "child": "blocked"}
    assert engine.get_workflow_status(workflow_database, workflow_id) is engine.WorkflowStatus.RUNNING

    second = claim(workflow_database, next_worker)
    assert first.attempt_number == 1 and second.attempt_number == 2
    assert first.attempt_id != second.attempt_id and second.worker_id == next_worker
    current = history(workflow_database, workflow_id)[1]
    for action in (engine.renew_lease, engine.complete_task, engine.fail_task):
        assert not action(workflow_database, *key(first))
    assert history(workflow_database, workflow_id)[1] == current
    assert engine.complete_task(workflow_database, *key(second))
    assert not engine.renew_lease(workflow_database, *key(second))
    assert states(workflow_database, workflow_id) == {"root": "succeeded", "child": "queued"}
    assert engine.complete_task(workflow_database, *key(claim(workflow_database)))

    by_task = {(row["task_id"], row["attempt_number"]): row for row in history(workflow_database, workflow_id)}
    expired = by_task["root", 1]
    assert expired["status"] == "expired" and expired["failure_kind"] == "lease_expired"
    assert expired["error"] and expired["finished_at"] >= expired["lease_expires_at"]
    assert by_task["root", 2]["status"] == "succeeded"
    assert engine.get_workflow_status(workflow_database, workflow_id) is engine.WorkflowStatus.SUCCEEDED


def test_heartbeat_renews_only_the_matching_task_and_token(workflow_database):
    workflow_id = submit(workflow_database, Task("a", "test"), Task("b", "test"))
    a = claim(workflow_database)
    b = claim(workflow_database)
    before_a, before_b = history(workflow_database, workflow_id)
    for action in (engine.renew_lease, engine.complete_task, engine.fail_task):
        assert not action(workflow_database, workflow_id, a.task_id, uuid4())
        assert not action(workflow_database, workflow_id, a.task_id, b.attempt_id)
    assert history(workflow_database, workflow_id) == [before_a, before_b]

    assert engine.renew_lease(workflow_database, *key(a))
    after_a, after_b = history(workflow_database, workflow_id)
    assert after_a["heartbeat_at"] > before_a["heartbeat_at"]
    assert after_a["lease_expires_at"] > before_a["lease_expires_at"]
    assert after_a["lease_expires_at"] - after_a["heartbeat_at"] == timedelta(seconds=30)
    assert after_b == before_b


def test_blocking_handler_receives_heartbeats_and_thread_is_joined(workflow_database, monkeypatch):
    workflow_id = submit(workflow_database)
    renewed = Event()
    renew = engine.renew_lease

    def signal_renewal(*args):
        result = renew(*args)
        if result:
            renewed.set()
        return result

    monkeypatch.setattr(engine, "renew_lease", signal_renewal)

    def blocking(task):
        assert renewed.wait(SYNC_TIMEOUT)
        assert any(thread.name == f"workflow-heartbeat-{task.attempt_id}" for thread in active_threads())

    task = engine.process_one_task(
        workflow_database, {"test": blocking}, settings=engine.LeaseSettings(15, 0.02)
    )
    assert task is not None
    assert all(thread.name != f"workflow-heartbeat-{task.attempt_id}" for thread in active_threads())
    row, = history(workflow_database, workflow_id)
    assert row["status"] == "succeeded" and row["heartbeat_at"] > row["started_at"]


def test_transient_handler_failure_retries_and_preserves_history(workflow_database):
    workflow_id = submit(workflow_database, Task("root", "flaky"), Task("child", "test", ("root",)))

    def flaky(task):
        if task.attempt_number == 1:
            raise engine.RetryableTaskError("test-only diagnostic payload")

    one = engine.process_one_task(workflow_database, {"flaky": flaky})
    assert one is not None and one.attempt_number == 1
    assert states(workflow_database, workflow_id) == {"root": "queued", "child": "blocked"}
    assert engine.get_workflow_status(workflow_database, workflow_id) is engine.WorkflowStatus.RUNNING
    two = engine.process_one_task(workflow_database, {"flaky": flaky})
    assert two is not None and two.attempt_number == 2
    assert states(workflow_database, workflow_id) == {"root": "succeeded", "child": "queued"}
    first, second = history(workflow_database, workflow_id)
    assert (first["status"], first["failure_kind"], second["status"]) == ("failed", "transient", "succeeded")
    assert first["error"] and "test-only diagnostic payload" not in first["error"]


@pytest.mark.parametrize("exception, kind", [
    (engine.PermanentTaskError, "permanent"), (ValueError, "unexpected"),
])
def test_permanent_and_unexpected_failures_do_not_retry(workflow_database, exception, kind):
    workflow_id = submit(workflow_database)

    def fail(task):
        raise exception("invalid configuration or handler error")

    task = engine.process_one_task(workflow_database, {"test": fail})
    assert task is not None
    assert engine.claim_next_task(workflow_database, operations={"test"}) is None
    row, = history(workflow_database, workflow_id)
    assert row["status"] == "failed" and row["failure_kind"] == kind
    assert row["finished_at"] is not None and row["error"]
    assert engine.get_workflow_status(workflow_database, workflow_id) is engine.WorkflowStatus.FAILED


@pytest.mark.parametrize("retry_mode", ["handler", "expiration"])
def test_budget_exhaustion_skips_descendants_but_keeps_independent_branch(workflow_database, retry_mode):
    workflow_id = submit(
        workflow_database, Task("a-root", "test"), Task("child", "test", ("a-root",)),
        Task("grandchild", "test", ("child",)), Task("z-other", "other"), max_attempts=2,
    )

    def transient(task):
        raise engine.RetryableTaskError("transient")

    for attempt_number, expected in [(1, "queued"), (2, "failed")]:
        if retry_mode == "handler":
            task = engine.process_one_task(workflow_database, {"test": transient})
            assert task is not None
        else:
            task = claim(workflow_database, worker_id=f"worker-{attempt_number}")
            expire(workflow_database, task)
            assert engine.recover_expired_attempts(workflow_database) == 1
        assert task.attempt_number == attempt_number
        assert states(workflow_database, workflow_id)["a-root"] == expected
        assert engine.get_workflow_status(workflow_database, workflow_id) is engine.WorkflowStatus.RUNNING

    assert states(workflow_database, workflow_id) == {
        "a-root": "failed", "child": "skipped", "grandchild": "skipped", "z-other": "queued",
    }
    outcome = "failed" if retry_mode == "handler" else "expired"
    assert [row["status"] for row in history(workflow_database, workflow_id)] == [outcome, outcome]
    assert engine.process_one_task(workflow_database, {"other": lambda task: None}) is not None
    assert engine.claim_next_task(workflow_database, operations={"test", "other"}) is None
    assert engine.get_workflow_status(workflow_database, workflow_id) is engine.WorkflowStatus.FAILED


def test_recovery_rolls_back_attempt_task_and_skips_together(workflow_database):
    workflow_id = submit(workflow_database, Task("root", "test"), Task("child", "test", ("root",)), max_attempts=1)
    task = claim(workflow_database)
    expire(workflow_database, task)
    with psycopg.connect(workflow_database) as conn:
        conn.execute("ALTER TABLE workflow_tasks ADD CHECK (status <> 'skipped')")

    before = history(workflow_database, workflow_id)
    with pytest.raises(errors.CheckViolation):
        engine.recover_expired_attempts(workflow_database)

    assert history(workflow_database, workflow_id) == before
    assert states(workflow_database, workflow_id) == {"root": "running", "child": "blocked"}


def test_concurrent_recovery_claims_same_candidate_once(workflow_database, monkeypatch):
    workflow_id = submit(workflow_database)
    expire(workflow_database, claim(workflow_database))
    both_selected = Barrier(2, timeout=SYNC_TIMEOUT)
    finish = engine._finish_attempt

    def finish_together(*args):
        both_selected.wait()
        return finish(*args)

    monkeypatch.setattr(engine, "_finish_attempt", finish_together)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(engine.recover_expired_attempts, workflow_database) for _ in range(2)]
        assert sorted(future.result(SYNC_TIMEOUT) for future in futures) == [0, 1]

    assert states(workflow_database, workflow_id) == {"root": "queued"}
    row, = history(workflow_database, workflow_id)
    assert row["status"] == "expired" and row["finished_at"] is not None


@pytest.mark.parametrize("action", [engine.renew_lease, engine.complete_task, engine.fail_task])
def test_authorization_clock_is_read_after_waiting_for_attempt_lock(
    workflow_database, wait_for_blocker, action
):
    workflow_id = submit(workflow_database)
    task = claim(workflow_database)
    app_name = f"authorization-{uuid4().hex}"
    worker_url = make_conninfo(workflow_database, application_name=app_name)

    with ThreadPoolExecutor(max_workers=1) as pool:
        with (
            psycopg.connect(workflow_database) as gate,
            psycopg.connect(workflow_database, autocommit=True) as observer,
        ):
            gate.execute(
                "SELECT 1 FROM workflow_task_attempts WHERE attempt_id = %s FOR UPDATE", (task.attempt_id,)
            )
            waiting = pool.submit(action, worker_url, *key(task))
            wait_for_blocker(observer, app_name, gate.info.backend_pid)
            # This deadline is after the waiting transaction started and before it gets the lock.
            gate.execute(
                "UPDATE workflow_task_attempts SET lease_expires_at = clock_timestamp() WHERE attempt_id = %s",
                (task.attempt_id,),
            )
        assert waiting.result(SYNC_TIMEOUT) is False

    assert engine.recover_expired_attempts(workflow_database) == 1
    assert states(workflow_database, workflow_id) == {"root": "queued"}
    assert history(workflow_database, workflow_id)[0]["status"] == "expired"


@pytest.mark.parametrize("action", [engine.renew_lease, engine.complete_task])
def test_recovery_rechecks_candidate_after_heartbeat_or_completion_wins(
    workflow_database, wait_for_blocker, action
):
    workflow_id = submit(workflow_database)
    task = claim(workflow_database)
    worker_name = f"lease-operation-{task.attempt_id.hex}"
    recovery_name = f"lease-recovery-{task.attempt_id.hex}"
    worker_url = make_conninfo(workflow_database, application_name=worker_name)
    recovery_url = make_conninfo(workflow_database, application_name=recovery_name)

    with psycopg.connect(workflow_database) as conn:
        # The trigger stops the authorized write after the engine has checked the lease clock.
        conn.execute(
            """
            CREATE FUNCTION pause_attempt_write() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock(hashtextextended(current_schema(), 0));
                RETURN NEW;
            END;
            $$;
            CREATE TRIGGER pause_attempt_write BEFORE UPDATE ON workflow_task_attempts
            FOR EACH ROW WHEN (NEW.status = 'succeeded' OR NEW.heartbeat_at > OLD.heartbeat_at)
            EXECUTE FUNCTION pause_attempt_write();
            """
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        with (
            psycopg.connect(workflow_database) as gate,
            psycopg.connect(workflow_database, autocommit=True) as observer,
        ):
            gate.execute("SELECT pg_advisory_xact_lock(hashtextextended(current_schema(), 0))")
            observer.execute(
                """
                WITH tick AS (SELECT clock_timestamp() AS now)
                UPDATE workflow_task_attempts AS attempt
                SET started_at = tick.now - interval '28 seconds',
                    heartbeat_at = tick.now - interval '28 seconds',
                    lease_expires_at = tick.now + interval '2 seconds'
                FROM tick WHERE attempt.attempt_id = %s
                """,
                (task.attempt_id,),
            )
            worker = pool.submit(action, worker_url, *key(task))
            worker_pid = wait_for_blocker(observer, worker_name, gate.info.backend_pid)

            # Wait for the exact database condition that makes recovery select the old version.
            deadline = monotonic() + SYNC_TIMEOUT
            poll = Event()
            while monotonic() < deadline:
                expired, = observer.execute(
                    "SELECT lease_expires_at <= clock_timestamp() FROM workflow_task_attempts WHERE attempt_id = %s",
                    (task.attempt_id,),
                ).fetchone()
                if expired:
                    break
                poll.wait(0.01)
            else:
                pytest.fail("The original lease did not expire while the authorized write waited")

            recovery = pool.submit(engine.recover_expired_attempts, recovery_url)
            wait_for_blocker(observer, recovery_name, worker_pid)

        assert worker.result(SYNC_TIMEOUT) is True
        assert recovery.result(SYNC_TIMEOUT) == 0

    expected = "running" if action is engine.renew_lease else "succeeded"
    assert states(workflow_database, workflow_id) == {"root": expected}
    row, = history(workflow_database, workflow_id)
    assert row["status"] == expected and row["failure_kind"] is None
    assert engine.recover_expired_attempts(workflow_database) == 0
