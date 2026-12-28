from concurrent.futures import ThreadPoolExecutor
from threading import Event, enumerate as active_threads
from time import monotonic
from uuid import uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

import workflow_engine as engine
from artifact_storage import published_key
from workflow_artifacts import ArtifactOperation, get_published_artifact, report_orphans
from workflow_spec import OperationContract, TaskSpec
from workflow_store import save_artifact_workflow


SYNC_TIMEOUT = 8
MAKE = OperationContract("make", "1", outputs={"out": "text"})


def produce(context):
    context.output_path("out").write_bytes(b"prepared output")
    return ("out",)


def attempt(db, workflow_id):
    with psycopg.connect(db) as conn:
        return conn.execute(
            """
            SELECT attempt.attempt_id, attempt.status, task.status, attempt.heartbeat_at, attempt.lease_expires_at,
                   attempt.finished_at FROM workflow_task_attempts AS attempt JOIN workflow_tasks AS task USING (workflow_id, task_id)
            WHERE workflow_id = %s
            """,
            (workflow_id,),
        ).fetchone()


def expire(db, task):
    with psycopg.connect(db) as conn:
        conn.execute(
            """
            WITH tick AS (SELECT clock_timestamp() AS at)
            UPDATE workflow_task_attempts SET started_at = tick.at - interval '2 seconds',
                heartbeat_at = tick.at - interval '2 seconds', lease_expires_at = tick.at - interval '1 second'
            FROM tick WHERE attempt_id = %s
            """,
            (task.attempt_id,),
        )


def redirect_heartbeat(monkeypatch, url):
    renew = engine.renew_lease
    monkeypatch.setattr(engine, "renew_lease", lambda _url, *identity: renew(url, *identity))


def test_artifact_heartbeat_renews_while_completion_waits_for_workflow_lock(
    workflow_database, storage, monkeypatch, wait_for_blocker,
):
    db = workflow_database
    workflow_id = save_artifact_workflow(db, [TaskSpec("root", "make")], {"make": MAKE})
    worker_name = f"finisher-{uuid4().hex}"
    worker_url = make_conninfo(db, application_name=worker_name)
    redirect_heartbeat(monkeypatch, make_conninfo(db, application_name="m51-parent-wait-heartbeat"))
    operations = {"make": ArtifactOperation(MAKE, produce)}

    with ThreadPoolExecutor(max_workers=1) as pool:
        with psycopg.connect(db) as gate, psycopg.connect(db, autocommit=True) as observer:
            gate.execute("SELECT 1 FROM workflows WHERE workflow_id = %s FOR NO KEY UPDATE", (workflow_id,))
            finished = pool.submit(engine.process_one_artifact_task, worker_url, storage, operations,
                                   settings=engine.LeaseSettings(2, 0.05))
            wait_for_blocker(observer, worker_name, gate.info.backend_pid)
            attempt_id, _, _, original_heartbeat, original_deadline, _ = attempt(db, workflow_id)
            wait_until = monotonic() + SYNC_TIMEOUT
            while monotonic() < wait_until:
                old_lease_elapsed, still_renewed = observer.execute(
                    """
                    SELECT clock_timestamp() >= %s, heartbeat_at > %s AND lease_expires_at > clock_timestamp()
                    FROM workflow_task_attempts WHERE attempt_id = %s
                    """,
                    (original_deadline, original_heartbeat, attempt_id),
                ).fetchone()
                if old_lease_elapsed:
                    assert still_renewed
                    break
                # Poll a database condition, not an assumed lock delay.
                Event().wait(0.01)
            else:
                pytest.fail("The original lease did not elapse while completion waited")

        assert finished.result(SYNC_TIMEOUT).attempt_id == attempt_id

    row = attempt(db, workflow_id)
    assert row[1:3] == ("succeeded", "succeeded")
    assert row[5] >= original_deadline
    assert get_published_artifact(db, storage, workflow_id, "root", "out").path.read_bytes() == b"prepared output"
    assert all(thread.name != f"workflow-heartbeat-{attempt_id}" for thread in active_threads())


def test_heartbeat_waiting_behind_completion_cannot_renew_terminal_attempt(
    workflow_database, storage, monkeypatch, wait_for_blocker,
):
    db = workflow_database
    workflow_id = save_artifact_workflow(db, [TaskSpec("root", "make")], {"make": MAKE})
    worker_name, heartbeat_name = (f"m51-{uuid4().hex}" for _ in range(2))
    worker_url = make_conninfo(db, application_name=worker_name)
    redirect_heartbeat(monkeypatch, make_conninfo(db, application_name=heartbeat_name))
    with psycopg.connect(db) as conn:
        conn.execute(
            """
            CREATE FUNCTION gate_succeeded_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock(hashtextextended(current_schema(), 0));
                RETURN NEW;
            END;
            $$;
            CREATE TRIGGER gate_succeeded_attempt BEFORE UPDATE OF status ON workflow_task_attempts
            FOR EACH ROW WHEN (NEW.status = 'succeeded') EXECUTE FUNCTION gate_succeeded_attempt();
            """
        )
    with ThreadPoolExecutor(max_workers=1) as pool:
        with psycopg.connect(db) as gate, psycopg.connect(db, autocommit=True) as observer:
            gate.execute("SELECT pg_advisory_xact_lock(hashtextextended(current_schema(), 0))")
            worker = pool.submit(engine.process_one_artifact_task, worker_url, storage,
                                 {"make": ArtifactOperation(MAKE, produce)}, settings=engine.LeaseSettings(20, 0.05))
            worker_pid = wait_for_blocker(observer, worker_name, gate.info.backend_pid)
            wait_for_blocker(observer, heartbeat_name, worker_pid)
            active = attempt(db, workflow_id)
            assert active[1:3] == ("running", "running")

        assert worker.result(SYNC_TIMEOUT).attempt_id == active[0]

    terminal = attempt(db, workflow_id)
    assert terminal[1:3] == ("succeeded", "succeeded")
    assert terminal[3:5] == active[3:5]
    assert terminal[5] is not None
    assert get_published_artifact(db, storage, workflow_id, "root", "out") is not None
    assert all(thread.name != f"workflow-heartbeat-{active[0]}" for thread in active_threads())


@pytest.mark.parametrize("when", ["preparation", "authorization"])
def test_artifact_expiry_before_authorization_cannot_publish(workflow_database, storage, monkeypatch, when):
    db = workflow_database
    workflow_id = save_artifact_workflow(db, [TaskSpec("root", "make")], {"make": MAKE})
    claims = []

    def handler(context):
        claims.append(context.task)
        return produce(context)

    if when == "preparation":
        copy_new = storage._copy_new

        def expire_while_copying(*args):
            expire(db, claims[0])
            return copy_new(*args)

        monkeypatch.setattr(storage, "_copy_new", expire_while_copying)
    else:
        complete = engine.complete_artifact_task

        def expire_before_authorizing(database_url, store, task, prepared):
            assert storage.resolve(published_key(workflow_id, task.attempt_id, "out"), 15).exists()
            expire(db, task)
            return complete(database_url, store, task, prepared)

        monkeypatch.setattr(engine, "complete_artifact_task", expire_before_authorizing)

    task = engine.process_one_artifact_task(db, storage, {"make": ArtifactOperation(MAKE, handler)})
    assert attempt(db, workflow_id)[1:3] == ("running", "running")
    assert get_published_artifact(db, storage, workflow_id, "root", "out") is None
    assert report_orphans(db, storage) == ()
    assert engine.recover_expired_attempts(db) == 1
    assert attempt(db, workflow_id)[1:3] == ("expired", "queued")
    assert {(row.area, row.attempt_id) for row in report_orphans(db, storage)} == {
        ("staging", task.attempt_id), ("published", task.attempt_id),
    }


def test_connection_failure_during_outcome_reporting_joins_heartbeat_and_keeps_prepared_files(
    workflow_database, storage, monkeypatch,
):
    db = workflow_database
    workflow_id = save_artifact_workflow(db, [TaskSpec("root", "make")], {"make": MAKE})

    def fail_at_completion(database_url, store, task, prepared):
        assert any(thread.name == f"workflow-heartbeat-{task.attempt_id}" for thread in active_threads())
        raise psycopg.OperationalError("disconnected while reporting outcome")

    monkeypatch.setattr(engine, "complete_artifact_task", fail_at_completion)
    with pytest.raises(psycopg.OperationalError, match="disconnected"):
        engine.process_one_artifact_task(db, storage, {"make": ArtifactOperation(MAKE, produce)})
    attempt_id, *state = attempt(db, workflow_id)
    assert state[:2] == ["running", "running"]
    assert state[-1] is None
    assert all(thread.name != f"workflow-heartbeat-{attempt_id}" for thread in active_threads())
    assert storage.resolve(published_key(workflow_id, attempt_id, "out"), 15).read_bytes() == b"prepared output"
    assert get_published_artifact(db, storage, workflow_id, "root", "out") is None
