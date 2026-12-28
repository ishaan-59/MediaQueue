import io
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier, Event
from uuid import uuid4

import psycopg
import pytest
from psycopg import errors
from psycopg.conninfo import make_conninfo

import workflow_engine as engine
from artifact_storage import ArtifactError, PreparedOutputs, published_key
from workflow_artifacts import ArtifactOperation, get_published_artifact, register_source_artifact, report_orphans
from workflow_spec import OperationContract, Parameter, SemanticValidationError, SourceRef, TaskOutputRef, TaskSpec
from workflow_store import load_artifact_workflow, load_workflow, save_artifact_workflow, save_workflow
from workflow import Task, Workflow


MIGRATION = Path(__file__).resolve().parents[1] / "db" / "005_create_workflow_artifacts.sql"
MAKE = OperationContract("make", "1", outputs={"out": "text"})
COPY = OperationContract("copy", "1", {"body": {"text"}}, {"out": "text"})
SYNC_TIMEOUT = 8


TEST_REGISTRY = {contract.operation: ArtifactOperation(contract, lambda ctx: ()) for contract in (MAKE, COPY)}


def states(database_url, workflow_id):
    with psycopg.connect(database_url) as conn:
        return dict(conn.execute(
            "SELECT task_id, status FROM workflow_tasks WHERE workflow_id = %s", (workflow_id,)
        ).fetchall())


def output_rows(database_url, workflow_id):
    with psycopg.connect(database_url) as conn:
        return conn.execute(
            """
            SELECT task_id, attempt_id, output_name FROM workflow_published_artifacts
            WHERE workflow_id = %s ORDER BY task_id, output_name
            """,
            (workflow_id,),
        ).fetchall()


def expire(database_url, attempt_id):
    with psycopg.connect(database_url) as conn:
        conn.execute(
            """
            WITH tick AS (SELECT clock_timestamp() AS at)
            UPDATE workflow_task_attempts AS attempt SET started_at = tick.at - interval '2 seconds',
                heartbeat_at = tick.at - interval '2 seconds', lease_expires_at = tick.at - interval '1 second'
            FROM tick WHERE attempt.attempt_id = %s
            """,
            (attempt_id,),
        )


def claim(database_url, storage):
    task = engine.claim_next_artifact_task(database_url, storage, TEST_REGISTRY)
    assert task is not None
    return task


def stage(storage, task, files):
    staging = storage.create_staging(task.workflow_id, task.attempt_id)
    for name, contents in files.items():
        (staging / name).write_bytes(contents)
    return staging


def prepare(storage, task, *names):
    return storage.prepare_outputs(task.workflow_id, task.task_id, task.attempt_id, names, names)


def copy_input(context):
    context.output_path("out").write_bytes(context.inputs["body"].path.read_bytes())
    return ("out",)


def simple_workflow(database_url):
    return save_artifact_workflow(database_url, [
        TaskSpec("producer", "make"),
        TaskSpec("consumer", "copy", {"body": TaskOutputRef("producer", "out")}),
    ], {"make": MAKE, "copy": COPY})


def test_migration_keeps_existing_workflow_states_and_active_attempt(workflow_attempt_database):
    db = workflow_attempt_database
    workflow_id, attempt_id = uuid4(), uuid4()
    before = {state: state for state in ("queued", "blocked", "running", "succeeded", "failed", "skipped")}
    with psycopg.connect(db) as conn, conn.cursor() as cursor:
        cursor.execute("INSERT INTO workflows (workflow_id) VALUES (%s)", (workflow_id,))
        cursor.executemany(
            "INSERT INTO workflow_tasks (workflow_id, task_id, operation, position, status) VALUES (%s, %s, 'test', %s, %s)",
            ((workflow_id, state, i, state) for i, state in enumerate(before)),
        )
        cursor.execute("INSERT INTO workflow_dependencies VALUES (%s, 'blocked', 'queued')", (workflow_id,))
        cursor.execute(
            """
            INSERT INTO workflow_task_attempts (
                attempt_id, workflow_id, task_id, attempt_number, worker_id, started_at, heartbeat_at, lease_expires_at, status
            ) VALUES (%s, %s, 'running', 1, 'existing', now(), now(), now() + interval '30 seconds', 'running')
            """,
            (attempt_id, workflow_id),
        )
    with psycopg.connect(db) as conn:
        conn.execute(MIGRATION.read_text())
        assert conn.execute("SELECT artifact_aware FROM workflows").fetchone() == (False,)
        assert conn.execute("SELECT is_control FROM workflow_dependencies").fetchone() == (True,)
        assert conn.execute("SELECT attempt_id FROM workflow_task_attempts").fetchone() == (attempt_id,)
        assert conn.execute("SELECT count(*) FROM workflow_artifact_tasks").fetchone() == (0,)
    assert states(db, workflow_id) == before
    assert load_artifact_workflow(db, workflow_id) is None
    assert output_rows(db, workflow_id) == []
    assert engine.complete_task(db, workflow_id, "running", attempt_id)


def test_definition_round_trip_and_edge_provenance(workflow_database, storage):
    db = workflow_database
    source = register_source_artifact(db, storage, io.BytesIO(b"sample"), "text")
    tasks = (
        TaskSpec("producer", "copy", {"body": SourceRef(source)}),
        TaskSpec("gate", "make"),
        TaskSpec("consumer", "copy", {"body": TaskOutputRef("producer", "out")},
                 {"options": {"prefixes": ["a", "b"]}}, ("producer", "gate")),
        TaskSpec("only-data", "copy", {"body": TaskOutputRef("consumer", "out")}),
    )
    copy = OperationContract("copy", "2", COPY.inputs, COPY.outputs, {"options": Parameter("object", required=False)})
    workflow_id = save_artifact_workflow(db, tasks, {"copy": copy, "make": MAKE})

    assert load_artifact_workflow(db, workflow_id) == tasks
    graph = load_workflow(db, workflow_id)
    assert graph.prerequisites("consumer") == ("producer", "gate")
    assert graph.prerequisites("only-data") == ("consumer",)
    with psycopg.connect(db) as conn:
        assert conn.execute(
            """SELECT task_id, prerequisite_task_id, is_control FROM workflow_dependencies
               WHERE workflow_id = %s ORDER BY task_id, prerequisite_task_id""", (workflow_id,),
        ).fetchall() == [
            ("consumer", "gate", True), ("consumer", "producer", True), ("only-data", "consumer", False),
        ]


def test_submission_errors_leave_no_partial_graph(workflow_database, storage):
    db = workflow_database
    with pytest.raises(SemanticValidationError, match="unknown source"):
        save_artifact_workflow(db, [TaskSpec("t", "copy", {"body": SourceRef(uuid4())})], {"copy": COPY})

    source = register_source_artifact(db, storage, io.BytesIO(b"source"), "text")
    with psycopg.connect(db) as conn:
        conn.execute("ALTER TABLE workflow_input_bindings ADD CHECK (input_name <> 'body')")
    with pytest.raises(errors.CheckViolation):
        save_artifact_workflow(db, [TaskSpec("t", "copy", {"body": SourceRef(source)})], {"copy": COPY})

    with psycopg.connect(db) as conn:
        assert conn.execute("""
            SELECT (SELECT count(*) FROM workflows), (SELECT count(*) FROM workflow_tasks),
                   (SELECT count(*) FROM workflow_artifact_tasks), (SELECT count(*) FROM workflow_output_specs),
                   (SELECT count(*) FROM workflow_input_bindings), (SELECT count(*) FROM source_artifacts)
        """).fetchone() == (0, 0, 0, 0, 0, 1)


def test_database_rejects_cross_workflow_bindings_and_publication_ownership(workflow_database, storage):
    db = workflow_database
    own_id = simple_workflow(db)
    other_id = save_artifact_workflow(db, [TaskSpec("other", "make")], {"make": MAKE})
    with pytest.raises(errors.ForeignKeyViolation), psycopg.connect(db) as conn:
        conn.execute(
            """INSERT INTO workflow_input_bindings (workflow_id, task_id, input_name, upstream_task_id, upstream_output_name)
               VALUES (%s, 'consumer', 'cross', 'other', 'out')""", (own_id,),
        )

    claims = {task.workflow_id: task for task in (claim(db, storage), claim(db, storage))}
    wrong_attempt = claims[other_id].attempt_id
    with pytest.raises(errors.ForeignKeyViolation), psycopg.connect(db) as conn:
        conn.execute(
            """
            INSERT INTO workflow_published_artifacts
                (artifact_id, workflow_id, task_id, attempt_id, output_name, storage_key, size_bytes)
            VALUES (%s, %s, 'producer', %s, 'out', %s, 1)
            """,
            (uuid4(), own_id, wrong_attempt, published_key(own_id, wrong_attempt, "out")),
        )
    assert output_rows(db, own_id) == []


def test_control_worker_keeps_its_queue_and_artifact_completion_requires_all_outputs(workflow_database, storage):
    db = workflow_database
    workflow_id = simple_workflow(db)
    assert engine.process_one_task(db, {}) is None
    control_id = save_workflow(db, Workflow([Task("producer", "control")]))
    assert engine.process_one_task(db, {"control": lambda task: None}).workflow_id == control_id
    task = claim(db, storage)
    assert not engine.complete_task(db, workflow_id, task.task_id, task.attempt_id)
    empty = PreparedOutputs(workflow_id, task.task_id, task.attempt_id, ())
    with pytest.raises(ArtifactError, match="saved task definition"):
        engine.complete_artifact_task(db, storage, task, empty)
    with pytest.raises(errors.CheckViolation, match="requires a succeeded attempt"), psycopg.connect(db) as conn:
        conn.execute("UPDATE workflow_tasks SET status = 'succeeded' WHERE workflow_id = %s AND task_id = 'producer'",
                     (workflow_id,))
    assert states(db, workflow_id) == {"producer": "running", "consumer": "blocked"}


def test_parallel_sources_and_named_fan_in(workflow_database, storage):
    db = workflow_database
    stream = io.BytesIO(b"Original")
    source = register_source_artifact(db, storage, stream, "text")
    stream.close()
    split = OperationContract("split", "1", COPY.inputs, {"selected": "text", "alternate": "text"})
    join = OperationContract("join", "1", {"left": {"text"}, "right": {"text"}}, {"out": "text"})
    workflow_id = save_artifact_workflow(db, [
        TaskSpec("left", "split", {"body": SourceRef(source)}),
        TaskSpec("right", "copy", {"body": SourceRef(source)}),
        TaskSpec("finish", "join", {
            "left": TaskOutputRef("left", "selected"), "right": TaskOutputRef("right", "out"),
        }),
    ], {"split": split, "copy": COPY, "join": join})
    both_running = Barrier(2, timeout=SYNC_TIMEOUT)

    def split_handler(ctx):
        both_running.wait()
        ctx.output_path("alternate").write_bytes(b"wrong output, same type")
        ctx.output_path("selected").write_bytes(ctx.inputs["body"].path.read_bytes().upper())
        return ("alternate", "selected")

    def copy_handler(ctx):
        both_running.wait()
        return copy_input(ctx)

    def join_handler(ctx):
        ctx.output_path("out").write_bytes(ctx.inputs["left"].path.read_bytes() + b"+" + ctx.inputs["right"].path.read_bytes())
        return ("out",)

    operations = {
        "split": ArtifactOperation(split, split_handler), "copy": ArtifactOperation(COPY, copy_handler),
        "join": ArtifactOperation(join, join_handler),
    }
    with ThreadPoolExecutor(max_workers=2) as pool:
        work = [pool.submit(engine.process_one_artifact_task, db, storage, operations) for _ in range(2)]
        found = {future.result(SYNC_TIMEOUT + 1).task_id for future in work}
    assert found == {"left", "right"}
    assert states(db, workflow_id) == {"left": "succeeded", "right": "succeeded", "finish": "queued"}
    assert engine.process_one_artifact_task(db, storage, operations).task_id == "finish"
    assert engine.get_workflow_status(db, workflow_id) is engine.WorkflowStatus.SUCCEEDED

    out = get_published_artifact(db, storage, workflow_id, "finish", "out")
    alternate = get_published_artifact(db, storage, workflow_id, "left", "alternate")
    assert out.path.read_bytes() == b"ORIGINAL+Original"
    assert out.artifact_type == "text" and out.size_bytes == len(b"ORIGINAL+Original")
    assert alternate.path.read_bytes() == b"wrong output, same type"
    assert len(output_rows(db, workflow_id)) == 4


def test_identical_task_and_output_names_in_two_workflows_are_independent(workflow_database, storage):
    db = workflow_database
    ids = []
    for contents in (b"first", b"second"):
        source = register_source_artifact(db, storage, io.BytesIO(contents), "text")
        ids.append(save_artifact_workflow(db, [TaskSpec("same", "copy", {"body": SourceRef(source)})], {"copy": COPY}))
    operations = {"copy": ArtifactOperation(COPY, copy_input)}
    for _ in ids:
        assert engine.process_one_artifact_task(db, storage, operations) is not None
    first, second = (get_published_artifact(db, storage, workflow_id, "same", "out") for workflow_id in ids)
    assert first.path != second.path
    assert (first.path.read_bytes(), second.path.read_bytes()) == (b"first", b"second")


@pytest.mark.parametrize("case", ["duplicate", "unexpected", "missing-name", "missing-file"])
def test_invalid_returned_outputs_fail_without_publication(workflow_database, storage, case):
    db = workflow_database
    workflow_id = simple_workflow(db)

    def invalid(ctx):
        if case != "missing-file":
            ctx.output_path("out").write_bytes(b"staging")
        return {"duplicate": ("out", "out"), "unexpected": ("out", "extra"),
                "missing-name": (), "missing-file": ("out",)}[case]

    result = engine.process_one_artifact_task(db, storage, {"make": ArtifactOperation(MAKE, invalid)})
    assert result is not None
    assert states(db, workflow_id) == {"producer": "failed", "consumer": "skipped"}
    assert output_rows(db, workflow_id) == []
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT failure_kind FROM workflow_task_attempts WHERE attempt_id = %s", (result.attempt_id,)
        ).fetchone() == ("permanent",)


def test_changed_contract_stays_queued_without_spending_an_attempt(workflow_database, storage):
    db = workflow_database
    workflow_id = simple_workflow(db)
    changed = OperationContract("make", "1", outputs={"out": "audio"})
    called = []
    assert engine.process_one_artifact_task(db, storage, {"make": ArtifactOperation(changed, called.append)}) is None
    assert called == []
    assert states(db, workflow_id) == {"producer": "queued", "consumer": "blocked"}
    with psycopg.connect(db) as conn:
        assert conn.execute("SELECT count(*) FROM workflow_task_attempts WHERE workflow_id = %s", (workflow_id,)).fetchone() == (0,)


def test_artifact_handler_can_consume_an_input_without_producing_files(workflow_database, storage):
    db = workflow_database
    source = register_source_artifact(db, storage, io.BytesIO(b"validate me"), "text")
    contract = OperationContract("inspect", "1", {"body": {"text"}})
    workflow_id = save_artifact_workflow(db, [TaskSpec("check", "inspect", {"body": SourceRef(source)})],
                                        {"inspect": contract})

    def inspect(ctx):
        assert ctx.inputs["body"].path.read_bytes() == b"validate me"
        return ()

    assert engine.process_one_artifact_task(db, storage, {"inspect": ArtifactOperation(contract, inspect)})
    assert states(db, workflow_id) == {"check": "succeeded"}
    assert output_rows(db, workflow_id) == []


def test_missing_published_file_is_a_permanent_input_failure(workflow_database, storage):
    db = workflow_database
    workflow_id = simple_workflow(db)
    task = claim(db, storage)
    stage(storage, task, {"out": b"expected"})
    assert engine.complete_artifact_task(db, storage, task, prepare(storage, task, "out"))
    get_published_artifact(db, storage, workflow_id, "producer", "out").path.unlink()

    with pytest.raises(ArtifactError, match="Cannot open managed artifact"):
        get_published_artifact(db, storage, workflow_id, "producer", "out")
    called = []
    engine.process_one_artifact_task(db, storage, {"copy": ArtifactOperation(COPY, called.append)})
    assert called == []
    assert states(db, workflow_id) == {"producer": "succeeded", "consumer": "failed"}


def test_expired_writer_cannot_publish_or_change_the_reclaimers_official_output(workflow_database, storage):
    db = workflow_database
    workflow_id = simple_workflow(db)
    first = claim(db, storage)
    old_stage = stage(storage, first, {"out": b"first attempt"})
    old_result = prepare(storage, first, "out")
    expire(db, first.attempt_id)

    assert not engine.complete_artifact_task(db, storage, first, old_result)
    assert report_orphans(db, storage) == ()  # Expiration alone does not finalize an attempt.
    assert engine.recover_expired_attempts(db) == 1
    second = claim(db, storage)
    new_stage = stage(storage, second, {"out": b"second attempt"})
    new_result = prepare(storage, second, "out")
    assert new_stage != old_stage and second.attempt_number == 2
    assert not engine.complete_artifact_task(db, storage, second, old_result)
    assert engine.complete_artifact_task(db, storage, second, new_result)
    assert not engine.complete_artifact_task(db, storage, second, new_result)

    (old_stage / "out").write_bytes(b"old handler wrote again")
    assert not engine.complete_artifact_task(db, storage, first, old_result)
    official = get_published_artifact(db, storage, workflow_id, "producer", "out")
    assert official.path.read_bytes() == b"second attempt"
    assert output_rows(db, workflow_id) == [("producer", second.attempt_id, "out")]

    # A second row for the same logical output is rejected even with another scoped attempt and key.
    with pytest.raises(errors.UniqueViolation) as exc, psycopg.connect(db) as conn:
        conn.execute(
            """
            INSERT INTO workflow_published_artifacts
                (artifact_id, workflow_id, task_id, attempt_id, output_name, storage_key, size_bytes)
            VALUES (%s, %s, 'producer', %s, 'out', %s, 13)
            """,
            (uuid4(), workflow_id, first.attempt_id, published_key(workflow_id, first.attempt_id, "out")),
        )
    assert exc.value.diag.constraint_name == "workflow_published_artifacts_one_output"

    result = engine.process_one_artifact_task(db, storage, {"copy": ArtifactOperation(COPY, copy_input)})
    assert result.task_id == "consumer"
    assert get_published_artifact(db, storage, workflow_id, "consumer", "out").path.read_bytes() == b"second attempt"
    assert engine.get_workflow_status(db, workflow_id) is engine.WorkflowStatus.SUCCEEDED
    with psycopg.connect(db) as conn:
        assert conn.execute(
            """SELECT status FROM workflow_task_attempts WHERE workflow_id = %s AND task_id = 'producer'
               ORDER BY attempt_number""", (workflow_id,),
        ).fetchall() == [("expired",), ("succeeded",)]

    candidates = report_orphans(db, storage)
    assert {(candidate.attempt_id, candidate.area) for candidate in candidates} == {
        (first.attempt_id, "staging"), (first.attempt_id, "published"),
        (second.attempt_id, "staging"), (result.attempt_id, "staging"),
    }
    assert official.path.exists()


def test_publication_becomes_visible_together_with_success_and_dependent_release(
    workflow_database, storage, wait_for_blocker,
):
    db = workflow_database
    workflow_id = simple_workflow(db)
    producer = claim(db, storage)
    stage(storage, producer, {"out": b"atomic"})
    result = prepare(storage, producer, "out")
    name = f"publish-{producer.attempt_id.hex}"
    worker_db = make_conninfo(db, application_name=name)
    with psycopg.connect(db) as conn:
        conn.execute(
            """
            CREATE FUNCTION pause_publication() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM workflow_published_artifacts
                    WHERE workflow_id = NEW.workflow_id AND task_id = NEW.task_id
                ) THEN RAISE EXCEPTION 'artifact metadata must be written before task success';
                END IF;
                PERFORM pg_advisory_xact_lock(hashtextextended(current_schema(), 0));
                RETURN NEW;
            END;
            $$;
            CREATE TRIGGER pause_publication BEFORE UPDATE ON workflow_tasks FOR EACH ROW
            WHEN (NEW.task_id = 'producer' AND NEW.status = 'succeeded') EXECUTE FUNCTION pause_publication();
            """
        )
    with ThreadPoolExecutor(max_workers=1) as pool:
        with psycopg.connect(db) as gate, psycopg.connect(db, autocommit=True) as observer:
            gate.execute("SELECT pg_advisory_xact_lock(hashtextextended(current_schema(), 0))")
            future = pool.submit(engine.complete_artifact_task, worker_db, storage, producer, result)
            wait_for_blocker(observer, name, gate.info.backend_pid)
            assert output_rows(db, workflow_id) == []
            assert get_published_artifact(db, storage, workflow_id, "producer", "out") is None
            assert states(db, workflow_id) == {"producer": "running", "consumer": "blocked"}
            assert engine.claim_next_artifact_task(db, storage, TEST_REGISTRY) is None
        assert future.result(SYNC_TIMEOUT)

    assert states(db, workflow_id) == {"producer": "succeeded", "consumer": "queued"}
    assert get_published_artifact(db, storage, workflow_id, "producer", "out").path.read_bytes() == b"atomic"
    assert claim(db, storage).task_id == "consumer"


@pytest.mark.parametrize("fail_at", ["insert", "release"])
def test_publication_rollback_leaves_only_prepared_files_and_recoverable_attempt(workflow_database, storage, fail_at):
    db = workflow_database
    multi = OperationContract("make", "1", outputs={"out": "text", "second": "text"})
    workflow_id = save_artifact_workflow(db, [
        TaskSpec("producer", "make"), TaskSpec("consumer", "copy", {"body": TaskOutputRef("producer", "out")}),
    ], {"make": multi, "copy": COPY})
    with psycopg.connect(db) as conn:
        if fail_at == "insert":
            conn.execute("ALTER TABLE workflow_published_artifacts ADD CHECK (output_name <> 'second')")
        else:
            conn.execute("ALTER TABLE workflow_tasks ADD CHECK (task_id <> 'consumer' OR status <> 'queued')")

    def produce(ctx):
        ctx.output_path("out").write_bytes(b"first")
        ctx.output_path("second").write_bytes(b"second")
        return ("out", "second")

    with pytest.raises(errors.CheckViolation):
        engine.process_one_artifact_task(db, storage, {"make": ArtifactOperation(multi, produce)})

    assert states(db, workflow_id) == {"producer": "running", "consumer": "blocked"}
    assert output_rows(db, workflow_id) == []
    assert report_orphans(db, storage) == ()
    with psycopg.connect(db) as conn:
        attempt_id, status, finished = conn.execute(
            "SELECT attempt_id, status, finished_at FROM workflow_task_attempts WHERE workflow_id = %s", (workflow_id,),
        ).fetchone()
    assert (status, finished) == ("running", None)
    assert storage.resolve(published_key(workflow_id, attempt_id, "out"), 5).read_bytes() == b"first"

    expire(db, attempt_id)
    assert engine.recover_expired_attempts(db) == 1
    candidates = report_orphans(db, storage)
    assert {(candidate.attempt_id, candidate.area) for candidate in candidates} == {
        (attempt_id, "staging"), (attempt_id, "published"),
    }


def test_ambiguous_commit_does_not_remove_files_and_report_protects_official_output(
    workflow_database, storage, monkeypatch,
):
    db = workflow_database
    workflow_id = simple_workflow(db)
    task = claim(db, storage)
    stage(storage, task, {"out": b"durable"})
    prepared = prepare(storage, task, "out")
    connect = psycopg.connect

    class LostAcknowledgment:
        def __enter__(self):
            self.conn = connect(db)
            return self.conn.__enter__()

        def __exit__(self, error_type, error, traceback):
            self.conn.__exit__(error_type, error, traceback)
            if error_type is None:
                raise psycopg.OperationalError("commit response lost after server committed")

    with monkeypatch.context() as patch:
        patch.setattr(psycopg, "connect", lambda database_url: LostAcknowledgment())
        with pytest.raises(psycopg.OperationalError, match="commit response lost"):
            engine.complete_artifact_task(db, storage, task, prepared)

    official = get_published_artifact(db, storage, workflow_id, "producer", "out")
    assert official.path.read_bytes() == b"durable"
    assert states(db, workflow_id) == {"producer": "succeeded", "consumer": "queued"}
    assert [(candidate.attempt_id, candidate.area) for candidate in report_orphans(db, storage)] == [
        (task.attempt_id, "staging"),
    ]


def test_heartbeat_remains_active_during_artifact_preparation(workflow_database, storage, monkeypatch):
    db = workflow_database
    workflow_id = save_artifact_workflow(db, [TaskSpec("producer", "make")], {"make": MAKE})
    copying = Event()
    renewed_during_copy = Event()
    renew = engine.renew_lease
    copy = storage._copy_new

    def observe_heartbeat(*args):
        result = renew(*args)
        if result and copying.is_set():
            renewed_during_copy.set()
        return result

    def gated_copy(*args):
        copying.set()
        assert renewed_during_copy.wait(SYNC_TIMEOUT)
        return copy(*args)

    def handler(ctx):
        ctx.output_path("out").write_bytes(b"lease stays live")
        return ("out",)

    monkeypatch.setattr(engine, "renew_lease", observe_heartbeat)
    monkeypatch.setattr(storage, "_copy_new", gated_copy)
    engine.process_one_artifact_task(db, storage, {"make": ArtifactOperation(MAKE, handler)},
                                     settings=engine.LeaseSettings(15, 0.02))
    assert renewed_during_copy.is_set()
    assert states(db, workflow_id) == {"producer": "succeeded"}
