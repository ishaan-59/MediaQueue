import io
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import errors

import workflow_engine as engine
from artifact_storage import (
    ArtifactError, ArtifactStorage, MissingArtifactError, StorageConfigurationError, published_key, source_key,
)
from workflow_artifacts import (
    ArtifactOperation, bind_artifact_storage, get_published_artifact, reconcile_artifact_storage,
    register_source_artifact,
)
from workflow_spec import OperationContract, TaskSpec
from workflow_store import save_artifact_workflow


def test_wrong_root_with_matching_marker_is_rejected_before_claim_or_registration(workflow_database, storage, tmp_path):
    db = workflow_database
    contract = OperationContract("make", "1", outputs={"out": "text"})
    workflow_id = save_artifact_workflow(db, [TaskSpec("root", "make")], {"make": contract})
    wrong = ArtifactStorage(tmp_path / "other-root")
    wrong.install_namespace(storage.read_namespace())

    def make(ctx):
        ctx.output_path("out").write_bytes(b"official")
        return ("out",)

    registry = {"make": ArtifactOperation(contract, make)}
    with pytest.raises(StorageConfigurationError, match="does not match"):
        engine.process_one_artifact_task(db, wrong, registry)
    with pytest.raises(StorageConfigurationError):
        register_source_artifact(db, wrong, io.BytesIO(b"data"), "text")
    assert wrong.source_entries() == {}
    with psycopg.connect(db) as conn:
        assert conn.execute("SELECT count(*) FROM workflow_task_attempts").fetchone() == (0,)
    assert engine.get_workflow_status(db, workflow_id) is engine.WorkflowStatus.PENDING

    assert engine.process_one_artifact_task(db, storage, registry).attempt_number == 1
    with pytest.raises(StorageConfigurationError):
        get_published_artifact(db, wrong, workflow_id, "root", "out")
    official = get_published_artifact(db, storage, workflow_id, "root", "out")
    assert official.path.read_bytes() == b"official"
    report = reconcile_artifact_storage(db, storage)
    assert [(row.storage_key, row.status) for row in report.published] == [(official.storage_key, "published")]
    assert not any(candidate.area == "published" for candidate in report.attempt_orphans)


def test_upgrade_binds_only_a_root_with_the_existing_authoritative_files(workflow_artifact_database, tmp_path):
    db = workflow_artifact_database
    root = ArtifactStorage(tmp_path / "existing")
    other = ArtifactStorage(tmp_path / "wrong")
    artifact_id = uuid4()
    size = root.copy_source(io.BytesIO(b"history"), artifact_id)
    migration = Path(__file__).resolve().parents[1] / "db" / "006_harden_workflow_runtime.sql"
    with psycopg.connect(db) as conn:
        conn.execute(
            "INSERT INTO source_artifacts (artifact_id, artifact_type, storage_key, size_bytes) VALUES (%s, 'text', %s, %s)",
            (artifact_id, source_key(artifact_id), size),
        )
        conn.execute(migration.read_text())

    with pytest.raises(StorageConfigurationError, match="Bind"):
        reconcile_artifact_storage(db, root)
    with pytest.raises(MissingArtifactError):
        bind_artifact_storage(db, other)
    assert other.read_namespace() is None
    namespace = bind_artifact_storage(db, root)
    assert root.read_namespace() == namespace
    assert bind_artifact_storage(db, root) == namespace
    assert reconcile_artifact_storage(db, root).sources[0].status == "registered"


def test_bind_never_overwrites_another_catalog_marker(workflow_database, tmp_path):
    root = ArtifactStorage(tmp_path / "foreign")
    marker = uuid4()
    root.install_namespace(marker)
    with pytest.raises(StorageConfigurationError, match="different catalog"):
        bind_artifact_storage(workflow_database, root)
    assert root.read_namespace() == marker
    with psycopg.connect(workflow_database) as conn:
        assert conn.execute("SELECT root_path FROM artifact_storage_config").fetchone() == (None,)


def test_source_copy_failure_leaves_no_registration_or_final_file(workflow_database, storage):
    class BrokenStream(io.BytesIO):
        def read(self, size):
            if self.tell():
                raise OSError("read interrupted")
            return super().read(size)

    with pytest.raises(ArtifactError, match="source copy"):
        register_source_artifact(workflow_database, storage, BrokenStream(b"partial input"), "text")
    assert reconcile_artifact_storage(workflow_database, storage).sources == ()
    assert storage.source_entries() == {}


def test_reconciliation_distinguishes_sources_and_partial_files(workflow_database, storage):
    db = workflow_database
    registered, missing, inconsistent = (
        register_source_artifact(db, storage, io.BytesIO(data), "text") for data in (b"good", b"gone", b"old size")
    )
    with psycopg.connect(db) as conn:
        conn.execute("ALTER TABLE source_artifacts ADD CONSTRAINT reject_source CHECK (artifact_type <> 'rejected')")
    with pytest.raises(errors.CheckViolation):
        register_source_artifact(db, storage, io.BytesIO(b"copy without a ledger row"), "rejected")

    (storage.root / source_key(missing)).unlink()
    wrong_file = storage.root / source_key(inconsistent)
    wrong_file.chmod(0o600)
    wrong_file.write_bytes(b"different byte size")
    partial = f"sources/.partial-{uuid4().hex}"
    (storage.root / partial).write_bytes(b"crash during copy")
    unsafe = source_key(uuid4())
    (storage.root / unsafe).symlink_to(storage.root / source_key(registered))

    findings = {finding.storage_key: finding for finding in reconcile_artifact_storage(db, storage).sources}
    assert findings[source_key(registered)].status == "registered"
    assert findings[source_key(missing)].status == "missing"
    assert findings[source_key(inconsistent)].status == "inconsistent"
    assert findings[unsafe].status == "inconsistent"
    assert findings[partial].status == "partial"
    unregistered, = [finding for finding in findings.values() if finding.status == "unregistered"]
    assert (storage.root / unregistered.storage_key).read_bytes() == b"copy without a ledger row"
    assert (storage.root / source_key(registered)).read_bytes() == b"good"


def test_source_commit_acknowledgment_loss_preserves_registered_file(workflow_database, storage, monkeypatch):
    db = workflow_database
    connect = psycopg.connect
    calls = 0

    class LostAcknowledgment:
        def __enter__(self):
            self.conn = connect(db)
            return self.conn.__enter__()

        def __exit__(self, error_type, error, traceback):
            self.conn.__exit__(error_type, error, traceback)
            if error_type is None:
                raise psycopg.OperationalError("source commit acknowledgment lost")

    def connect_for_registration(*args, **kwargs):
        nonlocal calls
        calls += 1
        return connect(*args, **kwargs) if calls == 1 else LostAcknowledgment()

    with monkeypatch.context() as patch:
        patch.setattr(psycopg, "connect", connect_for_registration)
        with pytest.raises(psycopg.OperationalError, match="acknowledgment lost"):
            register_source_artifact(db, storage, io.BytesIO(b"committed source"), "text")

    finding, = reconcile_artifact_storage(db, storage).sources
    assert finding.status == "registered"
    assert (storage.root / finding.storage_key).read_bytes() == b"committed source"


def test_reconciliation_flags_an_inconsistent_ledger_row_without_treating_it_as_an_orphan(workflow_database, storage):
    db = workflow_database
    contract = OperationContract("make", "1", outputs={"out": "text"})
    workflow_id = save_artifact_workflow(db, [TaskSpec("root", "make")], {"make": contract})
    task = engine.claim_next_artifact_task(db, storage, {"make": ArtifactOperation(contract, lambda ctx: ())})
    key = published_key(workflow_id, task.attempt_id, "out")
    with psycopg.connect(db) as conn:
        conn.execute(
            """INSERT INTO workflow_published_artifacts
               (artifact_id, workflow_id, task_id, attempt_id, output_name, storage_key, size_bytes)
               VALUES (%s, %s, 'root', %s, 'out', %s, 0)""",
            (uuid4(), workflow_id, task.attempt_id, key),
        )

    report = reconcile_artifact_storage(db, storage)
    assert [(row.storage_key, row.status) for row in report.published] == [(key, "inconsistent")]
    assert report.attempt_orphans == ()
    assert get_published_artifact(db, storage, workflow_id, "root", "out") is None
