from dataclasses import replace
from io import BytesIO
from pathlib import Path

import psycopg
import pytest

from media.operations import CONTRACTS, VIDEO_TYPE
from media.probe import inspect_jpeg, inspect_video
from media.tools import MediaConfigurationError, MediaTools, ToolTimedOut
from workflow_artifacts import ArtifactOperation, get_published_artifact, register_source_artifact
from workflow_cli import main as workflow_cli
from workflow_engine import (
    LeaseSettings, WorkerConfigurationError, WorkflowStatus, get_workflow_status, process_one_artifact_task,
    recover_expired_attempts,
)
from workflow_spec import OperationContract, SemanticValidationError, SourceRef, TaskOutputRef, TaskSpec
from workflow_store import save_artifact_workflow


def _pipeline(source_id):
    return [
        TaskSpec("compress", "media.compress", {"video": SourceRef(source_id)}, {"max_height": 120}),
        TaskSpec("trim", "media.trim", {"video": TaskOutputRef("compress", "video")},
                 {"start_seconds": 2, "end_seconds": 3.5}),
        TaskSpec("thumbnail", "media.thumbnail", {"video": TaskOutputRef("trim", "video")}, {"timestamp_seconds": 0.5}),
    ]


def _thumbnail_workflow(db, storage, path):
    with path.open("rb") as stream:
        source_id = register_source_artifact(db, storage, stream, VIDEO_TYPE)
    spec = TaskSpec("thumbnail", "media.thumbnail", {"video": SourceRef(source_id)})
    return save_artifact_workflow(db, [spec], CONTRACTS, max_attempts=2)


def _state(db, workflow_id):
    with psycopg.connect(db) as conn:
        tasks = conn.execute(
            "SELECT task_id, status FROM workflow_tasks WHERE workflow_id = %s ORDER BY position",
            (workflow_id,),
        ).fetchall()
        attempts = conn.execute(
            """
            SELECT task_id, attempt_number, attempt.status, failure_kind
            FROM workflow_task_attempts AS attempt JOIN workflow_tasks USING (workflow_id, task_id)
            WHERE workflow_id = %s ORDER BY position, attempt_number
            """,
            (workflow_id,),
        ).fetchall()
    return tasks, attempts


def test_pipeline_publishes_real_outputs_and_consumes_only_official_artifacts(
    workflow_database, storage, media_tools, media_operations, media_sources,
):
    db = workflow_database
    with media_sources[0].open("rb") as stream:
        source_id = register_source_artifact(db, storage, stream, VIDEO_TYPE)
    specs = _pipeline(source_id)
    wrong_trim = replace(specs[1], parameters={"start_seconds": 2, "end_seconds": 1})
    with pytest.raises(SemanticValidationError, match="start_seconds < end_seconds"):
        save_artifact_workflow(db, [specs[0], wrong_trim, specs[2]], CONTRACTS)
    with psycopg.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM workflows").fetchone() == (0,)
        assert conn.execute("SELECT artifact_id, artifact_type FROM source_artifacts").fetchall() == [(source_id, VIDEO_TYPE)]

    workflow_id = save_artifact_workflow(db, specs, CONTRACTS)
    assert _state(db, workflow_id) == ([("compress", "queued"), ("trim", "blocked"), ("thumbnail", "blocked")], [])
    assert get_workflow_status(db, workflow_id) is WorkflowStatus.PENDING

    contract = CONTRACTS["media.compress"]
    incompatible = OperationContract(contract.operation, contract.revision, contract.inputs, contract.outputs)
    mismatched = {contract.operation: ArtifactOperation(incompatible, pytest.fail)}
    assert process_one_artifact_task(db, storage, mismatched) is None
    assert _state(db, workflow_id)[1] == []

    registry = dict(media_operations)
    expected = {}
    inputs = {}

    def watching(operation):
        def run(context):
            name = context.task.task_id
            actual = context.inputs["video"]
            inputs[name] = actual.artifact_id
            assert actual == expected[name]
            assert not actual.path.suffix and not (actual.path.stat().st_mode & 0o222)
            assert "published" in actual.path.relative_to(storage.root).parts
            return operation.handler(context)
        return replace(operation, handler=run)

    for name in ("trim", "thumbnail"):
        registry["media." + name] = watching(registry["media." + name])
    first = process_one_artifact_task(db, storage, registry)
    assert (first.task_id, first.attempt_number) == ("compress", 1)
    compressed = get_published_artifact(db, storage, workflow_id, "compress", "video")
    expected["trim"] = compressed
    assert compressed.artifact_type == VIDEO_TYPE
    assert get_workflow_status(db, workflow_id) is WorkflowStatus.RUNNING

    second = process_one_artifact_task(db, storage, registry)
    assert (second.task_id, second.attempt_number) == ("trim", 1)
    trimmed = get_published_artifact(db, storage, workflow_id, "trim", "video")
    expected["thumbnail"] = trimmed

    third = process_one_artifact_task(db, storage, registry)
    assert (third.task_id, third.attempt_number) == ("thumbnail", 1)
    image = get_published_artifact(db, storage, workflow_id, "thumbnail", "image")
    assert image.artifact_type == "image/jpeg"
    assert process_one_artifact_task(db, storage, registry) is None
    assert get_workflow_status(db, workflow_id) is WorkflowStatus.SUCCEEDED
    assert _state(db, workflow_id) == (
        [(spec.task_id, "succeeded") for spec in specs],
        [(spec.task_id, 1, "succeeded", None) for spec in specs],
    )
    assert inputs == {"trim": compressed.artifact_id, "thumbnail": trimmed.artifact_id}
    assert inspect_video(media_tools, compressed.path).duration == pytest.approx(4, abs=0.063)
    output = inspect_video(media_tools, trimmed.path)
    assert (output.video.codec, output.audio.codec, output.video.height) == ("h264", "aac", 120)
    assert output.duration == pytest.approx(1.5, abs=0.063)
    jpeg = inspect_jpeg(media_tools, image.path)
    assert (jpeg.width, jpeg.height) == (214, 120)
    assert all(artifact.path.stat().st_size == artifact.size_bytes for artifact in (compressed, trimmed, image))


def test_corrupt_video_fails_workflow_without_publishing_or_running_dependents(
    workflow_database, storage, media_operations,
):
    db = workflow_database
    source_id = register_source_artifact(db, storage, BytesIO(b"not a video"), VIDEO_TYPE)
    workflow_id = save_artifact_workflow(db, _pipeline(source_id), CONTRACTS)

    assert process_one_artifact_task(db, storage, media_operations).task_id == "compress"
    assert process_one_artifact_task(db, storage, media_operations) is None
    assert get_workflow_status(db, workflow_id) is WorkflowStatus.FAILED
    assert _state(db, workflow_id) == (
        [("compress", "failed"), ("trim", "skipped"), ("thumbnail", "skipped")],
        [("compress", 1, "failed", "permanent")],
    )
    with psycopg.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM workflow_published_artifacts").fetchone() == (0,)


def test_timeout_retries_through_engine_with_fresh_staging(
    monkeypatch, workflow_database, storage, media_operations, media_sources,
):
    db = workflow_database
    workflow_id = _thumbnail_workflow(db, storage, media_sources[0])
    run = MediaTools.run_ffmpeg
    paths = []

    def fail_once(self, arguments):
        path = Path(arguments[-1])
        paths.append(path)
        if len(paths) == 1:
            path.write_bytes(b"partial")
            raise ToolTimedOut("FFmpeg timed out during test attempt")
        return run(self, arguments)

    monkeypatch.setattr(MediaTools, "run_ffmpeg", fail_once)
    first = process_one_artifact_task(db, storage, media_operations)
    assert first.attempt_number == 1
    assert _state(db, workflow_id) == (
        [("thumbnail", "queued")], [("thumbnail", 1, "failed", "transient")],
    )
    assert get_published_artifact(db, storage, workflow_id, "thumbnail", "image") is None
    second = process_one_artifact_task(db, storage, media_operations)
    assert second.attempt_number == 2 and second.attempt_id != first.attempt_id
    assert paths[0].parent != paths[1].parent
    published = get_published_artifact(db, storage, workflow_id, "thumbnail", "image")
    assert published.path not in paths and published.path.read_bytes() == paths[1].read_bytes()
    assert _state(db, workflow_id)[1] == [("thumbnail", 1, "failed", "transient"), ("thumbnail", 2, "succeeded", None)]
    assert get_workflow_status(db, workflow_id) is WorkflowStatus.SUCCEEDED


def test_cli_preflight_fails_without_claim_then_healthy_worker_executes(
    monkeypatch, capsys, tmp_path, workflow_database, storage, media_sources,
):
    db = workflow_database
    workflow_id = _thumbnail_workflow(db, storage, media_sources[0])
    monkeypatch.setenv("DATABASE_URL", db)
    command = [
        "worker", "--queue", "artifact", "--registry", "media.operations:create_operations",
        "--storage-root", str(storage.root), "--once",
    ]
    with monkeypatch.context() as configuration:
        configuration.setenv("MEDIAQUEUE_FFMPEG", str(tmp_path / "missing-ffmpeg"))
        with pytest.raises(SystemExit) as failure:
            workflow_cli(command)
        assert failure.value.code == 2
        assert "Media executable not found" in capsys.readouterr().err
        assert _state(db, workflow_id) == ([("thumbnail", "queued")], [])

    workflow_cli(command)
    assert _state(db, workflow_id) == ([("thumbnail", "succeeded")], [("thumbnail", 1, "succeeded", None)])


def test_configuration_lost_after_claim_defers_to_lease_recovery(
    monkeypatch, workflow_database, storage, media_operations, media_sources,
):
    db = workflow_database
    workflow_id = _thumbnail_workflow(db, storage, media_sources[0])

    def missing_after_preflight(self, arguments):
        raise MediaConfigurationError("Cannot launch FFmpeg")

    with monkeypatch.context() as configuration:
        configuration.setattr(MediaTools, "run_ffmpeg", missing_after_preflight)
        with pytest.raises(WorkerConfigurationError, match="Cannot launch FFmpeg"):
            process_one_artifact_task(db, storage, media_operations, settings=LeaseSettings(2, 0.2))
    assert _state(db, workflow_id) == ([("thumbnail", "running")], [("thumbnail", 1, "running", None)])
    assert get_published_artifact(db, storage, workflow_id, "thumbnail", "image") is None
    with psycopg.connect(db) as conn:
        conn.execute(
            """UPDATE workflow_task_attempts SET started_at = started_at - INTERVAL '10 seconds',
                   heartbeat_at = heartbeat_at - INTERVAL '10 seconds',
                   lease_expires_at = lease_expires_at - INTERVAL '10 seconds' WHERE workflow_id = %s""",
            (workflow_id,),
        )
    assert recover_expired_attempts(db) == 1
    assert process_one_artifact_task(db, storage, media_operations).attempt_number == 2
    assert get_workflow_status(db, workflow_id) is WorkflowStatus.SUCCEEDED
