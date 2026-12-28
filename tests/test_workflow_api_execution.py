import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import psycopg
import pytest

from api import service
from examples.parallel_media_workflow import wait_for
from media.probe import inspect_jpeg, inspect_video
from workflow_artifacts import _insert_prepared_outputs, build_artifact_context, get_published_artifact
from workflow_engine import (
    FailureKind, LeaseSettings, claim_next_artifact_task, fail_task, process_one_artifact_task, recover_expired_attempts,
)


def _source(source):
    return {"kind": "source", "artifact_id": source["artifact_id"]}


def _thumbnail(source, name="image"):
    return {"task_id": name, "operation": "media.thumbnail", "inputs": {"video": _source(source)}}


def _submit(client, tasks):
    submitted = client.post("/workflows", json={"tasks": tasks})
    assert submitted.status_code == 202, submitted.text
    assert submitted.headers["location"] == submitted.json()["status_url"]
    assert submitted.json()["status"] == "pending"
    return submitted.json()["status_url"]


def _run_cli(storage, worker_id):
    subprocess.run([
        sys.executable, "-m", "workflow_cli", "worker", "--queue", "artifact",
        "--registry", "media.operations:create_operations", "--storage-root", str(storage.root),
        "--worker-id", worker_id, "--once",
    ], check=True, capture_output=True, text=True, timeout=30)


def test_api_driven_chain_with_independent_worker_and_range_downloads(
    api_client, api_source, storage, media_tools, tmp_path,
):
    tasks = [
        {"task_id": "compress", "operation": "media.compress", "inputs": {"video": _source(api_source)},
         "parameters": {"max_height": 120}},
        {"task_id": "branch/clip", "operation": "media.trim", "inputs": {"video": {
            "kind": "task_output", "task_id": "compress", "output_name": "video",
        }}, "parameters": {"start_seconds": 2, "end_seconds": 3.5}},
        {"task_id": "image", "operation": "media.thumbnail", "inputs": {"video": {
            "kind": "task_output", "task_id": "branch/clip", "output_name": "video",
        }}, "parameters": {"timestamp_seconds": 0.5}},
    ]
    workflow = _submit(api_client, tasks)
    pending = api_client.get(workflow).json()
    assert pending["status"] == "pending"
    assert [task["status"] for task in pending["tasks"]] == ["queued", "blocked", "blocked"]
    assert api_client.get(f"{workflow}/artifacts").json() == []
    assert api_client.get(f"{workflow}/attempts", params={"task_id": "image"}).json() == []

    _run_cli(storage, "api-encoder")
    first = api_client.get(workflow).json()
    assert first["status"] == "running" and first["progress"]["succeeded"] == 1
    assert [task["status"] for task in first["tasks"]] == ["succeeded", "queued", "blocked"]
    _run_cli(storage, "api-encoder")
    _run_cli(storage, "api-thumbnail")
    final = api_client.get(workflow).json()
    assert final["status"] == "succeeded" and final["progress"]["succeeded"] == 3
    clip = api_client.get(f"{workflow}/tasks", params={"task_id": "branch/clip"}).json()
    assert clip["dependencies"] == ["compress"] and clip["parameters"] == {"start_seconds": 2, "end_seconds": 3.5}
    attempt, = api_client.get(f"{workflow}/attempts", params={"task_id": "branch/clip"}).json()
    assert (attempt["worker_id"], attempt["attempt_number"], attempt["status"]) == ("api-encoder", 1, "succeeded")
    assert attempt["heartbeat_at"] and attempt["finished_at"] and attempt["lease_expires_at"]

    artifacts = {item["task_id"]: item for item in api_client.get(f"{workflow}/artifacts").json()}
    assert len(artifacts) == 3 and artifacts["branch/clip"]["attempt_id"] == attempt["attempt_id"]
    assert api_client.get(f"/artifacts/{api_source['artifact_id']}").status_code == 404
    assert api_client.get(f"/sources/{artifacts['image']['artifact_id']}").status_code == 404
    for task_id, item in artifacts.items():
        assert api_client.get(f"/artifacts/{item['artifact_id']}").json() == item
        assert "path" not in item and "storage_key" not in item
        fetched = api_client.get(item["content_url"])
        assert fetched.status_code == 200 and len(fetched.content) == item["size_bytes"]
        assert fetched.headers["accept-ranges"] == "bytes"
        assert fetched.headers["content-type"] == ("image/jpeg" if task_id == "image" else "video/mp4")
        path = tmp_path / item["artifact_id"]
        path.write_bytes(fetched.content)
        if task_id == "image":
            image = inspect_jpeg(media_tools, path)
            assert (image.width, image.height) == (214, 120)
            pixel = media_tools.run_ffmpeg([
                "-v", "error", "-f", "mjpeg", "-i", str(path), "-vf", "scale=1:1",
                "-pix_fmt", "rgb24", "-f", "rawvideo", "pipe:1",
            ]).stdout
            assert pixel[2] > 220 and max(pixel[:2]) < 35
        else:
            video = inspect_video(media_tools, path)
            assert video.video.codec == "h264" and video.audio.codec == "aac"
            assert video.duration == pytest.approx(4 if task_id == "compress" else 1.5, abs=0.06)
            chunk = api_client.get(item["content_url"], headers={"Range": "bytes=4-15"})
            assert chunk.status_code == 206 and chunk.content == fetched.content[4:16]
            assert chunk.headers["content-range"] == f"bytes 4-15/{len(fetched.content)}"
            assert api_client.get(item["content_url"], headers={"Range": "bytes=999999-"}).status_code == 416


def test_api_distinguishes_running_retried_expired_and_successful_attempts(
    api_client, api_source, api_database, storage, media_operations,
):
    from uuid import UUID

    workflow = _submit(api_client, [_thumbnail(api_source)])
    workflow_id = UUID(workflow.rsplit("/", 1)[1])
    running = claim_next_artifact_task(api_database, storage, media_operations, worker_id="transient")
    assert api_client.get(workflow).json()["tasks"][0]["status"] == "running"
    assert fail_task(api_database, workflow_id, running.task_id, running.attempt_id, failure_kind=FailureKind.TRANSIENT)
    between = api_client.get(workflow).json()
    assert between["status"] == "running" and between["tasks"][0]["status"] == "queued"
    assert claim_next_artifact_task(api_database, storage, media_operations, worker_id="expired",
                                    settings=LeaseSettings(0.3, 0.05)).attempt_number == 2
    assert wait_for(lambda: recover_expired_attempts(api_database), "lease recovery", timeout=5) == 1
    assert api_client.get(workflow).json()["tasks"][0]["status"] == "queued"
    assert process_one_artifact_task(api_database, storage, media_operations, worker_id="replacement").attempt_number == 3
    attempts = api_client.get(f"{workflow}/attempts", params={"task_id": "image"}).json()
    assert [(item["attempt_number"], item["status"], item["failure_kind"]) for item in attempts] == [
        (1, "failed", "transient"), (2, "expired", "lease_expired"), (3, "succeeded", None),
    ]
    assert attempts[1]["finished_at"] >= attempts[1]["lease_expires_at"]
    assert api_client.get(workflow).json()["status"] == "succeeded"


def test_status_uses_one_snapshot_across_atomic_completion(api_client, api_source, api_database, storage, media_operations, monkeypatch):
    workflow = _submit(api_client, [_thumbnail(api_source)])
    opened, release = Event(), Event()
    original = service._require_workflow

    def hold_snapshot(conn, workflow_id):
        created = original(conn, workflow_id)
        opened.set()
        assert release.wait(8)
        return created

    with monkeypatch.context() as patch, ThreadPoolExecutor() as pool:
        patch.setattr(service, "_require_workflow", hold_snapshot)
        reading = pool.submit(api_client.get, workflow)
        try:
            assert opened.wait(5)
            assert process_one_artifact_task(api_database, storage, media_operations) is not None
        finally:
            release.set()
        snapshot = reading.result(8).json()
    assert snapshot["status"] == "pending" and snapshot["progress"]["queued"] == 1
    assert snapshot["tasks"][0]["attempt_count"] == 0 and snapshot["tasks"][0]["outputs"][0]["artifact_id"] is None
    final = api_client.get(workflow).json()
    assert final["status"] == "succeeded" and final["tasks"][0]["outputs"][0]["artifact_id"]


def test_runtime_failure_skips_dependents_but_preserves_independent_progress(
    api_client, api_source, api_database, storage, media_operations,
):
    workflow = _submit(api_client, [
        {"task_id": "bad", "operation": "media.trim", "inputs": {"video": _source(api_source)},
         "parameters": {"start_seconds": 0, "end_seconds": 50}},
        {"task_id": "descendant", "operation": "media.thumbnail", "inputs": {"video": {
            "kind": "task_output", "task_id": "bad", "output_name": "video",
        }}},
        _thumbnail(api_source, "independent"),
    ])
    assert process_one_artifact_task(api_database, storage, media_operations).task_id == "bad"
    first = api_client.get(workflow).json()
    assert first["status"] == "running" and first["progress"]["failed"] == first["progress"]["skipped"] == 1
    assert api_client.get(f"{workflow}/attempts", params={"task_id": "descendant"}).json() == []
    assert process_one_artifact_task(api_database, storage, media_operations).task_id == "independent"
    assert api_client.get(workflow).json()["status"] == "failed"
    assert [item["task_id"] for item in api_client.get(f"{workflow}/artifacts").json()] == ["independent"]


@pytest.mark.parametrize("outcome", ["failed", "expired"])
def test_prepared_and_unsuccessful_outputs_are_not_public(api_client, api_source, api_database, storage, media_operations, outcome):
    workflow = _submit(api_client, [_thumbnail(api_source)])
    claim = claim_next_artifact_task(api_database, storage, media_operations)
    operation = media_operations[claim.operation]
    context = build_artifact_context(api_database, storage, claim, operation.contract)
    names = operation.handler(context)
    prepared = storage.prepare_outputs(claim.workflow_id, claim.task_id, claim.attempt_id, context.outputs.keys(), names)
    assert api_client.get(f"{workflow}/artifacts").json() == []
    assert api_client.get(f"/artifacts/{claim.attempt_id}/content").status_code == 404
    # Even an operator-inserted inconsistent ledger row cannot bypass the success predicates.
    with psycopg.connect(api_database) as conn:
        _insert_prepared_outputs(conn, prepared)
        artifact_id, = conn.execute("SELECT artifact_id FROM workflow_published_artifacts WHERE attempt_id = %s",
                                    (claim.attempt_id,)).fetchone()
        if outcome == "expired":
            conn.execute("""
                UPDATE workflow_task_attempts SET started_at = started_at - interval '1 minute',
                    heartbeat_at = heartbeat_at - interval '1 minute', lease_expires_at = lease_expires_at - interval '1 minute'
                WHERE attempt_id = %s
            """, (claim.attempt_id,))
    if outcome == "expired":
        assert recover_expired_attempts(api_database) == 1
    else:
        assert fail_task(api_database, claim.workflow_id, claim.task_id, claim.attempt_id)
    assert api_client.get(f"{workflow}/artifacts").json() == []
    assert api_client.get(f"/artifacts/{artifact_id}").status_code == 404
    assert api_client.get(f"/artifacts/{artifact_id}/content").status_code == 404


def test_authoritative_file_integrity_and_namespace_errors_are_safe(
    api_client, api_source, api_database, storage, media_operations, monkeypatch, tmp_path,
):
    _submit(api_client, [_thumbnail(api_source)])
    claim = process_one_artifact_task(api_database, storage, media_operations)
    artifact = get_published_artifact(api_database, storage, claim.workflow_id, claim.task_id, "image")
    url = f"/artifacts/{artifact.artifact_id}/content"
    with monkeypatch.context() as config:
        config.setenv("MEDIAQUEUE_STORAGE_ROOT", str(tmp_path / "unbound"))
        failed = api_client.get(url)
        assert failed.status_code == 503 and failed.json()["code"] == "storage_configuration"
    path = Path(artifact.path)
    path.chmod(0o600)
    path.write_bytes(b"changed")
    wrong_size = api_client.get(url)
    assert wrong_size.status_code == 500 and wrong_size.json()["code"] == "storage_integrity"
    assert str(path) not in wrong_size.text
    path.unlink()
    missing = api_client.get(url)
    assert missing.status_code == 500 and missing.json()["code"] == "storage_integrity"
