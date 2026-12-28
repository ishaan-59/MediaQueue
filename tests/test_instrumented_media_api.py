import json
import sys
from pathlib import Path
from uuid import uuid4

import pytest

from media.tools import ToolTimedOut, run_tool
from performance import workflow_measurements
from telemetry import Recorder, use_recorder
from workflow_engine import process_one_artifact_task


def _events(sink):
    sink.close()
    return [item for line in sink.path.open() if (item := json.loads(line))["kind"] == "span"]


def test_http_and_media_spans_correlate_published_range_with_attempt(
    api_client,
    api_database,
    storage,
    media_operations,
    media_sources,
    tmp_path,
):
    sink = Recorder(tmp_path / "trace", mode="detail")
    request_id = str(uuid4())
    with use_recorder(sink):
        with media_sources[0].open("rb") as stream:
            source = api_client.post("/sources", files={"file": ("source.mp4", stream, "video/mp4")}).json()
        response = api_client.post(
            "/workflows",
            headers={"X-Request-ID": request_id},
            json={
                "tasks": [
                    {
                        "task_id": "frame",
                        "operation": "media.thumbnail",
                        "inputs": {"video": {"kind": "source", "artifact_id": source["artifact_id"]}},
                    },
                ]
            },
        )
        assert response.status_code == 202
        url = response.json()["status_url"]
        assert api_client.get(url).json()["status"] == "pending"
        claim = process_one_artifact_task(api_database, storage, media_operations, worker_id="media-test")
        (artifact,) = api_client.get(f"{url}/artifacts").json()
        payload = api_client.get(artifact["content_url"], headers={"Range": "bytes=0-9"})
        assert payload.status_code == 206 and len(payload.content) == 10
        invalid = api_client.post("/workflows", content="{", headers={"Content-Type": "application/json"})
        assert invalid.status_code == 422
    events = _events(sink)
    by_name = {}
    for event in events:
        by_name.setdefault(event["name"], []).append(event)
    assert by_name["api.multipart"] and by_name["source.copy"][0]["attributes"]["bytes"] == source["size_bytes"]
    (submitted,) = by_name["submission.transaction"]
    assert submitted["context"]["request_id"] == request_id
    assert submitted["context"]["workflow_id"] == str(claim.workflow_id)
    assert submitted["attributes"]["transaction_outcome"] == "acknowledged"
    assert len(by_name["media.ffprobe"]) == 2 and len(by_name["media.ffmpeg"]) == 1
    (worker,) = by_name["worker.attempt"]
    assert worker["context"]["attempt_id"] == str(claim.attempt_id) and worker["attributes"]["accepted"]
    (handler,) = by_name["worker.handler"]
    handler_entry = claim._claim_ack_ns + worker["attributes"]["claim_ack_to_handler_ns"]
    assert handler["start_ns"] <= handler_entry <= handler["start_ns"] + handler["duration_ns"]
    assert by_name["media.output_verification"][0]["context"]["attempt_id"] == str(claim.attempt_id)
    assert by_name["artifact.publication_copy"][0]["attributes"]["bytes"] == artifact["size_bytes"]
    assert by_name["artifact.receipt"][0]["context"]["artifact_id"] == artifact["artifact_id"]
    (receipt,) = workflow_measurements(api_database, claim.workflow_id)["artifacts"]
    assert str(receipt["artifact_id"]) == artifact["artifact_id"] and receipt["claim_to_metadata_write_seconds"] >= 0
    assert by_name["db.outcome"][0]["attributes"]["publication_metadata_ns"] >= 0
    (request,) = [item for item in by_name["api.request"] if item["attributes"]["http_status"] == 206]
    assert request["attributes"]["route"] == "/artifacts/{artifact_id}/content"
    assert request["attributes"]["response_bytes"] == 10 and request["attributes"]["response_complete"]
    assert request["attributes"]["response_send_ns"] >= 0
    assert any(item["attributes"]["error_category"] == "invalid_request" for item in by_name["api.request"])


def test_failure_and_timeout_telemetry_contain_no_commands_or_diagnostics(
    api_client,
    api_database,
    storage,
    media_operations,
    tmp_path,
):
    sink = Recorder(tmp_path)
    with use_recorder(sink):
        source = api_client.post("/sources", files={"file": ("fake.mp4", b"not a video")}).json()
        accepted = api_client.post(
            "/workflows",
            json={
                "tasks": [
                    {
                        "task_id": "bad",
                        "operation": "media.thumbnail",
                        "inputs": {"video": {"kind": "source", "artifact_id": source["artifact_id"]}},
                    },
                ]
            },
        )
        claim = process_one_artifact_task(api_database, storage, media_operations)
        assert api_client.get(accepted.json()["status_url"]).json()["status"] == "failed"
        with pytest.raises(ToolTimedOut):
            run_tool(Path(sys.executable), ["-c", "import time; time.sleep(9)"], timeout=0.1)

    events = _events(sink)
    (failed,) = [item for item in events if item["name"] == "worker.attempt"]
    assert failed["context"]["attempt_id"] == str(claim.attempt_id)
    assert failed["attributes"]["failure_kind"] == "permanent" and failed["attributes"]["accepted"]
    (process,) = [
        item for item in events if item["name"] == "media.subprocess" and item["attributes"]["result"] == "timeout"
    ]
    assert process["attributes"]["until_timeout_detection_ns"] > 0
    assert process["attributes"]["terminate_reap_ns"] >= 0 and process["attributes"]["exit_code"] < 0
    assert "time.sleep" not in repr(events) and "not a video" not in repr(events)
    assert not any(item["name"] == "artifact.receipt" for item in events)
