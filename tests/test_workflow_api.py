import json
from uuid import UUID, uuid4

import psycopg
from fastapi.testclient import TestClient

from artifact_storage import ArtifactStorage
from main import app
from media.operations import CONTRACTS
from workflow_artifacts import reconcile_artifact_storage


def test_operation_discovery_and_openapi_work_without_database_or_worker(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("MEDIAQUEUE_FFMPEG", "/missing-ffmpeg")
    monkeypatch.setenv("MEDIAQUEUE_FFPROBE", "/missing-ffprobe")
    client = TestClient(app)
    catalog = client.get("/operations").json()
    operations = {entry["operation"]: entry for entry in catalog["operations"]}
    assert catalog["live_worker_availability"] == "unknown"
    assert {name: (item["revision"], item["fingerprint"]) for name, item in operations.items()} == {
        name: (contract.revision, contract.fingerprint) for name, contract in CONTRACTS.items()
    }
    assert operations["media.thumbnail"]["parameters"]["timestamp_seconds"]["default"] == 0
    assert operations["media.compress"]["parameters"]["preserve_audio"]["default"] is True
    assert operations["media.compress"]["parameters"]["crf"]["default"] == 23
    assert operations["media.trim"]["parameter_order"] == [{"smaller": "start_seconds", "larger": "end_seconds"}]
    paths = client.get("/openapi.json").json()["paths"]
    assert "multipart/form-data" in paths["/sources"]["post"]["requestBody"]["content"]
    assert "application/json" in paths["/workflows"]["post"]["requestBody"]["content"]
    assert "206" in paths["/artifacts/{artifact_id}/content"]["get"]["responses"]


def test_upload_is_incrementally_copied_and_filename_is_only_metadata(api_client, storage, monkeypatch):
    expected = b"x" * (2 * 1024**2)
    reads = []
    original = ArtifactStorage.copy_source

    def observe(self, stream, artifact_id):
        class RecordedStream:
            def read(self, count):
                assert 0 < count < len(expected)
                reads.append(count)
                return stream.read(count)

        return original(self, RecordedStream(), artifact_id)

    monkeypatch.setattr(ArtifactStorage, "copy_source", observe)
    uploaded = api_client.post("/uploads", files={"file": ("../../foreign.mp4", expected, "image/jpeg")})
    assert uploaded.status_code == 200
    upload_id = uploaded.json()["upload_id"]
    assert uploaded.json() == {"upload_id": upload_id, "filename": "../../foreign.mp4", "content_type": "image/jpeg"}
    key = "sources/" + UUID(upload_id).hex
    assert list(storage.source_entries()) == [key]
    assert storage.resolve(key, len(expected)).read_bytes() == expected and len(reads) > 1
    response = api_client.get(f"/sources/{upload_id}")
    assert response.status_code == 200
    assert set(response.json()) == {"artifact_id", "artifact_type", "size_bytes", "registered_at"}
    assert response.json()["artifact_type"] == "video"


def test_upload_limits_measure_the_stream_even_without_a_reliable_length(api_client, api_database, storage, monkeypatch):
    monkeypatch.setenv("MEDIAQUEUE_MAX_UPLOAD_BYTES", "64")
    headers = {"Content-Type": "multipart/form-data; boundary=mediaqueue"}
    prefix = b'--mediaqueue\r\nContent-Disposition: form-data; name="file"; filename="sample.mp4"\r\n\r\n'
    suffix = b"\r\n--mediaqueue--\r\n"

    with api_client.stream("POST", "/sources", headers=headers, content=iter((prefix, b"x" * 65, suffix))) as response:
        assert "content-length" not in response.request.headers
        assert response.status_code == 413

    for length_header in ({}, {"Content-Length": "24"}):
        rejected = api_client.post("/sources", headers=headers | length_header,
                                   content=iter((prefix, b"x" * 65536, b"x" * 1024, suffix)))
        assert rejected.status_code == 413 and rejected.json()["code"] == "request_too_large"

    exactly = api_client.post("/sources", headers=headers, content=iter((prefix, b"x" * 64, suffix)))
    assert exactly.status_code == 201 and exactly.json()["size_bytes"] == 64
    assert len(reconcile_artifact_storage(api_database, storage).sources) == 1


def test_empty_and_malformed_multipart_leave_no_registration(api_client, storage):
    assert api_client.post("/sources", files={"file": ("empty.mp4", b"")}).status_code == 422
    assert api_client.post("/sources", content=b"plain text").status_code == 400
    truncated = b'--b\r\nContent-Disposition: form-data; name="file"; filename="x"\r\n\r\nhello\r\n--b\r\n'
    assert api_client.post("/sources", content=truncated, headers={"Content-Type": "multipart/form-data; boundary=b"}).status_code == 400
    fields = [("file", ("one", b"1")), ("file", ("two", b"2"))]
    assert api_client.post("/sources", files=fields).status_code == 400
    assert api_client.post("/sources", files={"file": ("x" * (16 * 1024), b"x")}).status_code == 400
    assert storage.source_entries() == {}


def test_registration_sql_failure_leaves_reconcilable_file_and_no_alias(api_client, api_database, storage):
    with psycopg.connect(api_database) as conn:
        conn.execute("ALTER TABLE source_artifacts ADD CONSTRAINT test_reject_registration CHECK (size_bytes < 1)")
    response = api_client.post("/uploads", files={"file": ("sample.mp4", b"registered only on commit")})
    assert response.status_code == 500
    assert response.json()["code"] == "database_error" and "test_reject_registration" not in response.text
    assert [finding.status for finding in reconcile_artifact_storage(api_database, storage).sources] == ["unregistered"]
    with psycopg.connect(api_database) as conn:
        assert conn.execute("SELECT count(*) FROM legacy_upload_sources").fetchone() == (0,)


def test_workflow_validation_rejects_invalid_graphs_and_bindings_atomically(api_client, api_database, api_source, storage):
    from io import BytesIO

    from workflow_artifacts import register_source_artifact

    source = {"kind": "source", "artifact_id": api_source["artifact_id"]}
    incompatible = str(register_source_artifact(api_database, storage, BytesIO(b"text"), "text"))
    root = {"task_id": "root", "operation": "media.compress", "inputs": {"video": source}}
    child = {"task_id": "after", "operation": "media.thumbnail", "inputs": {"video": {
        "kind": "task_output", "task_id": "root", "output_name": "video",
    }}}
    cases = [
        ([root, root], "invalid_graph"),
        ([dict(root, control_dependencies=["after"]), child], "invalid_graph"),
        ([dict(root, control_dependencies=["unknown"])], "invalid_graph"),
        ([dict(root, operation="vendor.unknown")], "unsupported_operation"),
        ([dict(root, inputs={})], "invalid_workflow"),
        ([dict(root, inputs={"video": dict(source, artifact_id=str(uuid4()))})], "invalid_workflow"),
        ([dict(root, inputs={"video": dict(source, artifact_id=incompatible)})], "invalid_workflow"),
        ([root, dict(child, inputs={"video": {"kind": "task_output", "task_id": "root", "output_name": "junk"}})],
         "invalid_workflow"),
        ([dict(root, inputs={"video": dict(source, task_id="root")})], "invalid_request"),
        ([dict(root, parameters={"crf": 52})], "invalid_workflow"),
        ([dict(root, parameters={"crf": float("inf")})], "invalid_workflow"),
        ([dict(root, parameters={"ffmpeg_args": []})], "invalid_workflow"),
        ([dict(root, operation="media.trim", parameters={"start_seconds": 2, "end_seconds": 1})], "invalid_workflow"),
        ([dict(root, operation="media.trim")], "invalid_workflow"),
        ([dict(root, task_id="é" * 129)], "invalid_workflow"),
    ]
    for tasks, error in cases:
        response = api_client.post("/workflows", content=json.dumps({"tasks": tasks}), headers={"Content-Type": "application/json"})
        assert response.status_code == 422 and response.json()["code"] == error, response.text
    duplicate = api_client.post("/workflows", content='{"tasks": [], "tasks": [null]}',
                                headers={"Content-Type": "application/json"})
    assert duplicate.status_code == 422 and duplicate.json()["detail"] == "JSON object keys must be unique."
    assert api_client.post("/workflows", content="{", headers={"Content-Type": "application/json"}).status_code == 422
    with psycopg.connect(api_database) as conn:
        assert conn.execute("SELECT count(*) FROM workflows").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM workflow_tasks").fetchone() == (0,)


def test_workflow_request_limits(api_client, api_source, monkeypatch):
    source = {"kind": "source", "artifact_id": api_source["artifact_id"]}
    task = {"task_id": "one", "operation": "media.compress", "inputs": {"video": source}, "parameters": {"crf": 28}}
    monkeypatch.setenv("MEDIAQUEUE_MAX_WORKFLOW_TASKS", "1")
    assert api_client.post("/workflows", json={"tasks": [task, dict(task, task_id="two")]}).status_code == 413
    monkeypatch.setenv("MEDIAQUEUE_MAX_WORKFLOW_DEPENDENCIES", "1")
    assert api_client.post("/workflows", json={"tasks": [dict(task, control_dependencies=["a", "b"])]}).status_code == 413
    monkeypatch.setenv("MEDIAQUEUE_MAX_TASK_PARAMETER_BYTES", "4")
    assert api_client.post("/workflows", json={"tasks": [task]}).status_code == 413
    monkeypatch.setenv("MEDIAQUEUE_MAX_WORKFLOW_BYTES", "20")
    stream = iter((b'{"tasks": ', b" " * 32, b"[]}"))
    assert api_client.post("/workflows", content=stream, headers={"Content-Type": "application/json"}).status_code == 413


def test_unknown_resources_and_invalid_public_ids(api_client):
    artifact = uuid4()
    for route in (f"/workflows/{artifact}", f"/workflows/{artifact}/artifacts",
                  f"/sources/{artifact}", f"/artifacts/{artifact}", f"/artifacts/{artifact}/content"):
        assert api_client.get(route).status_code == 404
    for route in (f"/workflows/{artifact}/tasks", f"/workflows/{artifact}/attempts"):
        assert api_client.get(route, params={"task_id": "unknown"}).status_code == 404
    assert api_client.get("/artifacts/not-a-uuid/content").status_code == 422
    assert api_client.get("/artifacts/staging%2Ffile/content").status_code in (404, 422)
