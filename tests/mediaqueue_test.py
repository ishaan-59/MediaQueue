import psycopg

import worker
from workflow_engine import process_one_artifact_task


def test_database_connection(api_database):
    with psycopg.connect(api_database) as conn:
        assert conn.execute("SELECT count(*) FROM jobs").fetchone() == (0,)


def test_queued_thumbnail_workflow(api_client, api_database, storage, media_sources, media_operations, monkeypatch):
    import main

    monkeypatch.setattr(worker, "UPLOAD_DIR", main.UPLOAD_DIR)
    monkeypatch.setattr(worker, "THUMBNAIL_DIR", main.THUMBNAIL_DIR)
    with media_sources[0].open("rb") as stream:
        uploaded = api_client.post("/uploads", files={"file": ("sample.mp4", stream, "video/mp4")})
    assert uploaded.status_code == 200
    upload_id = uploaded.json()["upload_id"]

    queued = api_client.post("/jobs", json={"upload_id": upload_id})
    assert queued.status_code == 202
    job = queued.json()
    assert job["status"] == "queued"
    job_id = job["job_id"]
    assert worker.process_one_job() is None

    processed = process_one_artifact_task(api_database, storage, media_operations)
    assert str(processed.workflow_id) == job_id
    assert (processed.operation, processed.task_id) == ("media.thumbnail", "thumbnail")
    status = api_client.get(f"/jobs/{job_id}")
    assert status.status_code == 200
    assert status.json()["status"] == "succeeded" and status.json()["error"] is None
    artifacts = api_client.get(f"/workflows/{job_id}/artifacts").json()
    assert [item["output_name"] for item in artifacts] == ["image"]

    image = api_client.get(f"/uploads/{upload_id}/thumbnail")
    assert image.status_code == 200 and image.headers["content-type"] == "image/jpeg"
    assert image.content.startswith(b"\xff\xd8")
    assert image.content == api_client.get(artifacts[0]["content_url"]).content
    assert not list(main.UPLOAD_DIR.iterdir()) and not list(main.THUMBNAIL_DIR.iterdir())
