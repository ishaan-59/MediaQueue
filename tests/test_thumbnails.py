from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import psycopg

from examples.parallel_media_workflow import wait_for
from workflow_engine import process_one_artifact_task


def test_upload_generate_and_retrieve_thumbnail(api_client, api_database, storage, media_sources, media_operations, monkeypatch):
    monkeypatch.setenv("MEDIAQUEUE_THUMBNAIL_WAIT_SECONDS", "8")
    with media_sources[0].open("rb") as stream:
        uploaded = api_client.post("/uploads", files={"file": ("sample.mp4", stream, "video/mp4")})
    assert uploaded.status_code == 200
    upload_id = uploaded.json()["upload_id"]
    url = f"/uploads/{upload_id}/thumbnail"

    def queued():
        with psycopg.connect(api_database) as conn:
            return conn.execute("SELECT workflow_id FROM legacy_thumbnail_workflows").fetchone()

    with ThreadPoolExecutor() as pool:
        response = pool.submit(api_client.post, url)
        workflow_id, = wait_for(queued, "synchronous request to submit its persistent workflow", timeout=5)
        assert process_one_artifact_task(api_database, storage, media_operations).workflow_id == workflow_id
        created = response.result(timeout=8)

    assert created.status_code == 200
    assert created.json() == {"upload_id": upload_id, "thumbnail_filename": f"{upload_id}.jpg"}
    image = api_client.get(url)
    assert image.status_code == 200 and image.headers["content-type"] == "image/jpeg"
    assert image.content.startswith(b"\xff\xd8")
    duplicate = api_client.post(url)
    assert duplicate.status_code == 409 and duplicate.json()["detail"] == "Thumbnail already exists"


def test_missing_thumbnail_returns_404(api_client):
    missing = api_client.get(f"/uploads/{uuid4()}/thumbnail")
    assert missing.status_code == 404
    assert missing.json()["detail"] == "Thumbnail not found"
