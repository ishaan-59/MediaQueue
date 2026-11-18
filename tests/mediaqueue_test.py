import os
import pytest
import psycopg
import main
import worker
import subprocess

from fastapi.testclient import TestClient
from psycopg.conninfo import conninfo_to_dict


@pytest.fixture
def test_database(monkeypatch):
    test_url = os.getenv("MEDIAQUEUE_TEST_DATABASE_URL")

    if not test_url:
        pytest.skip("Set MEDIAQUEUE_TEST_DATABASE_URL to run database tests")

    database_name = conninfo_to_dict(test_url).get("dbname")

    if database_name != "mediaqueue_test":
        pytest.fail("Use the mediaqueue_test database.")
    
    monkeypatch.setenv("DATABASE_URL", test_url)

    with psycopg.connect(test_url) as conn:
        conn.execute("DELETE FROM jobs")

    try:
        yield test_url
    finally:
        with psycopg.connect(test_url) as conn:
            conn.execute("DELETE FROM jobs")

def test_database_connection(test_database):
    with psycopg.connect(test_database) as conn:
        row = conn.execute("SELECT COUNT(*) FROM jobs").fetchone()

    assert row[0] == 0

    
def test_queued_thumbnail_workflow(test_database, tmp_path, monkeypatch):
    uploads = tmp_path / "uploads"
    uploads.mkdir()

    thumbnails = tmp_path / "thumbnails"
    thumbnails.mkdir()

    monkeypatch.setattr(main, "UPLOAD_DIR", uploads)
    monkeypatch.setattr(main, "THUMBNAIL_DIR", thumbnails)


    sample_path = tmp_path / "sample.mp4"

    command = ['ffmpeg', '-loglevel', 'error', '-f', 'lavfi', '-i', 'color=c=blue:s=160x90:d=2', '-c:v', 'mpeg4', str(sample_path)]

    subprocess.run(
        command,
        check=True,
        capture_output=True,
        text=True,
        timeout=30
    )

    client = TestClient(main.app)
    
    with sample_path.open('rb') as video:
        files={"file": ("sample.mp4", video, "video/mp4")}

        response = client.post("/uploads", files=files)
    
    assert response.status_code == 200
    upload_id = response.json()["upload_id"]

    queue_response = client.post(
        "/jobs",
        json={"upload_id": upload_id},
    )

    assert queue_response.status_code == 202
    queued_job = queue_response.json()

    assert queued_job["status"] == "queued"
    job_id = queued_job["job_id"]

    processed_job_id = worker.process_one_job()
    assert str(processed_job_id) == job_id
    status_response = client.get(f"/jobs/{job_id}")

    assert status_response.status_code == 200
    assert status_response.json()["status"] == "succeeded"
    assert status_response.json()["error"] is None

    image_response = client.get(f"/uploads/{upload_id}/thumbnail")
    assert image_response.status_code == 200
    assert image_response.headers["content-type"] == "image/jpeg"
    assert image_response.content.startswith(b"\xff\xd8")
    