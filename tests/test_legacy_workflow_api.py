from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import psycopg

import main
import worker
from workflow_artifacts import reconcile_artifact_storage
from workflow_engine import process_one_artifact_task
from workflow_store import load_artifact_workflow


def test_concurrent_legacy_requests_share_lazy_registration_and_persistent_job(
    api_client, api_database, storage, media_sources, media_operations, monkeypatch,
):
    monkeypatch.setenv("MEDIAQUEUE_THUMBNAIL_WAIT_SECONDS", "1")
    upload_id = uuid4()
    original = media_sources[0].read_bytes()
    old_file = main.UPLOAD_DIR / upload_id.hex
    old_file.write_bytes(original)
    path = f"/uploads/{upload_id}/thumbnail"

    with ThreadPoolExecutor(max_workers=4) as pool:
        timed_out = pool.submit(api_client.post, path)
        submissions = [pool.submit(api_client.post, "/jobs", json={"upload_id": str(upload_id)}) for _ in range(3)]
        receipts = [item.result(8) for item in submissions]
        timeout = timed_out.result(8)

    assert all(receipt.status_code == 202 for receipt in receipts)
    job_ids = {receipt.json()["job_id"] for receipt in receipts}
    job_id, = job_ids
    assert timeout.status_code == 504
    assert timeout.json()["code"] == "thumbnail_wait_timeout" and timeout.headers["location"] == f"/jobs/{job_id}"
    assert api_client.get(timeout.headers["location"]).json()["status"] == "queued"
    assert api_client.get(path).status_code == 404
    with psycopg.connect(api_database) as conn:
        assert conn.execute("SELECT count(*) FROM legacy_upload_sources").fetchone() == (1,)
        assert conn.execute("SELECT count(*) FROM source_artifacts").fetchone() == (1,)
        assert conn.execute("SELECT count(*) FROM legacy_thumbnail_workflows").fetchone() == (1,)
        assert conn.execute("SELECT count(*) FROM workflow_task_attempts").fetchone() == (0,)
    assert old_file.read_bytes() == original
    assert load_artifact_workflow(api_database, job_id)[0].parameters == {"timestamp_seconds": 1}

    assert str(process_one_artifact_task(api_database, storage, media_operations).workflow_id) == job_id
    assert api_client.get(f"/jobs/{job_id}").json()["status"] == "succeeded"
    assert api_client.get(path).headers["content-type"] == "image/jpeg"
    assert api_client.post(path).status_code == 409
    repeated = api_client.post("/jobs", json={"upload_id": str(upload_id)})
    assert repeated.json() == {"job_id": job_id, "operation": "thumbnail", "status": "succeeded"}
    assert api_client.post("/jobs", json={"upload_id": str(upload_id), "operation": "compress"}).status_code == 501


def test_additive_migration_leaves_existing_jobs_accessible_and_drain_is_historical_only(
    workflow_database, storage, media_sources, tmp_path, monkeypatch,
):
    from fastapi.testclient import TestClient

    migrations = Path(__file__).resolve().parents[1] / "db"
    ids = {status: uuid4() for status in ("queued", "running", "succeeded", "failed")}
    upload = uuid4()
    with psycopg.connect(workflow_database) as conn:
        for name in ("001_create_jobs.sql", "002_add_job_operation.sql"):
            conn.execute((migrations / name).read_text())
        for position, (status, job_id) in enumerate(ids.items()):
            conn.execute("""
                INSERT INTO jobs (job_id, upload_id, status, error, created_at)
                VALUES (%s, %s, %s, %s, TIMESTAMPTZ '2025-01-01 00:00:00+00' + make_interval(secs => %s))
            """, (job_id, upload, status, "Thumbnail generation failed" if status == "failed" else None, position))
        before = conn.execute("SELECT * FROM jobs ORDER BY job_id").fetchall()
        conn.execute((migrations / "007_add_legacy_workflow_mappings.sql").read_text())
        assert conn.execute("SELECT * FROM jobs ORDER BY job_id").fetchall() == before
        assert conn.execute("SELECT count(*) FROM legacy_thumbnail_workflows").fetchone() == (0,)

    monkeypatch.setenv("DATABASE_URL", workflow_database)
    monkeypatch.setenv("MEDIAQUEUE_STORAGE_ROOT", str(storage.root))
    original, thumbnails = tmp_path / "legacy-upload", tmp_path / "legacy-thumbnail"
    original.mkdir()
    (original / upload.hex).write_bytes(media_sources[0].read_bytes())
    for module in (main, worker):
        monkeypatch.setattr(module, "UPLOAD_DIR", original)
        monkeypatch.setattr(module, "THUMBNAIL_DIR", thumbnails)

    client = TestClient(main.app)
    pending = client.post("/jobs", json={"upload_id": str(upload)})
    assert pending.status_code == 409 and pending.json()["code"] == "legacy_job_in_progress"
    assert client.get(pending.headers["location"]).json()["status"] == "queued"
    assert worker.process_one_job() == ids["queued"]
    assert worker.process_one_job() is None
    for prior, job_id in ids.items():
        row = client.get(f"/jobs/{job_id}").json()
        assert row["job_id"] == str(job_id) and row["upload_id"] == str(upload)
        assert row["status"] == ("succeeded" if prior == "queued" else prior)
    assert client.get(f"/workflows/{ids['queued']}").status_code == 404
    assert client.get(f"/uploads/{upload}/thumbnail").content.startswith(b"\xff\xd8")
    assert client.post(f"/uploads/{upload}/thumbnail").status_code == 409
    assert client.post("/jobs", json={"upload_id": str(upload)}).status_code == 409
    with psycopg.connect(workflow_database) as conn:
        assert conn.execute("SELECT count(*) FROM workflow_task_attempts").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM legacy_upload_sources").fetchone() == (0,)


def test_failed_compatibility_job_stays_readable_when_resubmitted(api_client, api_database, storage, media_operations):
    uploaded = api_client.post("/uploads", files={"file": ("video.mp4", b"invalid video", "video/mp4")}).json()
    upload_id = uploaded["upload_id"]
    first = api_client.post("/jobs", json={"upload_id": upload_id}).json()["job_id"]
    assert process_one_artifact_task(api_database, storage, media_operations).task_id == "thumbnail"
    record = api_client.get(f"/jobs/{first}").json()
    assert record["status"] == "failed" and record["error"] == "Thumbnail generation failed"
    second = api_client.post("/jobs", json={"upload_id": upload_id}).json()["job_id"]
    assert first != second
    assert api_client.get(f"/jobs/{first}").json()["status"] == "failed"
    assert api_client.get(f"/jobs/{second}").json()["status"] == "queued"


def test_historical_alias_and_workflow_roll_back_together(api_client, api_database, storage):
    upload = uuid4()
    original = main.UPLOAD_DIR / upload.hex
    original.write_bytes(b"existing media; inspection happens on execution")
    with psycopg.connect(api_database) as conn:
        conn.execute("ALTER TABLE legacy_thumbnail_workflows ADD CONSTRAINT reject_mapping CHECK (false)")
    rejected = api_client.post("/jobs", json={"upload_id": str(upload)})
    assert rejected.status_code == 500 and rejected.json()["code"] == "database_error"
    with psycopg.connect(api_database) as conn:
        assert conn.execute("SELECT count(*) FROM workflows").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM source_artifacts").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM legacy_upload_sources").fetchone() == (0,)
        conn.execute("ALTER TABLE legacy_thumbnail_workflows DROP CONSTRAINT reject_mapping")
    assert [item.status for item in reconcile_artifact_storage(api_database, storage).sources] == ["unregistered"]
    assert api_client.post("/jobs", json={"upload_id": str(upload)}).status_code == 202
    assert original.exists()
