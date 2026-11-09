import main
import subprocess
from fastapi.testclient import TestClient


def test_upload_generate_and_retrieve_thumbnail(tmp_path, monkeypatch):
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

    client  = TestClient(main.app)

    with sample_path.open('rb') as video:
        files={"file": ("sample.mp4", video, "video/mp4")}

        response = client.post("/uploads", files=files)
        
    assert response.status_code == 200
    upload_id = response.json()["upload_id"]

    thumbnail_url = f"/uploads/{upload_id}/thumbnail"

    create_response = client.post(thumbnail_url)
    assert create_response.status_code == 200

    image_response = client.get(thumbnail_url)
    assert image_response.status_code == 200 and image_response.headers["content-type"] == "image/jpeg" and image_response.content.startswith(b"\xff\xd8")

    duplicate_response = client.post(thumbnail_url)
    assert duplicate_response.status_code == 409
    assert duplicate_response.json()["detail"] == "Thumbnail already exists"


def test_missing_thumbnail_returns_404(tmp_path, monkeypatch):
    
    thumbnail_url = "/uploads/00000000-0000-0000-0000-000000000000/thumbnail"
    monkeypatch.setattr(main, "THUMBNAIL_DIR", tmp_path)

    client = TestClient(main.app)
    missing_thumbnail = client.get(thumbnail_url)
    assert missing_thumbnail.status_code == 404 
    assert missing_thumbnail.json()["detail"] == "Thumbnail not found"