from fastapi import FastAPI, UploadFile, HTTPException
from fastapi.responses import FileResponse
from uuid import uuid4, UUID
from pathlib import Path
from pydantic import BaseModel
from psycopg.rows import dict_row
import shutil
import subprocess
import os
import psycopg

UPLOAD_DIR = Path(__file__).resolve().parent / "data" / "uploads"
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

THUMBNAIL_DIR = Path(__file__).resolve().parent / "data" / "thumbnails"
THUMBNAIL_DIR.mkdir(parents=True, exist_ok=True)

app = FastAPI()


@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/")
def welcome():
    return {"message": "functional"}

@app.post("/uploads")
def upload_video(file: UploadFile):
    upload_id = uuid4().hex
    destination = UPLOAD_DIR / upload_id

    with destination.open("xb") as output:
        shutil.copyfileobj(file.file, output)

    return {"filename": file.filename, "upload_id": upload_id,"content_type": file.content_type}


def generate_thumbnail(upload_id: str):
    file_ = UPLOAD_DIR / upload_id

    if not file_.is_file():
        raise FileNotFoundError("Upload not found.")
    
    OUTPUT_PATH = THUMBNAIL_DIR / f"{upload_id}.jpg"

    if OUTPUT_PATH.exists():
        raise FileExistsError("Thumbnail already exists")

    command = ["ffmpeg", "-n", "-ss", "1", "-i", str(file_), "-frames:v", "1", "-update", "1", str(OUTPUT_PATH)]

    subprocess.run(
        command,
        check=True,
        capture_output=True,
        text=True,
        timeout=30
    )

    return OUTPUT_PATH

@app.post("/uploads/{upload_id}/thumbnail")
def create_thumbnail(upload_id: UUID):
    try:
        thumbnail_path = generate_thumbnail(upload_id.hex)
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Upload not found")
    except FileExistsError:
        raise HTTPException(status_code=409, detail="Thumbnail already exists")
    except subprocess.CalledProcessError:
        raise HTTPException(status_code=500, detail="Thumbnail generation failed")
    except subprocess.TimeoutExpired:
        raise HTTPException(status_code=500, detail="Thumbnail generation timed out")
    
    if not thumbnail_path.is_file() or thumbnail_path.stat().st_size <= 0:
        raise HTTPException(status_code=500, detail="FFmpeg did not produce a thumbnail")

    return {"upload_id": upload_id.hex, "thumbnail_filename": thumbnail_path.name}

@app.get("/uploads/{upload_id}/thumbnail")
def get_thumbnail(upload_id: UUID):
    thumbnail_path = THUMBNAIL_DIR / f"{upload_id.hex}.jpg"

    if not thumbnail_path.is_file():
        raise HTTPException(status_code=404, detail="Thumbnail not found")
    
    return FileResponse(
        path=thumbnail_path,
        media_type="image/jpeg",
    )

def enqueue_thumbnail(upload_id: UUID):
    job_id = uuid4()
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.execute("INSERT INTO jobs (job_id, upload_id) VALUES (%s, %s)", (job_id, upload_id))
    return job_id

class ThumbnailJobRequest(BaseModel):
    upload_id: UUID

@app.post("/jobs", status_code=202)
def create_job(request: ThumbnailJobRequest):
    video_path = UPLOAD_DIR / request.upload_id.hex

    if not video_path.is_file():
        raise HTTPException(status_code=404, detail="Upload not found")
    
    job_id = enqueue_thumbnail(request.upload_id)

    return {"job_id": job_id, "status": "queued"}

@app.get("/jobs/{job_id}")
def get_job(job_id: UUID):
    query = """
    SELECT job_id, upload_id, status, created_at, error
    FROM jobs
    WHERE job_id = %s
    """
    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as conn:
        row = conn.execute(query, (job_id,)).fetchone()

    if row == None:
        raise HTTPException(status_code = 404, detail = "Job not found")

    return row