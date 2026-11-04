from fastapi import FastAPI, UploadFile 
from uuid import uuid4
from pathlib import Path
import shutil

UPLOAD_DIR = Path(__file__).resolve().parent / "data" / "uploads"
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

app = FastAPI()

@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/")
def welcome():
    return {"message": "functional"}

@app.get("/greet")
def greet(name: str = "Guest"):
    return {"message": f"Hello! {name}"}

@app.get("/jobs/{job_id}")
def get_job(job_id: int, details: bool = False):
    return {"job_id": job_id, "details": details}

@app.post("/uploads")
def upload_video(file: UploadFile):
    upload_id = uuid4().hex
    destination = UPLOAD_DIR / upload_id

    with destination.open("xb") as output:
        shutil.copyfileobj(file.file, output)

    return {"filename": file.filename, "upload_id": upload_id,"content_type": file.content_type}