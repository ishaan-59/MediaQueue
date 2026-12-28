from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException, Response
from fastapi.responses import FileResponse
from starlette.datastructures import UploadFile

from api import legacy, service
from api.http import UPLOAD_BODY, artifact_storage, database_url, install_error_handlers, thumbnail_wait_seconds, upload_file
from api.models import JobAccepted, JobRequest, JobStatus, LegacyThumbnail, LegacyUpload
from api.routes import router, submissions
from api.telemetry import TimingMiddleware
from legacy_paths import THUMBNAIL_DIR, UPLOAD_DIR
from telemetry import close_process_recorder


@asynccontextmanager
async def lifespan(app):
    try:
        yield
    finally:
        close_process_recorder()


app = FastAPI(title="MediaQueue", description="Local structured media workflows and official artifact retrieval.", lifespan=lifespan)
install_error_handlers(app)
app.add_middleware(TimingMiddleware)
app.include_router(router)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/")
def welcome():
    return {"message": "functional"}


@app.post("/uploads", response_model=LegacyUpload, tags=["compatibility"], openapi_extra=UPLOAD_BODY)
def upload_video(file: Annotated[UploadFile, Depends(upload_file)]):
    source = service.register_upload(database_url(), artifact_storage(), file.file, legacy=True)
    return {"upload_id": source["artifact_id"].hex, "filename": file.filename, "content_type": file.content_type}


@app.post("/uploads/{upload_id}/thumbnail", response_model=LegacyThumbnail, tags=["compatibility"])
def create_thumbnail(upload_id: UUID):
    """Submit or join a one-second thumbnail workflow and wait for its result."""
    wait = thumbnail_wait_seconds()
    db, storage = database_url(), artifact_storage()
    job = legacy.enqueue_thumbnail(db, storage, UPLOAD_DIR, THUMBNAIL_DIR, upload_id)
    if job["status"] == "succeeded":
        raise HTTPException(409, "Thumbnail already exists")
    legacy.wait_for_thumbnail(db, storage, job["job_id"], wait)
    return {"upload_id": upload_id.hex, "thumbnail_filename": f"{upload_id.hex}.jpg"}


@app.get("/uploads/{upload_id}/thumbnail", response_class=FileResponse, tags=["compatibility"],
         responses={200: {"content": {"image/jpeg": {"schema": {"type": "string", "format": "binary"}}}}})
def get_thumbnail(upload_id: UUID):
    path = legacy.historical_thumbnail(THUMBNAIL_DIR, upload_id)
    if path is None:
        path = legacy.get_thumbnail_path(database_url(), artifact_storage(), upload_id)
    return FileResponse(path, media_type="image/jpeg", headers={"X-Content-Type-Options": "nosniff"})


@submissions.post("/jobs", status_code=202, response_model=JobAccepted, tags=["compatibility"])
def create_job(request: JobRequest, response: Response):
    db = database_url()
    if request.operation != "thumbnail":
        legacy.check_upload(db, UPLOAD_DIR, request.upload_id)
        raise HTTPException(501, f"The {request.operation} worker handler is still being implemented")
    job = legacy.enqueue_thumbnail(db, artifact_storage(), UPLOAD_DIR, THUMBNAIL_DIR, request.upload_id)
    response.headers["Location"] = f"/jobs/{job['job_id']}"
    return job


@app.get("/jobs/{job_id}", response_model=JobStatus, tags=["compatibility"])
def get_job(job_id: UUID):
    return legacy.get_job_status(database_url(), job_id)


app.include_router(submissions)
