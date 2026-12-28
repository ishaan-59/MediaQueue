"""HTTP routes for managed sources and structured workflows."""

from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response
from fastapi.responses import FileResponse
from starlette.datastructures import UploadFile

from api import service
from api.http import LimitedJSONRoute, UPLOAD_BODY, artifact_storage, database_url, submission_limits, upload_file
from api.models import (
    AcceptedWorkflow, ArtifactMetadata, Attempt, ErrorResponse, OperationCatalog, SourceMetadata,
    TaskDetail, WorkflowSubmission, WorkflowSummary,
)
from telemetry import span


ERROR = {"model": ErrorResponse}
COMMON_ERRORS = {422: ERROR, 500: ERROR, 503: ERROR}
NOT_FOUND = {404: ERROR}
router = APIRouter(responses=COMMON_ERRORS)
submissions = APIRouter(route_class=LimitedJSONRoute, responses=COMMON_ERRORS | {413: ERROR})


@router.post("/sources", status_code=201, response_model=SourceMetadata, tags=["sources"],
             openapi_extra=UPLOAD_BODY, responses={400: ERROR, 413: ERROR})
def create_source(file: Annotated[UploadFile, Depends(upload_file)], response: Response, artifact_type: Literal["video"] = "video"):
    """Register a managed local source. Media inspection occurs during execution."""
    row = service.register_upload(database_url(), artifact_storage(), file.file, artifact_type=artifact_type)
    response.headers["Location"] = f"/sources/{row['artifact_id']}"
    return row


@router.get("/sources/{artifact_id}", response_model=SourceMetadata, tags=["sources"], responses=NOT_FOUND)
def source_metadata(artifact_id: UUID):
    return service.get_source(database_url(), artifact_storage(), artifact_id)


@router.get("/operations", response_model=OperationCatalog, tags=["operations"])
def operations():
    """Discover submission contracts. Worker availability is unknown."""
    return service.operation_catalog()


@submissions.post("/workflows", status_code=202, response_model=AcceptedWorkflow, tags=["workflows"])
def submit_workflow(body: WorkflowSubmission, response: Response):
    """Persist the graph atomically for asynchronous execution by an independent worker."""
    accepted = service.submit_workflow(database_url(), artifact_storage(), body, submission_limits())
    response.headers["Location"] = accepted["status_url"]
    return accepted


@router.get("/workflows/{workflow_id}", response_model=WorkflowSummary, tags=["workflows"], responses=NOT_FOUND)
def workflow_status(workflow_id: UUID):
    return service.get_workflow(database_url(), workflow_id)


@router.get("/workflows/{workflow_id}/tasks", response_model=TaskDetail, tags=["workflows"], responses=NOT_FOUND)
def task_status(workflow_id: UUID, task_id: Annotated[str, Query(min_length=1)]):
    """Look up a task by its original ID, including IDs containing slash characters."""
    return service.get_task(database_url(), workflow_id, task_id)


@router.get("/workflows/{workflow_id}/attempts", response_model=list[Attempt], tags=["workflows"], responses=NOT_FOUND)
def attempt_history(workflow_id: UUID, task_id: Annotated[str, Query(min_length=1)]):
    return service.get_attempts(database_url(), workflow_id, task_id)


@router.get("/workflows/{workflow_id}/artifacts", response_model=list[ArtifactMetadata], tags=["artifacts"], responses=NOT_FOUND)
def published_artifacts(workflow_id: UUID):
    return service.list_artifacts(database_url(), artifact_storage(), workflow_id)


@router.get("/artifacts/{artifact_id}", response_model=ArtifactMetadata, tags=["artifacts"], responses=NOT_FOUND)
def artifact_metadata(artifact_id: UUID):
    metadata, _ = service.get_artifact(database_url(), artifact_storage(), artifact_id)
    return metadata


@router.get(
    "/artifacts/{artifact_id}/content", response_class=FileResponse, tags=["artifacts"],
    responses={
        200: {"content": {mime: {"schema": {"type": "string", "format": "binary"}}
                          for mime in ("video/mp4", "image/jpeg", "application/octet-stream")}},
        206: {"description": "Partial content for a valid byte range."},
        400: {"description": "Malformed byte-range header."},
        404: ERROR,
        416: {"description": "Requested range is outside the artifact."},
    },
)
def artifact_content(artifact_id: UUID):
    """Stream successful published media, with HTTP byte ranges."""
    metadata, path = service.get_artifact(database_url(), artifact_storage(), artifact_id)
    media_type = {"video": "video/mp4", "image/jpeg": "image/jpeg"}.get(metadata["artifact_type"], "application/octet-stream")
    with span("api.file_response", artifact_id=artifact_id, workflow_id=metadata["workflow_id"],
              attempt_id=metadata["attempt_id"], task_id=metadata["task_id"]):
        return FileResponse(path, media_type=media_type, headers={"X-Content-Type-Options": "nosniff"})
